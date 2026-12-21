import { Injectable } from '@nestjs/common';
import { Schema } from 'mongoose';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createTransport } from 'nodemailer';
import { AuditLog } from '../audit/audit-log';
import { Database } from '../database/database';
import { InvalidEventError, type EventEnvelope } from '../shared/event';
import { EmailConfig } from './email-config';
import type { EmailLanguage } from './email-events';
import { renderEmail, type EmailContent } from './email-templates';

const deliveryStatuses = ['pending', 'sent', 'failed'] as const;
const maxAttempts = 4;
const leaseMs = 60_000;
type DeliverySource = Pick<EventEnvelope, 'eventId' | 'type' | 'data'>;

export type DeliveryRecord = {
  _id: string;
  type: string;
  recipient: string;
  status: (typeof deliveryStatuses)[number];
  error: string | null;
  attempts: number;
  leaseUntil?: Date | null;
};

const deliverySchema = new Schema<DeliveryRecord>(
  {
    _id: { type: String, required: true },
    type: { type: String, required: true },
    recipient: { type: String, required: true },
    status: { type: String, enum: deliveryStatuses, default: 'pending', required: true },
    error: { type: String, default: null },
    attempts: { type: Number, default: 0, required: true },
    leaseUntil: { type: Date, default: null },
  },
  { collection: 'email_deliveries', timestamps: true, versionKey: false },
);

function describeFailure(error: unknown) {
  const code = error instanceof Error && 'responseCode' in error ? error.responseCode : undefined;
  return typeof code === 'number' && Number.isInteger(code) && code >= 400 && code < 600
    ? 'SMTP delivery failed ' + code
    : 'SMTP delivery failed';
}

export class EmailDeliveryError extends Error {}

@Injectable()
export class EmailDelivery {
  private readonly transport;
  private readonly logo = readFileSync(join(process.cwd(), 'assets', 'domuscare-email-logo.png'));

  constructor(
    private readonly database: Database,
    private readonly config: EmailConfig,
    private readonly audit: AuditLog,
  ) {
    this.transport = createTransport({
      host: config.host,
      port: config.port,
      secure: config.port === 465,
      requireTLS: config.port === 587,
      connectionTimeout: 5_000,
      greetingTimeout: 5_000,
      socketTimeout: 10_000,
      disableFileAccess: true,
      disableUrlAccess: true,
    });
  }

  async send(
    source: DeliverySource,
    recipient: string,
    language: EmailLanguage,
    email: EmailContent,
    deliveryKey = source.eventId,
  ) {
    const { eventId } = source;
    const connection = await this.database.connect();
    const deliveries = connection.model('EmailDelivery', deliverySchema);
    const id =
      deliveryKey !== eventId && (await deliveries.exists({ _id: eventId }))
        ? eventId
        : deliveryKey;
    return this.deliver(id, source, recipient, language, email);
  }

  async sendNotification(
    id: string,
    source: DeliverySource,
    recipient: string,
    language: EmailLanguage,
    email: EmailContent,
  ) {
    if (!(await this.deliver(id, source, recipient, language, email))) {
      throw new EmailDeliveryError('Email delivery is in progress');
    }
  }

  private async deliver(
    id: string,
    source: DeliverySource,
    recipient: string,
    language: EmailLanguage,
    email: EmailContent,
  ) {
    const { type } = source;
    const connection = await this.database.connect();
    const deliveries = connection.model('EmailDelivery', deliverySchema);
    const record = await deliveries
      .findOneAndUpdate(
        { _id: id },
        { $setOnInsert: { type, recipient } },
        { upsert: true, returnDocument: 'after' },
      )
      .orFail();
    if (record.type !== type || record.recipient !== recipient) {
      throw new InvalidEventError('Conflicting email delivery');
    }
    const outcome = (status: 'sent' | 'failed', attempt = record.attempts) =>
      this.audit.delivery(source, 'email', id, status === 'sent' ? 'succeeded' : 'failed', attempt);
    if (record.status !== 'pending') await outcome(record.status);
    if (record.status === 'sent') return true;

    const now = new Date();
    if (record.leaseUntil && record.leaseUntil > now) return false;
    const previous = {
      _id: id,
      attempts: record.attempts,
      status: record.status,
      $or: [{ leaseUntil: null }, { leaseUntil: { $lte: now } }],
    };
    if (record.attempts >= maxAttempts) {
      if (record.status === 'pending') {
        const exhausted = await deliveries.updateOne(previous, {
          status: 'failed',
          error: 'SMTP delivery outcome unknown',
          leaseUntil: null,
        });
        if (exhausted.matchedCount) await outcome('failed');
      }
      throw new InvalidEventError('Email delivery attempts exhausted');
    }
    if (email.expiresAt && Date.parse(email.expiresAt) <= now.getTime()) {
      const expired = await deliveries.updateOne(previous, {
        status: 'failed',
        error: 'Email delivery expired',
        leaseUntil: null,
      });
      if (expired.matchedCount) await outcome('failed');
      return expired.matchedCount === 1;
    }

    const leaseUntil = new Date(now.getTime() + leaseMs);
    const claim = await deliveries.updateOne(previous, {
      $set: { status: 'pending', error: null, leaseUntil },
      $inc: { attempts: 1 },
    });
    if (claim.modifiedCount !== 1) return false;

    const attempt = {
      _id: id,
      attempts: record.attempts + 1,
      status: 'pending' as const,
      leaseUntil,
    };
    const digest = createHash('sha256').update(id).digest('hex');
    const domain = this.config.from.split('@').at(-1);
    const logoId = digest + '.logo@' + domain;
    try {
      await this.transport.sendMail({
        from: this.config.from,
        to: { address: recipient, name: '' },
        messageId: '<' + digest + '@' + domain + '>',
        ...renderEmail(email, language, logoId),
        attachments: [
          {
            filename: 'domuscare-email-logo.png',
            content: this.logo,
            contentType: 'image/png',
            cid: logoId,
          },
        ],
      });
    } catch (error) {
      const failure = describeFailure(error);
      const failed = await deliveries.updateOne(attempt, {
        status: 'failed',
        error: failure,
        leaseUntil: null,
      });
      if (failed.matchedCount) await outcome('failed', attempt.attempts);
      throw new EmailDeliveryError(failure);
    }

    const sent = await deliveries.updateOne(attempt, {
      status: 'sent',
      error: null,
      leaseUntil: null,
    });
    if (sent.modifiedCount !== 1)
      throw new EmailDeliveryError('Could not record successful email delivery');
    await outcome('sent', attempt.attempts);
    return true;
  }
}
