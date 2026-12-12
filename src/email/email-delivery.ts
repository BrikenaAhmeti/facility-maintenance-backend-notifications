import { Injectable } from '@nestjs/common';
import { Schema } from 'mongoose';
import { createHash } from 'node:crypto';
import { createTransport } from 'nodemailer';
import { Database } from '../database/database';
import { InvalidEventError } from '../shared/event';
import { EmailConfig } from './email-config';
import type { EmailContent } from './email-templates';

const deliveryStatuses = ['pending', 'sent', 'failed'] as const;
const maxAttempts = 4;

export type DeliveryRecord = {
  _id: string;
  type: string;
  recipient: string;
  status: (typeof deliveryStatuses)[number];
  error: string | null;
  attempts: number;
};

const deliverySchema = new Schema<DeliveryRecord>(
  {
    _id: { type: String, required: true },
    type: { type: String, required: true },
    recipient: { type: String, required: true },
    status: { type: String, enum: deliveryStatuses, default: 'pending', required: true },
    error: { type: String, default: null },
    attempts: { type: Number, default: 0, required: true },
  },
  { collection: 'email_deliveries', timestamps: true, versionKey: false },
);

function describeFailure(error: unknown) {
  if (!(error instanceof Error)) return 'SMTP delivery failed';

  const code =
    'code' in error && typeof error.code === 'string' && /^[A-Z][A-Z0-9_]{1,31}$/.test(error.code)
      ? error.code
      : undefined;
  const response =
    'responseCode' in error &&
    typeof error.responseCode === 'number' &&
    Number.isInteger(error.responseCode) &&
    error.responseCode >= 400 &&
    error.responseCode < 600
      ? String(error.responseCode)
      : undefined;
  return ['SMTP delivery failed', code, response].filter(Boolean).join(' ');
}

@Injectable()
export class EmailDelivery {
  private readonly transport;

  constructor(
    private readonly database: Database,
    private readonly config: EmailConfig,
  ) {
    this.transport = createTransport({
      host: config.host,
      port: config.port,
      secure: config.port === 465,
      requireTLS: config.port === 587,
      connectionTimeout: 5_000,
      socketTimeout: 10_000,
      disableFileAccess: true,
      disableUrlAccess: true,
    });
  }

  async send(eventId: string, type: string, recipient: string, email: EmailContent) {
    const connection = await this.database.connect();
    const deliveries = connection.model('EmailDelivery', deliverySchema);
    const record = await deliveries
      .findOneAndUpdate(
        { _id: eventId },
        { $setOnInsert: { type, recipient } },
        { upsert: true, returnDocument: 'after' },
      )
      .orFail();
    if (record.type !== type || record.recipient !== recipient) {
      throw new InvalidEventError('Conflicting email event id');
    }
    if (record.status === 'sent') return;

    const previous = { _id: eventId, attempts: record.attempts, status: record.status };
    if (record.attempts >= maxAttempts) {
      if (record.status === 'pending') {
        await deliveries.updateOne(previous, {
          status: 'failed',
          error: 'SMTP delivery outcome unknown',
        });
      }
      throw new InvalidEventError('Email delivery attempts exhausted');
    }
    if (email.expiresAt && Date.parse(email.expiresAt) <= Date.now()) {
      await deliveries.updateOne(previous, {
        status: 'failed',
        error: 'Password reset code expired',
      });
      return;
    }

    const claim = await deliveries.updateOne(previous, {
      $set: { status: 'pending', error: null },
      $inc: { attempts: 1 },
    });
    if (claim.modifiedCount !== 1) throw new Error('Email delivery attempt changed');

    const attempt = { _id: eventId, attempts: record.attempts + 1, status: 'pending' as const };
    const digest = createHash('sha256').update(eventId).digest('hex');
    const failure = await this.transport
      .sendMail({
        from: this.config.from,
        to: { address: recipient, name: '' },
        messageId: '<' + digest + '@' + this.config.from.split('@').at(-1) + '>',
        subject: email.subject,
        text: email.text,
      })
      .then(() => undefined, describeFailure);
    if (failure) {
      await deliveries.updateOne(attempt, { status: 'failed', error: failure });
      throw new Error(failure);
    }

    const sent = await deliveries.updateOne(attempt, { status: 'sent', error: null });
    if (sent.modifiedCount !== 1) throw new Error('Could not record successful email delivery');
  }
}
