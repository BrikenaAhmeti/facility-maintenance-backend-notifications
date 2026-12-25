import { Injectable, Logger, type OnModuleDestroy, type OnModuleInit } from '@nestjs/common';
import { isUUID } from 'class-validator';
import { createHash } from 'node:crypto';
import { Database } from '../database/database';
import { InvalidEventError, isRecord, type EventEnvelope } from '../shared/event';
import { eventSubscription } from '../shared/event-subscription';
import { AuditConfig } from './audit-config';
import { auditEventType, auditEventVersion, auditIdentifier, AuditRecorded } from './audit-event';

const producers = ['identity', 'maintenance', 'property', 'notification'];
const archiveIntervalMs = 60_000;
const archiveBatchSize = 250;
const durableWrite = { writeConcern: { w: 'majority' as const } };

type AuditFields = AuditRecorded & { _id: string; occurredAt: Date };
type AuditEntry = AuditFields & { archiveAt?: Date; retireAt?: Date; expiresAt?: Date };
type ArchivedAudit = AuditFields & { archivedAt: Date; expiresAt: Date };
type ActivitySource = { eventId: string; data?: unknown };
const auditProjection = {
  actor: 1,
  clientId: 1,
  action: 1,
  'target.type': 1,
  'target.id': 1,
  outcome: 1,
  occurredAt: 1,
  correlationId: 1,
  changedFields: 1,
};

function auditKey(...parts: (string | number)[]) {
  return createHash('sha256').update(JSON.stringify(parts)).digest('hex');
}

function activityContext({ eventId, data }: ActivitySource) {
  const clientId = isRecord(data) ? (data.clientId ?? data.orgId ?? data.organizationId) : null;
  return {
    actor: 'system',
    clientId: typeof clientId === 'string' && isUUID(clientId) ? clientId.toLowerCase() : null,
    correlationId: auditIdentifier.test(eventId) ? eventId : auditKey(eventId),
  };
}

function auditFields({
  eventId,
  occurredAt,
  data,
}: Pick<EventEnvelope<AuditRecorded>, 'eventId' | 'occurredAt' | 'data'>): AuditFields {
  const { actor, clientId, action, target, outcome, correlationId, changedFields } = data;
  return {
    _id: eventId.toLowerCase(),
    actor: actor.toLowerCase(),
    clientId: clientId?.toLowerCase() ?? null,
    action,
    target: { type: target.type, id: target.id.toLowerCase() },
    outcome,
    occurredAt: new Date(occurredAt),
    correlationId,
    changedFields,
  };
}

function auditRecord({
  _id,
  occurredAt,
  actor,
  clientId,
  action,
  target,
  outcome,
  correlationId,
  changedFields,
}: AuditEntry) {
  return {
    eventId: _id,
    actor,
    clientId,
    action,
    target,
    outcome,
    occurredAt: occurredAt.toISOString(),
    correlationId,
    changedFields,
  };
}

@Injectable()
export class AuditLog implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(AuditLog.name);
  private indexes?: Promise<unknown>;
  private archiveTimer?: NodeJS.Timeout;
  private archiving?: Promise<void>;

  constructor(
    private readonly database: Database,
    private readonly config: AuditConfig,
  ) {}

  onModuleInit() {
    this.archiveTimer = setInterval(() => {
      this.archiving ??= this.archiveDue()
        .catch(() => this.logger.error('Audit archival failed'))
        .finally(() => {
          this.archiving = undefined;
        });
    }, archiveIntervalMs).unref();
  }

  async onModuleDestroy() {
    clearInterval(this.archiveTimer);
    await this.archiving;
  }

  subscription() {
    return eventSubscription(auditEventType, auditEventVersion, AuditRecorded, async (event) => {
      if (!producers.includes(event.producer) || !auditIdentifier.test(event.eventId)) {
        throw new InvalidEventError('Invalid audit event source or ID');
      }
      if (!Number.isFinite(Date.parse(event.occurredAt))) {
        throw new InvalidEventError('Invalid audit event time');
      }
      try {
        await this.record(auditFields(event));
      } catch {
        throw new Error('Audit event could not be recorded');
      }
    });
  }

  delivery(
    source: ActivitySource,
    channel: 'email' | 'inbox',
    deliveryId: string,
    outcome: 'succeeded' | 'failed',
    attempt = 1,
  ) {
    const targetId = auditKey(channel, deliveryId);
    return this.record({
      ...activityContext(source),
      _id: auditKey(targetId, attempt, outcome),
      action: `notification.${channel}_delivery`,
      target: { type: 'notification_delivery', id: targetId },
      outcome,
      occurredAt: new Date(),
      changedFields: ['status'],
    });
  }

  recoveryRequested(
    source: EventEnvelope<{ orgId: string; subscriptionId: string; linkId: string }>,
  ) {
    return this.record({
      ...activityContext(source),
      _id: auditKey('subscription.recovery_requested', source.data.linkId),
      action: 'subscription.recovery_requested',
      target: { type: 'subscription', id: source.data.subscriptionId },
      outcome: 'requested',
      occurredAt: new Date(source.occurredAt),
      changedFields: [],
    });
  }

  deadLetterRetry(
    targetId: string,
    {
      id,
      actor,
      correlationId,
      requestedAt,
    }: { id: string; actor: string; correlationId: string; requestedAt: Date },
    outcome: 'requested' | 'succeeded' | 'failed',
  ) {
    return this.record({
      _id: auditKey('notification.dead_letter_retry', id, outcome),
      actor,
      correlationId,
      clientId: null,
      action: 'notification.dead_letter_retry',
      target: { type: 'dead_letter', id: targetId },
      outcome,
      occurredAt: outcome === 'requested' ? requestedAt : new Date(),
      changedFields: [],
    });
  }

  async list(clientId: string | undefined, page: number, pageSize: number) {
    const { entries } = await this.collections();
    const filter = {
      ...(clientId && { clientId }),
      $or: [{ expiresAt: { $exists: false } }, { expiresAt: { $gt: new Date() } }],
    };
    const [rows, total] = await Promise.all([
      entries
        .find(filter, { projection: auditProjection })
        .sort({ occurredAt: -1, _id: -1 })
        .skip((page - 1) * pageSize)
        .limit(pageSize)
        .toArray(),
      entries.countDocuments(filter),
    ]);
    return {
      data: rows.map(auditRecord),
      meta: { page, pageSize, total, totalPages: Math.ceil(total / pageSize) },
    };
  }

  async archiveDue(now = new Date()) {
    const { entries, archive } = await this.collections();
    const due = await entries
      .find(
        { archiveAt: { $lte: now }, retireAt: { $type: 'date' } },
        { projection: { ...auditProjection, retireAt: 1 } },
      )
      .sort({ archiveAt: 1, _id: 1 })
      .limit(archiveBatchSize)
      .toArray();
    if (!due.length) return;

    await archive.bulkWrite(
      due.map(({ _id, retireAt, ...fields }) => {
        const expiryBase = Math.max(now.getTime(), retireAt?.getTime() ?? 0);
        return {
          updateOne: {
            filter: { _id },
            update: {
              $setOnInsert: {
                ...fields,
                archivedAt: now,
                expiresAt: new Date(expiryBase + this.config.archiveRetentionMs),
              },
            },
            upsert: true,
          },
        };
      }),
      durableWrite,
    );
    await entries.updateMany(
      { _id: { $in: due.map(({ _id }) => _id) }, archiveAt: { $lte: now } },
      [{ $set: { expiresAt: '$retireAt' } }, { $unset: ['archiveAt', 'retireAt'] }],
      durableWrite,
    );
  }

  private async record({ _id, ...fields }: AuditFields) {
    const { entries, archive } = await this.collections();
    if (await archive.findOne({ _id }, { projection: { _id: 1 } })) return;
    const now = Date.now();
    await entries.updateOne(
      { _id },
      {
        $setOnInsert: {
          ...fields,
          archiveAt: new Date(now + this.config.archiveAfterMs),
          retireAt: new Date(now + this.config.retentionMs),
        },
      },
      { ...durableWrite, upsert: true },
    );
  }

  private async collections() {
    const connection = await this.database.connect();
    const entries = connection.collection<AuditEntry>('audit_logs');
    const archive = connection.collection<ArchivedAudit>('audit_log_archive');
    this.indexes ??= Promise.all([
      entries.createIndex({ clientId: 1, occurredAt: -1, _id: -1 }),
      entries.createIndex({ occurredAt: -1, _id: -1 }),
      entries.createIndex({ actor: 1, occurredAt: -1 }),
      entries.createIndex({ 'target.type': 1, 'target.id': 1, occurredAt: -1 }),
      entries.createIndex({ archiveAt: 1, _id: 1 }),
      entries.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
      archive.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    ]).catch((error: unknown) => {
      this.indexes = undefined;
      throw error;
    });
    await this.indexes;
    return { entries, archive };
  }
}
