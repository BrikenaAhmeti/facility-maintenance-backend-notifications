import {
  ConflictException,
  Injectable,
  Logger,
  NotFoundException,
  type OnModuleDestroy,
  type OnModuleInit,
} from '@nestjs/common';
import type { ConfirmChannel, ConsumeMessage } from 'amqplib';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { auditIdentifier } from '../audit/audit-event';
import { AuditLog } from '../audit/audit-log';
import { Database } from '../database/database';
import { decodeEvent, eventExchange, InvalidEventError } from '../shared/event';
import type { EventSubscription } from '../shared/event-subscription';
import { RabbitMqClient } from '../shared/rabbitmq-client';
import { RedisClient } from '../shared/redis-client';
import { correlationContext } from '../shared/request-context';
import { retryContext } from './retry-context';

const queue = eventExchange + '.notification';
const processedEventPrefix = eventExchange + ':notification:';
const deadLetterQueue = queue + '.dead-letter';
const retryHeader = 'notification-retry-id';
const retentionMs = 7 * 86_400_000;
const maxPayloadBytes = 1024 ** 2;
const durable = { writeConcern: { w: 'majority' as const } };
const producers = ['identity', 'maintenance', 'property', 'notification'];

type FailureReason = 'rejected' | 'delivery_limit' | 'other';
type Retry = { id: string; actor: string; correlationId: string; requestedAt: Date };
type DeadLetter = {
  _id: string;
  digest: string;
  eventId: string | null;
  type: string | null;
  version: number | null;
  producer: string | null;
  reason: FailureReason;
  status: 'failed' | 'retrying' | 'resolved';
  retryable: boolean;
  retryCount: number;
  failedAt: Date;
  expiresAt: Date;
  content?: string;
  retry?: Retry;
  publishAfter?: Date;
};

const listFields = {
  eventId: 1,
  type: 1,
  version: 1,
  producer: 1,
  reason: 1,
  status: 1,
  retryable: 1,
  retryCount: 1,
  failedAt: 1,
};

function digest(content: Buffer) {
  return createHash('sha256').update(content).digest('hex');
}

function failureReason(value: unknown): FailureReason {
  return value === 'delivery_limit' || value === 'rejected' ? value : 'other';
}

function inspectEnvelope(content: Buffer) {
  if (content.length > maxPayloadBytes) return;
  try {
    return decodeEvent(content);
  } catch (error) {
    if (!(error instanceof InvalidEventError)) throw error;
  }
}

function publicRecord(row: DeadLetter) {
  const { _id, eventId, type, version, producer, reason, status, retryable, retryCount, failedAt } =
    row;
  return {
    id: _id,
    eventId,
    type,
    version,
    producer,
    reason,
    status,
    retryCount,
    retryable: status === 'failed' && retryable,
    failedAt: failedAt.toISOString(),
  };
}

@Injectable()
export class DeadLetters implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(DeadLetters.name);
  private readonly stop = new AbortController();
  private readonly supported = new Set<string>();
  private indexes?: Promise<unknown>;
  private channel?: ConfirmChannel;
  private consumerTag?: string;
  private consumer?: Promise<void>;
  private ingesting?: Promise<void>;
  private timer?: NodeJS.Timeout;
  private publishing?: Promise<void>;

  constructor(
    private readonly database: Database,
    private readonly broker: RabbitMqClient,
    private readonly redis: RedisClient,
    private readonly audit: AuditLog,
  ) {}

  register(subscriptions: readonly EventSubscription[]) {
    for (const { type, version } of subscriptions) this.supported.add(type + ':' + version);
  }

  onModuleInit() {
    this.consumer = this.consume();
    this.timer = setInterval(() => {
      this.publishing ??= this.publishNext()
        .catch(() => this.logger.warn('Could not queue a notification retry'))
        .finally(() => {
          this.publishing = undefined;
        });
    }, 1_000).unref();
  }

  async onModuleDestroy() {
    this.stop.abort();
    clearInterval(this.timer);
    const channel = this.channel;
    if (this.consumerTag) await channel?.cancel(this.consumerTag).catch(() => undefined);
    await this.ingesting;
    await channel?.close().catch(() => undefined);
    await Promise.all([this.consumer, this.publishing]);
  }

  async list(page: number, pageSize: number) {
    const entries = await this.entries();
    const filter = { expiresAt: { $gt: new Date() } };
    const [rows, total] = await Promise.all([
      entries
        .find(filter, { projection: listFields })
        .sort({ failedAt: -1, _id: -1 })
        .skip((page - 1) * pageSize)
        .limit(pageSize)
        .toArray(),
      entries.countDocuments(filter),
    ]);
    return {
      data: rows.map(publicRecord),
      meta: { page, pageSize, total, totalPages: Math.ceil(total / pageSize) },
    };
  }

  async requestRetry(id: string, actor: string) {
    const now = new Date();
    const trace = correlationContext.getStore();
    const retry: Retry = {
      id: randomUUID(),
      actor,
      requestedAt: now,
      correlationId: trace && /^[a-z0-9][a-z0-9_-]{0,63}$/i.test(trace) ? trace : randomUUID(),
    };
    const entries = await this.entries();
    const key = { _id: id, expiresAt: { $gt: now } };
    const claimed = await entries.findOneAndUpdate(
      { ...key, status: 'failed', retryable: true },
      {
        $set: {
          status: 'retrying',
          retry,
          publishAfter: now,
          expiresAt: new Date(now.getTime() + retentionMs),
        },
        $inc: { retryCount: 1 },
      },
      { ...durable, returnDocument: 'after', projection: listFields },
    );
    if (claimed) {
      await this.audit.deadLetterRetry(id, retry, 'requested');
      return publicRecord(claimed);
    }
    if (!(await entries.findOne(key, { projection: { _id: 1 } }))) {
      throw new NotFoundException('Dead letter not found');
    }
    throw new ConflictException('This dead letter cannot be retried in its current state');
  }

  async processRetry(message: ConsumeMessage, process: () => Promise<boolean>) {
    const id: unknown = message.properties.headers?.[retryHeader];
    if (typeof id !== 'string' || !auditIdentifier.test(id)) {
      throw new InvalidEventError('Notification retry ID is required');
    }
    const entry = await (
      await this.entries()
    ).findOne({
      digest: digest(message.content),
      'retry.id': id,
      status: 'retrying',
      expiresAt: { $gt: new Date() },
    });
    if (!entry?.retry) return true;
    const processed = await retryContext.run(id, process);
    if (processed) await this.settle(entry, entry.retry, 'succeeded');
    return processed;
  }

  private async publishNext() {
    const now = new Date();
    const entries = await this.entries();
    const entry = await entries.findOneAndUpdate(
      { status: 'retrying', publishAfter: { $lte: now }, expiresAt: { $gt: now } },
      { $set: { publishAfter: new Date(now.getTime() + 15_000) } },
      { ...durable, sort: { publishAfter: 1 }, returnDocument: 'after' },
    );
    if (!entry?.retry || !entry.content) return;

    const { _id, retry, content } = entry;
    await this.audit.deadLetterRetry(_id, retry, 'requested');
    const body = Buffer.from(content, 'base64');
    const channel = await this.broker.createConfirmChannel();
    try {
      let returned = false;
      channel.once('return', () => {
        returned = true;
      });
      channel.sendToQueue(queue, body, {
        contentType: 'application/json',
        persistent: true,
        mandatory: true,
        messageId: decodeEvent(body).eventId,
        headers: { [retryHeader]: retry.id },
      });
      await channel.waitForConfirms();
      if (returned) throw new Error('Notification event queue is unavailable');
      await entries.updateOne(
        { _id, 'retry.id': retry.id, status: 'retrying' },
        { $unset: { publishAfter: '' } },
        durable,
      );
    } finally {
      await channel.close().catch(() => undefined);
    }
  }

  private async consume() {
    const { signal } = this.stop;
    while (!signal.aborted) {
      try {
        const channel = await this.broker.createConfirmChannel();
        this.channel = channel;
        if (signal.aborted) return;
        const closed = new Promise<void>((resolve) => channel.once('close', resolve));
        await channel.assertQueue(deadLetterQueue, { durable: true });
        await channel.prefetch(1);
        const { consumerTag } = await channel.consume(deadLetterQueue, (message) => {
          if (!message) {
            void channel.close().catch(() => undefined);
            return;
          }
          this.ingesting = this.capture(message)
            .then(() => channel.ack(message))
            .catch(() => {
              if (!signal.aborted) this.logger.warn('Could not store a notification dead letter');
              void channel.close().catch(() => undefined);
            });
        });
        this.consumerTag = consumerTag;
        await closed;
      } catch {
        if (!signal.aborted) this.logger.warn('Notification dead-letter queue is unavailable');
      } finally {
        await this.ingesting;
        await this.channel?.close().catch(() => undefined);
        this.channel = undefined;
        this.consumerTag = undefined;
      }
      await delay(1_000, undefined, { signal }).catch(() => undefined);
    }
  }

  private async capture({ content, properties: { headers } }: ConsumeMessage) {
    const hash = digest(content);
    const reason = failureReason(headers?.['x-last-death-reason']);
    const entries = await this.entries();
    const retryId: unknown = headers?.[retryHeader];
    if (typeof retryId === 'string') {
      const entry = await entries.findOne({
        digest: hash,
        'retry.id': retryId,
        status: 'retrying',
      });
      if (entry?.retry) {
        const event = decodeEvent(content);
        const processed =
          (await this.redis.get(processedEventPrefix + event.eventId)) === 'processed';
        await this.settle(entry, entry.retry, processed ? 'succeeded' : 'failed', reason);
        return;
      }
    }

    const event = headers?.['x-last-death-queue'] === queue ? inspectEnvelope(content) : undefined;
    const supported =
      event &&
      this.supported.has(event.type + ':' + event.version) &&
      producers.includes(event.producer);
    const now = new Date();
    const row: DeadLetter = {
      _id: randomUUID(),
      digest: hash,
      eventId:
        supported && auditIdentifier.test(event.eventId) ? event.eventId.toLowerCase() : null,
      type: supported ? event.type : null,
      version: supported ? event.version : null,
      producer: supported ? event.producer : null,
      reason,
      status: 'failed',
      retryable: Boolean(supported),
      retryCount: 0,
      failedAt: now,
      expiresAt: new Date(now.getTime() + retentionMs),
      ...(supported && { content: content.toString('base64') }),
    };
    await entries.updateOne({ digest: hash }, { $setOnInsert: row }, { ...durable, upsert: true });
  }

  private async settle(
    entry: DeadLetter,
    retry: Retry,
    outcome: 'succeeded' | 'failed',
    reason = entry.reason,
  ) {
    await this.audit.deadLetterRetry(entry._id, retry, outcome);
    const filter = { _id: entry._id, 'retry.id': retry.id, status: 'retrying' as const };
    const entries = await this.entries();
    if (outcome === 'succeeded') {
      await entries.updateOne(
        filter,
        {
          $set: { status: 'resolved', retryable: false },
          $unset: { content: '', publishAfter: '' },
        },
        durable,
      );
    } else {
      await entries.updateOne(
        filter,
        { $set: { status: 'failed', reason, failedAt: new Date() }, $unset: { publishAfter: '' } },
        durable,
      );
    }
  }

  private async entries() {
    const entries = (await this.database.connect()).collection<DeadLetter>(
      'notification_dead_letters',
    );
    this.indexes ??= Promise.all([
      entries.createIndex({ digest: 1 }, { unique: true }),
      entries.createIndex({ failedAt: -1, _id: -1 }),
      entries.createIndex({ status: 1, publishAfter: 1 }),
      entries.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    ]).catch((error: unknown) => {
      this.indexes = undefined;
      throw error;
    });
    await this.indexes;
    return entries;
  }
}
