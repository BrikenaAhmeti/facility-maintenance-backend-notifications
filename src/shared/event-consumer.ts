import {
  Inject,
  Injectable,
  Logger,
  type OnModuleDestroy,
  type OnModuleInit,
} from '@nestjs/common';
import type { Channel, ConsumeMessage } from 'amqplib';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { EventSubscription } from './event-subscription';
import {
  decodeEvent,
  eventExchange,
  eventService,
  InvalidEventError,
  isEventType,
  isEventVersion,
  type EventEnvelope,
} from './event';
import { RabbitMqClient } from './rabbitmq-client';
import { RedisClient } from './redis-client';

const claimSeconds = 120;
const processedSeconds = 7 * 24 * 60 * 60;
const checkClaim = "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end";

@Injectable()
export abstract class EventConsumer implements OnModuleInit, OnModuleDestroy {
  protected abstract readonly subscriptions: readonly EventSubscription[];
  protected retryDelivery?(
    message: ConsumeMessage,
    process: () => Promise<boolean>,
  ): Promise<boolean>;

  private readonly logger = new Logger(EventConsumer.name);
  private readonly stop = new AbortController();
  private channel?: Channel;
  private consumerTag?: string;
  private active?: Promise<void>;
  private running?: Promise<void>;

  constructor(
    private readonly rabbitMq: RabbitMqClient,
    private readonly redis: RedisClient,
    @Inject(eventService) private readonly service: string,
  ) {}

  onModuleInit() {
    const handlers = new Map<string, EventSubscription>();
    for (const subscription of this.subscriptions) {
      const { type, version } = subscription;
      const key = `${type}:${version}`;
      if (!isEventType(type) || !isEventVersion(version) || handlers.has(key)) {
        throw new Error(`Invalid or duplicate event subscription ${key}`);
      }
      handlers.set(key, subscription);
    }
    if (handlers.size) this.running = this.run(handlers);
  }

  async onModuleDestroy() {
    this.stop.abort();
    const channel = this.channel;
    if (channel && this.consumerTag) {
      await channel.cancel(this.consumerTag).catch(() => undefined);
    }
    await this.active;
    await channel?.close().catch(() => undefined);
    await this.running;
  }

  private async run(handlers: Map<string, EventSubscription>) {
    const queue = `${eventExchange}.${this.service}`;
    const signal = this.stop.signal;
    while (!signal.aborted) {
      try {
        const channel = await this.rabbitMq.createConfirmChannel();
        this.channel = channel;
        if (signal.aborted) return;

        const closed = new Promise<void>((resolve) => channel.once('close', resolve));
        await channel.assertExchange(eventExchange, 'topic', { durable: true });
        await channel.assertQueue(`${queue}.dead-letter`, { durable: true });
        await channel.assertQueue(queue, {
          durable: true,
          deadLetterExchange: '',
          deadLetterRoutingKey: `${queue}.dead-letter`,
          arguments: {
            'x-queue-type': 'quorum',
            'x-delivery-limit': 3,
            'x-delayed-retry-type': 'all',
            'x-delayed-retry-min': 1_000,
            'x-delayed-retry-max': 1_000,
            'x-dead-letter-strategy': 'at-least-once',
            'x-overflow': 'reject-publish',
          },
        });
        for (const type of new Set([...handlers.values()].map((handler) => handler.type))) {
          await channel.bindQueue(queue, eventExchange, type);
        }
        await channel.prefetch(1);
        const { consumerTag } = await channel.consume(queue, (message) => {
          if (!message) {
            void channel.close().catch(() => undefined);
            return;
          }
          this.active = this.receive(channel, message, handlers).catch((error: unknown) => {
            this.logger.error(error);
            void channel.close().catch(() => undefined);
          });
        });
        this.consumerTag = consumerTag;
        await closed;
      } catch (error) {
        if (!signal.aborted) this.logger.error(error);
      } finally {
        await this.active;
        await this.channel?.close().catch(() => undefined);
        this.channel = undefined;
        this.consumerTag = undefined;
      }
      await delay(1_000, undefined, { signal }).catch(() => undefined);
    }
  }

  private async receive(
    channel: Channel,
    message: ConsumeMessage,
    handlers: Map<string, EventSubscription>,
  ) {
    let processed: boolean;
    try {
      const event = decodeEvent(message.content);
      const handler = handlers.get(`${event.type}:${event.version}`);
      if (!handler) throw new InvalidEventError('Unexpected event delivery');
      const { exchange, routingKey } = message.fields;
      if (
        this.retryDelivery &&
        exchange === '' &&
        routingKey === `${eventExchange}.${this.service}`
      ) {
        processed = await this.retryDelivery(message, () => this.process(event, handler));
      } else {
        if (routingKey !== event.type) throw new InvalidEventError('Unexpected event route');
        processed = await this.process(event, handler);
      }
    } catch (error) {
      if (error instanceof InvalidEventError) {
        this.logger.warn(error.message);
        channel.reject(message, false);
      } else {
        this.logger.error(error instanceof Error ? error.message : 'Event processing failed');
        channel.reject(message, true);
      }
      return;
    }
    if (processed) channel.ack(message);
    else channel.nack(message, false, true);
  }

  private async process(event: EventEnvelope, handler: EventSubscription) {
    const key = `${eventExchange}:${this.service}:${event.eventId}`;
    const claim = randomUUID();
    if (!(await this.redis.set(key, claim, 'EX', claimSeconds, 'NX'))) {
      return (await this.redis.get(key)) === 'processed';
    }

    const refresh = setInterval(
      () => {
        void this.redis
          .eval(
            `${checkClaim} return redis.call('EXPIRE', KEYS[1], ARGV[2])`,
            1,
            key,
            claim,
            claimSeconds,
          )
          .catch((error: unknown) => this.logger.error(error));
      },
      (claimSeconds / 2) * 1_000,
    ).unref();

    try {
      await handler.handle(event);
      const saved = await this.redis.eval(
        `${checkClaim} return redis.call('SET', KEYS[1], 'processed', 'EX', ARGV[2])`,
        1,
        key,
        claim,
        processedSeconds,
      );
      if (saved !== 'OK') throw new Error(`Lost claim for event ${event.eventId}`);
      return true;
    } catch (error) {
      await this.redis.eval(`${checkClaim} return redis.call('DEL', KEYS[1])`, 1, key, claim);
      throw error;
    } finally {
      clearInterval(refresh);
    }
  }
}
