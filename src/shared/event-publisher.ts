import { Inject, Injectable } from '@nestjs/common';
import type { ConfirmChannel } from 'amqplib';
import { randomUUID } from 'node:crypto';
import {
  decodeEvent,
  eventExchange,
  eventService,
  type EventEnvelope,
  type NewEvent,
} from './event';
import { RabbitMqClient } from './rabbitmq-client';

@Injectable()
export class EventPublisher {
  private channel?: Promise<ConfirmChannel>;

  constructor(
    private readonly rabbitMq: RabbitMqClient,
    @Inject(eventService) private readonly service: string,
  ) {}

  async publish<T>({ type, version, data, eventId, occurredAt }: NewEvent<T>) {
    const event: EventEnvelope<T> = {
      eventId: eventId ?? randomUUID(),
      type,
      version,
      producer: this.service,
      occurredAt: occurredAt ?? new Date().toISOString(),
      data,
    };
    const content = Buffer.from(JSON.stringify(event));
    decodeEvent(content);

    const channel = await this.getChannel();
    await new Promise<void>((resolve, reject) => {
      channel.publish(
        eventExchange,
        event.type,
        content,
        { contentType: 'application/json', persistent: true, messageId: event.eventId },
        (error: Error | null) => (error ? reject(error) : resolve()),
      );
    });
    return event;
  }

  private getChannel() {
    if (this.channel) return this.channel;
    const opening = this.rabbitMq.createConfirmChannel().then(async (channel) => {
      channel.once('close', reset);
      try {
        await channel.assertExchange(eventExchange, 'topic', { durable: true });
        return channel;
      } catch (error) {
        await channel.close().catch(() => undefined);
        throw error;
      }
    });
    const reset = () => {
      if (this.channel === opening) this.channel = undefined;
    };
    void opening.catch(reset);
    this.channel = opening;
    return opening;
  }
}
