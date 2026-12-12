import { isISO8601 } from 'class-validator';

export const eventExchange = 'events';
export const eventService = Symbol('eventService');

export interface EventEnvelope<T = unknown> {
  eventId: string;
  type: string;
  version: number;
  producer: string;
  occurredAt: string;
  data: T;
}

export type NewEvent<T = unknown> = Pick<EventEnvelope<T>, 'type' | 'version' | 'data'> &
  Partial<Pick<EventEnvelope<T>, 'eventId' | 'occurredAt'>>;

export class InvalidEventError extends Error {}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isEventType(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length <= 255 &&
    /^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$/.test(value)
  );
}

export function isEventVersion(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

export function decodeEvent(content: Buffer): EventEnvelope {
  let value: unknown;
  try {
    value = JSON.parse(content.toString('utf8'));
  } catch {
    throw new InvalidEventError('Event body must be valid JSON');
  }

  if (!isRecord(value)) throw new InvalidEventError('Invalid event envelope');
  const { eventId, type, version, producer, occurredAt, data } = value;
  if (
    typeof eventId !== 'string' ||
    !eventId.trim() ||
    Buffer.byteLength(eventId) > 255 ||
    !isEventType(type) ||
    !isEventVersion(version) ||
    typeof producer !== 'string' ||
    !producer.trim() ||
    typeof occurredAt !== 'string' ||
    !occurredAt.includes('T') ||
    !isISO8601(occurredAt, { strict: true, strictSeparator: true }) ||
    !Object.hasOwn(value, 'data') ||
    Object.keys(value).length !== 6
  ) {
    throw new InvalidEventError('Invalid event envelope');
  }

  return { eventId, type, version, producer, occurredAt, data };
}
