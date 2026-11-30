import type { Request } from 'express';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export const correlationIdHeader = 'x-correlation-id';
export const correlationContext = new AsyncLocalStorage<string>();

export function requestCorrelationId(request: Request) {
  return request.get(correlationIdHeader)?.trim() || randomUUID();
}
