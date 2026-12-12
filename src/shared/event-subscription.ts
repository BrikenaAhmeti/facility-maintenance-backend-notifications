import { plainToInstance, type ClassConstructor } from 'class-transformer';
import { validate } from 'class-validator';
import { InvalidEventError, isRecord, type EventEnvelope } from './event';

export interface EventSubscription {
  type: string;
  version: number;
  handle(event: EventEnvelope): Promise<void>;
}

export function eventSubscription<T extends object>(
  type: string,
  version: number,
  schema: ClassConstructor<T>,
  handler: (event: EventEnvelope<T>) => Promise<void> | void,
): EventSubscription {
  return {
    type,
    version,
    async handle(event) {
      const invalidData = `Invalid data for ${type} v${version}`;
      if (!isRecord(event.data)) throw new InvalidEventError(invalidData);

      const data = plainToInstance(schema, event.data);
      const errors = await validate(data, {
        whitelist: true,
        forbidNonWhitelisted: true,
        forbidUnknownValues: true,
        validationError: { target: false, value: false },
      });
      if (errors.length) throw new InvalidEventError(invalidData);
      await handler({ ...event, data });
    },
  };
}
