import type { INestApplicationContext } from '@nestjs/common';
import { EventPublisher } from './event-publisher';
import type { NewEvent } from './event';

type ReplayEvent = Pick<NewEvent, 'type' | 'version' | 'data'>;

export abstract class EventReplay {
  abstract events(): Iterable<ReplayEvent> | AsyncIterable<ReplayEvent>;
}

export async function replayEvents(app: INestApplicationContext) {
  let source: EventReplay;
  try {
    source = app.get(EventReplay);
  } catch {
    throw new Error('Register an EventReplay provider to publish the current service state');
  }

  const publisher = app.get(EventPublisher);
  let published = 0;
  for await (const { type, version, data } of source.events()) {
    await publisher.publish({ type, version, data });
    published += 1;
  }
  return published;
}
