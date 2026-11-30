import { ServiceUnavailableException } from '@nestjs/common';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Database } from '../database/database';
import type { RedisClient } from '../shared/redis-client';
import { HealthController } from './health-controller';

test('reports the database and Redis as up when both respond', async (context) => {
  const database = { ping: async () => {} } as Database;
  const disconnect = context.mock.fn();
  const redis = {
    duplicate: () => ({ ping: async () => 'PONG', disconnect }),
  } as unknown as RedisClient;

  assert.deepEqual(await new HealthController(database, redis).getHealth(), {
    status: 'ok',
    checks: { database: 'up', redis: 'up' },
  });
  assert.equal(disconnect.mock.callCount(), 1);
});

test('reports a Redis outage and closes the probe', async (context) => {
  const database = { ping: async () => {} } as Database;
  const disconnect = context.mock.fn();
  const redis = {
    duplicate: () => ({
      ping: async () => {
        throw new Error('Redis unavailable');
      },
      disconnect,
    }),
  } as unknown as RedisClient;

  await assert.rejects(
    new HealthController(database, redis).getHealth(),
    (error: ServiceUnavailableException) => {
      assert.equal(error.getStatus(), 503);
      assert.deepEqual(error.getResponse(), {
        message: 'Dependency health check failed',
        details: { database: 'up', redis: 'down' },
      });
      return true;
    },
  );
  assert.equal(disconnect.mock.callCount(), 1);
});
