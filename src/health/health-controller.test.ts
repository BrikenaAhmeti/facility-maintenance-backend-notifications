import assert from 'node:assert/strict';
import { test } from 'node:test';
import { HealthController } from './health-controller';

test('reports a healthy service', () => {
  assert.deepEqual(new HealthController().getHealth(), { status: 'ok' });
});
