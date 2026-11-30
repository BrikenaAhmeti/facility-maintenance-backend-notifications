import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createApp } from '../src/main';

test('serves GET /health outside the global API prefix', async (context) => {
  const app = await createApp({ logger: false });
  context.after(() => app.close());

  await app.listen(0, '127.0.0.1');
  const url = await app.getUrl();

  const response = await fetch(`${url}/health`);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { status: 'ok' });

  const prefixedResponse = await fetch(`${url}/api/v1/health`);
  assert.equal(prefixedResponse.status, 404);
  await prefixedResponse.body?.cancel();
});
