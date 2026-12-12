import assert from 'node:assert/strict';
import { generateKeyPairSync } from 'node:crypto';
import { test } from 'node:test';
import { Database } from '../src/database/database';
import { configureNotificationsTransport, createApp, notificationsQueue } from '../src/main';
import { RabbitMqClient } from '../src/shared/rabbitmq-client';
import { RedisClient } from '../src/shared/redis-client';

test('serves public health and metrics outside the global API prefix', async (context) => {
  const useServices = process.env.E2E_USE_SERVICES === 'true';
  const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  process.env.JWT_PUBLIC_KEY = publicKey.export({ type: 'spki', format: 'pem' });
  process.env.CORS_ORIGIN = 'http://localhost:5173';
  process.env.SMTP_HOST = '127.0.0.1';
  process.env.SMTP_PORT = '1025';
  process.env.SMTP_FROM = 'notifications@example.test';
  process.env.WEB_APP_URL = 'https://app.example.test';
  if (!useServices) {
    process.env.REDIS_URL = 'redis://127.0.0.1:6379';
    process.env.RABBITMQ_URL = 'amqp://guest:guest@127.0.0.1:5672';
    process.env.MONGO_URL = 'mongodb://127.0.0.1:27017/notifications';
  }

  const app = await createApp({ logger: false });
  context.after(() => app.close());
  const rabbitMq = app.get(RabbitMqClient);
  context.mock.method(rabbitMq, 'createConfirmChannel', async () => {
    throw new Error('Event consumer disabled for health check');
  });

  const database = app.get(Database);
  const ping = context.mock.method(
    database,
    'ping',
    useServices ? database.ping.bind(database) : async () => {},
  );
  if (!useServices) {
    const redis = app.get(RedisClient);
    const probe = redis.duplicate({ lazyConnect: true });
    context.mock.method(probe, 'ping', async () => 'PONG');
    context.mock.method(redis, 'duplicate', () => probe);
  }

  if (useServices) configureNotificationsTransport(app);
  await app.listen(0, '127.0.0.1');

  if (useServices) {
    const rabbit = await rabbitMq.connect();
    const channel = await rabbit.createChannel();
    try {
      await app.startAllMicroservices();
      const queue = await channel.checkQueue(notificationsQueue);
      assert.equal(queue.consumerCount, 1);
    } finally {
      await channel.close();
    }
  }
  const url = await app.getUrl();

  const response = await fetch(`${url}/health`, {
    headers: { origin: process.env.CORS_ORIGIN, 'x-correlation-id': 'health-check' },
  });
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), {
    status: 'ok',
    checks: { database: 'up', redis: 'up' },
  });
  assert.equal(response.headers.get('x-correlation-id'), 'health-check');
  assert.equal(response.headers.get('access-control-allow-origin'), process.env.CORS_ORIGIN);
  assert.equal(response.headers.get('x-content-type-options'), 'nosniff');

  const prefixedResponse = await fetch(`${url}/api/v1/health`);
  assert.equal(prefixedResponse.status, 404);
  const correlationId = prefixedResponse.headers.get('x-correlation-id');
  assert.match(correlationId ?? '', /^[0-9a-f-]{36}$/);
  const { timestamp, ...error } = (await prefixedResponse.json()) as {
    timestamp: string;
    [key: string]: unknown;
  };
  assert.equal(new Date(timestamp).toISOString(), timestamp);
  assert.deepEqual(error, {
    statusCode: 404,
    error: 'Not Found',
    message: 'Cannot GET /api/v1/health',
    details: null,
    path: '/api/v1/health',
    correlationId,
  });

  const firstScrape = await fetch(`${url}/metrics`);
  assert.equal(firstScrape.status, 200);
  await firstScrape.text();

  const secondScrape = await fetch(`${url}/metrics`);
  assert.match(secondScrape.headers.get('content-type') ?? '', /^text\/plain/);
  const metrics = await secondScrape.text();
  assert.match(metrics, /process_cpu_seconds_total/);
  assert.match(metrics, /http_requests_total\{method="GET",route="\/health",status_code="200"\} 1/);
  assert.match(metrics, /http_request_duration_seconds_count/);
  assert.doesNotMatch(metrics, /route="\/metrics"/);

  ping.mock.mockImplementation(async () => {
    throw new Error('Database unavailable');
  });
  const unhealthy = await fetch(`${url}/health`);
  assert.equal(unhealthy.status, 503);
  const failure = (await unhealthy.json()) as { details: unknown };
  assert.deepEqual(failure.details, { database: 'down', redis: 'up' });

  const prefixedMetrics = await fetch(`${url}/api/v1/metrics`);
  assert.equal(prefixedMetrics.status, 404);
  await prefixedMetrics.body?.cancel();
});
