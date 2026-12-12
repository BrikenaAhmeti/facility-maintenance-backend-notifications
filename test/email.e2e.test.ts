import assert from 'node:assert/strict';
import { generateKeyPairSync, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Database } from '../src/database/database';
import { EmailConfig } from '../src/email/email-config';
import { EmailConsumer } from '../src/email/email-consumer';
import { EmailDelivery, type DeliveryRecord } from '../src/email/email-delivery';
import { createApp } from '../src/main';
import { eventExchange, type EventEnvelope } from '../src/shared/event';
import { RabbitMqClient } from '../src/shared/rabbitmq-client';
import { RedisClient } from '../src/shared/redis-client';

class TestEmailConsumer extends EmailConsumer {
  async handle(event: EventEnvelope) {
    const subscription = this.subscriptions.find(
      ({ type, version }) => type === event.type && version === event.version,
    );
    assert.ok(subscription);
    await subscription.handle(event);
  }
}

function smtpInbox() {
  const failures = new Map<string, number>();
  const attempts: { recipient: string; mail: string }[] = [];
  const server = createServer((socket) => {
    let buffer = '';
    let recipient = '';
    let body: string[] | undefined;
    socket.setEncoding('utf8');
    socket.write('220 localhost ESMTP\r\n');
    socket.on('data', (data: string) => {
      buffer += data;
      const lines = buffer.split('\r\n');
      buffer = lines.pop() ?? '';
      for (const line of lines) {
        if (body) {
          if (line !== '.') {
            body.push(line);
            continue;
          }
          attempts.push({ recipient, mail: body.join('\r\n') });
          body = undefined;
          const remaining = failures.get(recipient) ?? 0;
          failures.set(recipient, Math.max(0, remaining - 1));
          socket.write(remaining ? '451 Temporary server error\r\n' : '250 Accepted\r\n');
        } else if (line.startsWith('RCPT TO:')) {
          recipient = /^RCPT TO:<([^>]+)>/.exec(line)?.[1] ?? '';
          socket.write('250 OK\r\n');
        } else if (line === 'DATA') {
          body = [];
          socket.write('354 Continue\r\n');
        } else if (line === 'QUIT') {
          socket.end('221 Bye\r\n');
        } else {
          socket.write('250 OK\r\n');
        }
      }
    });
  });
  return { server, failures, attempts };
}

function bodyFrom(mail: string) {
  const separator = mail.indexOf('\r\n\r\n');
  const headers = mail.slice(0, separator);
  const body = mail.slice(separator + 4);
  if (/Content-Transfer-Encoding: base64/i.test(headers)) {
    return Buffer.from(body, 'base64').toString('utf8');
  }
  if (/Content-Transfer-Encoding: quoted-printable/i.test(headers)) {
    return Buffer.from(
      body
        .replace(/=\r\n/g, '')
        .replace(/=([a-f0-9]{2})/gi, (_, hex: string) =>
          String.fromCharCode(Number.parseInt(hex, 16)),
        ),
      'latin1',
    ).toString('utf8');
  }
  return body;
}

function emailEvent(type: string, data: object, version = 1): EventEnvelope {
  return {
    eventId: randomUUID(),
    type,
    version,
    producer: 'identity',
    occurredAt: new Date().toISOString(),
    data,
  };
}

async function waitFor(check: () => Promise<boolean>) {
  const deadline = Date.now() + 10_000;
  while (!(await check())) {
    assert.ok(Date.now() < deadline, 'Timed out waiting for RabbitMQ delivery');
    await delay(50);
  }
}

test(
  'delivers localized email, persists SMTP outcomes, and bounds redelivery',
  { skip: process.env.E2E_USE_SERVICES !== 'true', timeout: 30_000 },
  async (context) => {
    const useBroker = Boolean(process.env.RABBITMQ_URL && process.env.REDIS_URL);
    const { server, failures, attempts } = smtpInbox();
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    context.after(() => new Promise<void>((resolve) => server.close(() => resolve())));

    const address = server.address();
    assert.ok(address && typeof address !== 'string');
    const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    process.env.JWT_PUBLIC_KEY = publicKey.export({ type: 'spki', format: 'pem' });
    process.env.CORS_ORIGIN = 'https://app.example.test';
    process.env.RABBITMQ_URL ??= 'amqp://guest:guest@127.0.0.1:5672';
    process.env.REDIS_URL ??= 'redis://127.0.0.1:6379';
    process.env.SMTP_HOST = '127.0.0.1';
    process.env.SMTP_PORT = String(address.port);
    process.env.SMTP_FROM = 'notifications@example.test';
    process.env.WEB_APP_URL = 'https://app.example.test/facility';

    const app = await createApp({ logger: false });
    const database = app.get(Database);
    const eventIds: string[] = [];
    context.after(async () => {
      try {
        if (eventIds.length) {
          const connection = await database.connect();
          await connection.collection<DeliveryRecord>('email_deliveries').deleteMany({
            _id: { $in: eventIds },
          });
        }
      } finally {
        await app.close();
      }
    });
    const connection = await database.connect();
    const deliveries = connection.collection<DeliveryRecord>('email_deliveries');
    const consumer = new TestEmailConsumer(
      app.get(RabbitMqClient),
      app.get(RedisClient),
      'notification',
      app.get(EmailConfig),
      app.get(EmailDelivery),
    );

    const registrationRequestId = randomUUID();
    const expiresAt = new Date(Date.now() + 60_000).toISOString();
    const cases = [
      [
        'EmailVerificationRequested',
        { email: 'verify@example.test', language: 'en', token: 'one+two' },
        'https://app.example.test/facility/verify-email?token=one%2Btwo',
      ],
      [
        'RegistrationApproved',
        { email: 'approved@example.test', language: 'sq' },
        'Kërkesa juaj për regjistrim është miratuar.',
      ],
      [
        'EmailVerificationRequested',
        {
          email: 'verify-code@example.test',
          language: 'sq',
          registrationRequestId,
          code: '098765',
          expiresAt,
        },
        'https://app.example.test/facility/verify-email?requestId=' + registrationRequestId,
        2,
      ],
      [
        'RegistrationApproved',
        {
          email: 'approved-link@example.test',
          language: 'en',
          registrationRequestId,
          organizationId: randomUUID(),
          userId: randomUUID(),
          token: 'approval+token',
          expiresAt,
        },
        'https://app.example.test/facility/activate?token=approval%2Btoken',
        2,
      ],
      [
        'RegistrationRejected',
        {
          email: 'rejected@example.test',
          language: 'en',
          reason: 'Registration details are incomplete.',
        },
        'Registration details are incomplete.',
      ],
      [
        'UserInvited',
        { email: 'invited@example.test', language: 'sq', token: 'invite-token' },
        'https://app.example.test/facility/activate?token=invite-token',
      ],
    ] as const;
    for (const [type, data, text, version] of cases) {
      const event = emailEvent(type, data, version);
      eventIds.push(event.eventId);
      await consumer.handle(event);
      const latest = attempts.at(-1);
      assert.equal(latest?.recipient, data.email);
      assert.ok(latest && bodyFrom(latest.mail).includes(text));
      const record = await deliveries.findOne({ _id: event.eventId });
      assert.deepEqual(
        [record?.type, record?.recipient, record?.status, record?.attempts, record?.error],
        [type, data.email, 'sent', 1, null],
      );
    }
    const verification = attempts.find(({ recipient }) => recipient === 'verify-code@example.test');
    assert.ok(verification && bodyFrom(verification.mail).includes('098765'));

    const email = 'reset@example.test';
    const data = {
      email,
      language: 'sq',
      userId: randomUUID(),
      code: '012345',
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    };
    const reset = emailEvent('PasswordResetRequested', data);
    eventIds.push(reset.eventId);
    failures.set(email, 3);
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      await assert.rejects(consumer.handle(reset), /SMTP delivery failed.*451/);
      const record = await deliveries.findOne({ _id: reset.eventId });
      assert.equal(record?.status, 'failed');
      assert.equal(record.attempts, attempt);
      assert.match(String(record.error), /451/);
    }
    await consumer.handle(reset);
    await consumer.handle(reset);
    const sent = await deliveries.findOne({ _id: reset.eventId });
    assert.equal(sent?.status, 'sent');
    assert.equal(sent.attempts, 4);
    assert.equal(sent.error, null);
    assert.doesNotMatch(JSON.stringify(sent), /012345|Temporary server error/);
    const resetAttempts = attempts.filter(({ recipient }) => recipient === email);
    assert.equal(resetAttempts.length, 4);
    assert.match(bodyFrom(resetAttempts[3].mail), /Përdorni këtë kod/);
    assert.match(bodyFrom(resetAttempts[3].mail), /\b012345\b/);
    assert.match(
      bodyFrom(resetAttempts[3].mail),
      /https:\/\/app\.example\.test\/facility\/reset-password\r?\n/,
    );

    const failed = emailEvent('PasswordResetRequested', data);
    eventIds.push(failed.eventId);
    failures.set(email, 5);
    for (let attempt = 0; attempt < 4; attempt += 1) {
      await assert.rejects(consumer.handle(failed), /SMTP delivery failed.*451/);
    }
    await assert.rejects(consumer.handle(failed), /Email delivery attempts exhausted/);
    assert.equal(attempts.filter(({ recipient }) => recipient === email).length, 8);

    const invalid = emailEvent('PasswordResetRequested', { ...data, code: '123' });
    await assert.rejects(consumer.handle(invalid), /Invalid data/);
    assert.equal(await deliveries.findOne({ _id: invalid.eventId }), null);

    if (useBroker) {
      await context.test(
        'RabbitMQ retries delivery three times and dead-letters failures',
        async () => {
          const rabbitMq = app.get(RabbitMqClient);
          await app.init();
          await waitFor(async () => {
            const channel = await rabbitMq.createConfirmChannel();
            try {
              return (await channel.checkQueue('events.notification')).consumerCount > 0;
            } catch {
              return false;
            } finally {
              await channel.close().catch(() => undefined);
            }
          });

          const recipient = 'rabbitmq@example.test';
          const event = emailEvent('PasswordResetRequested', { ...data, email: recipient });
          const deadLetterQueue = 'events.notification.dead-letter';
          eventIds.push(event.eventId);
          failures.set(recipient, 5);
          const channel = await rabbitMq.createConfirmChannel();
          try {
            const before = (await channel.checkQueue(deadLetterQueue)).messageCount;
            channel.publish(eventExchange, event.type, Buffer.from(JSON.stringify(event)), {
              persistent: true,
            });
            await channel.waitForConfirms();
            await waitFor(
              async () => (await channel.checkQueue(deadLetterQueue)).messageCount > before,
            );

            const record = await deliveries.findOne({ _id: event.eventId });
            assert.equal(record?.status, 'failed');
            assert.equal(record.attempts, 4);
            assert.equal(attempts.filter(({ recipient: email }) => email === recipient).length, 4);
          } finally {
            await channel.close();
          }
        },
      );
    }
  },
);
