import { Logger } from '@nestjs/common';
import type { Channel, ConsumeMessage } from 'amqplib';
import { SignJWT } from 'jose';
import assert from 'node:assert/strict';
import { generateKeyPairSync, randomUUID } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { test, type TestContext } from 'node:test';
import { inspect } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import WebSocket from 'ws';
import { AuditLog } from '../src/audit/audit-log';
import { Database } from '../src/database/database';
import { DeadLetters } from '../src/dead-letters/dead-letters';
import { EmailConfig } from '../src/email/email-config';
import { EmailConsumer } from '../src/email/email-consumer';
import { EmailDelivery, type DeliveryRecord } from '../src/email/email-delivery';
import type { EmailLanguage, UserRole } from '../src/email/email-events';
import { RegistrationEmailStore } from '../src/email/registration-email-store';
import { createApp } from '../src/main';
import { NotificationEvents } from '../src/notifications/notification-events';
import { eventExchange, type EventEnvelope } from '../src/shared/event';
import { RabbitMqClient } from '../src/shared/rabbitmq-client';
import { RedisClient } from '../src/shared/redis-client';

const mailpitApi = process.env.MAILPIT_API_URL;
const mailpitPort = process.env.SMTP_PORT ?? '1025';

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
  const responses = new Map<string, number>();
  const attempts: { recipient: string; mail: string; accepted: boolean }[] = [];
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
          const remaining = failures.get(recipient) ?? 0;
          attempts.push({ recipient, mail: body.join('\r\n'), accepted: remaining === 0 });
          body = undefined;
          failures.set(recipient, Math.max(0, remaining - 1));
          socket.write(
            remaining
              ? `${responses.get(recipient) ?? 451} Test server error 012345 activation-token-for-log-test\r\n`
              : '250 Accepted\r\n',
          );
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
  return { server, failures, responses, attempts };
}

function mimePart(mail: string, type: string): Buffer | undefined {
  const separator = mail.indexOf('\r\n\r\n');
  if (separator < 0) return;
  const headers = mail.slice(0, separator);
  const body = mail.slice(separator + 4);
  const boundary = /boundary="?([^";\r\n]+)"?/i.exec(headers)?.[1];
  if (boundary) {
    for (const part of body.split('--' + boundary).slice(1, -1)) {
      const content = mimePart(part.trimStart(), type);
      if (content) return content;
    }
    return;
  }
  if (!headers.toLowerCase().includes('content-type: ' + type)) return;
  if (/Content-Transfer-Encoding: base64/i.test(headers)) return Buffer.from(body, 'base64');
  if (/Content-Transfer-Encoding: quoted-printable/i.test(headers)) {
    return Buffer.from(
      body
        .replace(/=\r\n/g, '')
        .replace(/=([a-f0-9]{2})/gi, (_, hex: string) =>
          String.fromCharCode(Number.parseInt(hex, 16)),
        ),
      'latin1',
    );
  }
  return Buffer.from(body);
}

const bodyFrom = (mail: string) => mimePart(mail, 'text/plain')?.toString('utf8') ?? '';

async function captureEmail(context: TestContext, recipients: string[]) {
  if (mailpitApi) {
    process.env.SMTP_PORT = mailpitPort;
    return async () => {
      const response = await fetch(new URL('/api/v1/messages?limit=100', mailpitApi));
      assert.equal(response.status, 200);
      const inbox = (await response.json()) as {
        messages: { ID: string; To: { Address: string }[] }[];
      };
      return Promise.all(
        inbox.messages
          .filter(({ To }) => To.some(({ Address }) => recipients.includes(Address)))
          .map(async ({ ID, To }) => {
            assert.equal(To.length, 1);
            const source = await fetch(
              new URL('/api/v1/message/' + encodeURIComponent(ID) + '/raw', mailpitApi),
            );
            assert.equal(source.status, 200);
            return { recipient: To[0].Address, mail: await source.text() };
          }),
      );
    };
  }

  const inbox = smtpInbox();
  inbox.server.listen(0, '127.0.0.1');
  await once(inbox.server, 'listening');
  const address = inbox.server.address();
  assert.ok(address && typeof address !== 'string');
  process.env.SMTP_PORT = String(address.port);
  context.after(() => new Promise<void>((resolve) => inbox.server.close(() => resolve())));
  return async () => inbox.attempts;
}

function emailEvent<T extends object>(type: string, data: T, version = 1): EventEnvelope<T> {
  return {
    eventId: randomUUID(),
    type,
    version,
    producer: 'identity',
    occurredAt: new Date().toISOString(),
    data,
  };
}

type MemberFixture = { userId: string; role: UserRole; unitIds?: string[]; active?: boolean };

function clientAccess(
  orgId: string,
  membershipRevision: number,
  members: MemberFixture[],
  active = true,
) {
  return emailEvent('ClientAccessSnapshot', {
    orgId,
    membershipRevision,
    active,
    mode: 'self',
    manualHold: !active,
    billingSuspendedAt: null,
    startsAt: null,
    endsAt: null,
    paidThrough: null,
    graceEndsAt: null,
    cancelAt: null,
    grantExpiresAt: null,
    members: members.map(({ userId, role, unitIds = [], active: enabled = true }) => ({
      userId,
      role,
      unitIds,
      status: enabled ? 'active' : 'deactivated',
      active: active && enabled,
      skills: [],
    })),
  });
}

function platformAccess(userId: string, role: UserRole, membershipRevision = 1, active = true) {
  return emailEvent('PlatformTeamMemberSnapshot', {
    userId,
    orgId: null,
    role,
    membershipRevision,
    active,
    status: active ? 'active' : 'deactivated',
    unitIds: [],
    cityCodes: [],
    skills: [],
    allSkills: false,
    permissions: [],
  });
}

async function waitFor(check: () => Promise<boolean>, description = 'RabbitMQ delivery') {
  const deadline = Date.now() + 10_000;
  while (!(await check())) {
    assert.ok(Date.now() < deadline, 'Timed out waiting for ' + description);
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
    const contactIds: string[] = [];
    context.after(async () => {
      try {
        if (eventIds.length) {
          const connection = await database.connect();
          await connection.collection<DeliveryRecord>('email_deliveries').deleteMany({
            _id: { $in: eventIds },
          });
          await connection.collection('audit_logs').deleteMany({
            correlationId: { $in: eventIds },
          });
          await connection.collection<{ _id: string }>('registration_email_recipients').deleteMany({
            _id: { $in: contactIds },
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
      app.get(RegistrationEmailStore),
      app.get(NotificationEvents),
      app.get(AuditLog),
      app.get(DeadLetters),
    );

    const registrationRequestId = randomUUID();
    const approvedRequestId = randomUUID();
    const invitationId = randomUUID();
    contactIds.push(registrationRequestId, approvedRequestId);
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
          verificationId: randomUUID(),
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
          registrationRequestId: approvedRequestId,
          organizationId: randomUUID(),
          userId: randomUUID(),
          invitationId: randomUUID(),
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
        { email: 'invited@example.test', language: 'sq', token: 'invite-token', invitationId },
        'https://app.example.test/facility/activate?token=invite-token',
      ],
    ] as const;
    for (const [type, data, text, version] of cases) {
      const event = emailEvent(type, data, version);
      const deliveryId =
        type === 'RegistrationApproved' && version === 2
          ? type + ':' + approvedRequestId
          : type === 'UserInvited'
            ? type + ':' + invitationId
            : event.eventId;
      eventIds.push(deliveryId);
      await consumer.handle(event);
      const latest = attempts.at(-1);
      assert.equal(latest?.recipient, data.email);
      assert.ok(latest && bodyFrom(latest.mail).includes(text));
      const record = await deliveries.findOne({ _id: deliveryId });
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

    await context.test(
      'logs retryable SMTP failures without mail content or recipient',
      async (logging) => {
        const event = emailEvent('UserInvited', {
          email: 'log-audit@example.test',
          language: 'en',
          token: 'activation-token-for-log-test',
        });
        eventIds.push(event.eventId);
        failures.set('log-audit@example.test', 1);
        const channel = new EventEmitter();
        let receive: ((message: ConsumeMessage) => void) | undefined;
        let rejected = false;
        const broker = Object.assign(channel, {
          assertExchange: async () => {},
          assertQueue: async () => {},
          bindQueue: async () => {},
          prefetch: async () => {},
          consume: async (_: string, callback: (message: ConsumeMessage) => void) => {
            receive = callback;
            return { consumerTag: 'test-consumer' };
          },
          cancel: async () => {},
          close: async () => {
            channel.emit('close');
          },
          reject: (_: ConsumeMessage, retry: boolean) => {
            rejected = retry;
          },
        });
        logging.mock.method(
          app.get(RabbitMqClient),
          'createConfirmChannel',
          async () => broker as unknown as Channel,
        );
        logging.mock.method(app.get(RedisClient), 'set', async () => 'OK');
        logging.mock.method(app.get(RedisClient), 'eval', async () => 'OK');
        const log = logging.mock.method(Logger.prototype, 'error', () => {});

        consumer.onModuleInit();
        try {
          await waitFor(async () => Boolean(receive));
          assert.ok(receive);
          receive({
            content: Buffer.from(JSON.stringify(event)),
            fields: { routingKey: event.type },
          } as ConsumeMessage);
          await waitFor(async () => rejected);
          const entries = inspect(
            log.mock.calls.map(({ arguments: args }) => args),
            { depth: 5 },
          );
          assert.match(entries, /SMTP delivery failed 451/);
          assert.doesNotMatch(
            entries,
            /012345|activation-token-for-log-test|log-audit@example.test|Test server error/,
          );
          const record = await deliveries.findOne({ _id: event.eventId });
          assert.deepEqual([record?.status, record?.error], ['failed', 'SMTP delivery failed 451']);
          assert.doesNotMatch(JSON.stringify(record), /012345|activation-token-for-log-test/);
          const audit = await connection
            .collection('audit_logs')
            .findOne({ correlationId: event.eventId });
          assert.equal(audit?.action, 'notification.email_delivery');
          assert.equal(audit?.outcome, 'failed');
          assert.doesNotMatch(
            JSON.stringify(audit),
            /activation-token-for-log-test|log-audit@example.test|SMTP delivery failed/,
          );
        } finally {
          await consumer.onModuleDestroy();
        }
      },
    );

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
          eventIds.push(event.eventId);
          failures.set(recipient, 5);
          const channel = await rabbitMq.createConfirmChannel();
          try {
            channel.publish(eventExchange, event.type, Buffer.from(JSON.stringify(event)), {
              persistent: true,
            });
            await channel.waitForConfirms();
            await waitFor(async () =>
              Boolean(
                await connection
                  .collection('notification_dead_letters')
                  .findOne({ eventId: event.eventId, status: 'failed' }),
              ),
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

test(
  'routes registration and payment emails, carries the brand logo and deduplicates replay',
  { skip: process.env.E2E_USE_SERVICES !== 'true', timeout: 30_000 },
  async (context) => {
    const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    process.env.JWT_PUBLIC_KEY = publicKey.export({ type: 'spki', format: 'pem' });
    process.env.CORS_ORIGIN = 'https://app.example.test';
    process.env.RABBITMQ_URL ??= 'amqp://guest:guest@127.0.0.1:5672';
    process.env.REDIS_URL ??= 'redis://127.0.0.1:6379';
    process.env.SMTP_HOST = '127.0.0.1';
    process.env.SMTP_FROM = 'notifications@example.test';
    process.env.WEB_APP_URL = 'https://app.example.test/facility';
    process.env.NODE_ENV = 'test';

    const prefix = randomUUID();
    const intake = prefix + '-intake@example.test';
    const english = prefix + '-en@example.test';
    const albanian = prefix + '-sq@example.test';
    const recipients = [intake, english, albanian];
    process.env.PLATFORM_INTAKE_EMAIL = intake;

    const messages = await captureEmail(context, recipients);

    const app = await createApp({ logger: false });
    const database = await app.get(Database).connect();
    const consumer = new TestEmailConsumer(
      app.get(RabbitMqClient),
      app.get(RedisClient),
      'notification',
      app.get(EmailConfig),
      app.get(EmailDelivery),
      app.get(RegistrationEmailStore),
      app.get(NotificationEvents),
      app.get(AuditLog),
      app.get(DeadLetters),
    );
    const registrationRequestId = randomUUID();
    const secondRegistrationId = randomUUID();
    const organizationId = randomUUID();
    const userId = randomUUID();
    const expiresAt = new Date(Date.now() + 60_000).toISOString();
    const token = 'test-invitation+secret';
    const receiptId = randomUUID();
    const registrationIds = [registrationRequestId, secondRegistrationId];

    context.after(async () => {
      try {
        await database
          .collection<DeliveryRecord>('email_deliveries')
          .deleteMany({ recipient: { $in: recipients } });
        await database
          .collection<{ _id: string }>('registration_email_recipients')
          .deleteMany({ _id: { $in: registrationIds } });
        await database
          .collection('pending_payment_emails')
          .deleteMany({ registrationRequestId: { $in: registrationIds } });
      } finally {
        await app.close();
      }
    });

    function repeat(event: EventEnvelope) {
      return consumer.handle({ ...event, eventId: randomUUID() });
    }

    const failed = emailEvent('PaymentFailed', {
      registrationRequestId: secondRegistrationId,
      invoiceId: randomUUID(),
      paymentAttemptId: randomUUID(),
      amountCents: 7400,
      currency: 'EUR',
      reason: 'declined',
    });
    await consumer.handle(failed);
    assert.deepEqual(await messages(), []);

    const secondSubmitted = emailEvent('RegistrationSubmitted', {
      email: albanian,
      language: 'sq',
      registrationRequestId: secondRegistrationId,
      organizationType: 'business',
    });
    await consumer.handle(secondSubmitted);
    await repeat(secondSubmitted);
    await repeat(failed);

    const submitted = emailEvent('RegistrationSubmitted', {
      email: english,
      language: 'en',
      registrationRequestId,
      organizationType: 'private',
    });
    const payment = emailEvent('PaymentSucceeded', {
      registrationRequestId,
      invoiceId: randomUUID(),
      paymentAttemptId: randomUUID(),
      amountCents: 74000,
      currency: 'EUR',
      organizationId,
      receiptId,
    });
    const approved = emailEvent(
      'RegistrationApproved',
      {
        email: english,
        language: 'en',
        registrationRequestId,
        organizationId,
        userId,
        invitationId: randomUUID(),
        token,
        expiresAt,
      },
      2,
    );
    await consumer.handle(payment);
    await Promise.all([consumer.handle(approved), repeat(approved)]);
    await repeat(payment);
    await consumer.handle(submitted);
    await repeat(submitted);

    const activation = {
      email: english,
      language: 'en',
      orgId: organizationId,
      userId,
      fullName: 'First <Client>',
      phone: null,
      active: true,
      role: 'client_admin',
      skills: [],
      unitIds: [],
    };
    const activated = emailEvent('UserActivated', activation);
    await consumer.handle(activated);
    await repeat(activated);
    await consumer.handle(
      emailEvent('UserActivated', { ...activation, role: 'client_user', userId: randomUUID() }),
    );

    const inbox = await messages();
    assert.equal(inbox.length, 8);
    const staff = inbox.filter(({ recipient }) => recipient === intake);
    const buyer = inbox.filter(({ recipient }) => recipient === english);
    const failedBuyer = inbox.filter(({ recipient }) => recipient === albanian);
    assert.deepEqual([staff.length, buyer.length, failedBuyer.length], [3, 3, 2]);
    assert.ok(staff.some(({ mail }) => bodyFrom(mail).includes(albanian)));
    assert.ok(
      staff.some(
        ({ mail }) =>
          bodyFrom(mail).includes(english) && bodyFrom(mail).includes(registrationRequestId),
      ),
    );
    const activatedMail = staff.find(({ mail }) =>
      bodyFrom(mail).includes('activated their client'),
    );
    assert.ok(activatedMail);
    assert.match(
      mimePart(activatedMail.mail, 'text/html')?.toString() ?? '',
      /First &lt;Client&gt;/,
    );
    const failedPayment = failedBuyer.find(({ mail }) =>
      bodyFrom(mail).includes('Pagesa juaj u refuzua'),
    );
    assert.ok(failedPayment);
    assert.match(bodyFrom(failedPayment.mail), new RegExp(secondRegistrationId));
    assert.ok(
      buyer.some(({ mail }) => bodyFrom(mail).includes('We have received your application')),
    );
    assert.ok(
      failedBuyer.some(({ mail }) => bodyFrom(mail).includes('E kemi marrë aplikimin tuaj')),
    );

    const receipt = buyer.find(({ mail }) => bodyFrom(mail).includes(receiptId));
    const invitation = buyer.find(({ mail }) => bodyFrom(mail).includes('domuscare://'));
    assert.ok(receipt && invitation);
    assert.match(bodyFrom(receipt.mail), /€740\.00/);
    assert.doesNotMatch(bodyFrom(receipt.mail), /test-invitation|\/activate/);
    assert.match(
      bodyFrom(invitation.mail),
      /domuscare:\/\/activate\?token=test-invitation%2Bsecret/,
    );
    assert.match(
      bodyFrom(invitation.mail),
      /https:\/\/app\.example\.test\/facility\/activate\?token=test-invitation%2Bsecret/,
    );
    const invitationHtml = mimePart(invitation.mail, 'text/html')?.toString() ?? '';
    assert.match(invitationHtml, /href="domuscare:\/\/activate\?token=test-invitation%2Bsecret"/);
    assert.match(
      invitationHtml,
      /href="https:\/\/app\.example\.test\/facility\/activate\?token=test-invitation%2Bsecret"/,
    );
    const logo = readFileSync('assets/domuscare-email-logo.png');
    for (const { mail } of inbox) {
      assert.deepEqual(mimePart(mail, 'image/png'), logo);
      assert.match(
        mimePart(mail, 'text/html')?.toString() ?? '',
        /src="cid:[^"]+"[^>]+alt="DomusCare"/,
      );
    }

    const records = await database
      .collection<DeliveryRecord>('email_deliveries')
      .find({ recipient: { $in: recipients } })
      .toArray();
    assert.equal(records.length, 8);
    assert.ok(
      records.every(
        ({ attempts, status, error }) => attempts === 1 && status === 'sent' && error === null,
      ),
    );
    assert.doesNotMatch(JSON.stringify(records), /test-invitation|domuscare:\/\/|\/activate\?/);
    assert.deepEqual(
      await database
        .collection('pending_payment_emails')
        .find({ registrationRequestId: { $in: registrationIds } })
        .toArray(),
      [],
    );
  },
);

test(
  'delivers targeted bilingual alerts and keeps the inbox private across replicas',
  { skip: process.env.E2E_USE_SERVICES !== 'true', timeout: 45_000 },
  async (context) => {
    const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const origin = 'https://app.example.test';
    const suffix = randomUUID();
    process.env.JWT_PUBLIC_KEY = publicKey.export({ type: 'spki', format: 'pem' });
    process.env.CORS_ORIGIN = origin;
    process.env.RABBITMQ_URL ??= 'amqp://guest:guest@127.0.0.1:5672';
    process.env.REDIS_URL ??= 'redis://127.0.0.1:6379';
    process.env.SMTP_HOST = '127.0.0.1';
    process.env.SMTP_FROM = 'notifications@example.test';
    process.env.WEB_APP_URL = origin;
    process.env.PLATFORM_INTAKE_EMAIL = 'intake-' + suffix + '@example.test';

    const originalMongoUrl = process.env.MONGO_URL;
    const mongoUrl = new URL(originalMongoUrl ?? 'mongodb://127.0.0.1:27017');
    mongoUrl.pathname = '/notifications_' + suffix;
    process.env.MONGO_URL = mongoUrl.href;
    context.after(() => {
      if (originalMongoUrl) process.env.MONGO_URL = originalMongoUrl;
      else delete process.env.MONGO_URL;
    });

    const clientId = randomUUID();
    const foreignClientId = randomUUID();
    const user = (
      name: string,
      orgId: string | null,
      role: UserRole,
      language: EmailLanguage = 'en',
    ) => ({
      userId: randomUUID(),
      orgId,
      role,
      language,
      email: name + '-' + suffix + '@example.test',
      fullName: name,
      phone: null,
      active: true,
      skills: [],
      unitIds: [],
    });
    const reporter = { ...user('reporter', clientId, 'client_user'), unitIds: [randomUUID()] };
    const owner = user('owner', clientId, 'client_admin', 'sq');
    const technician = user('on-duty', clientId, 'client_technician', 'sq');
    const offDuty = user('off-duty', clientId, 'client_technician');
    const lead = user('team-lead', clientId, 'client_technician');
    const foreignOwner = user('foreign-owner', foreignClientId, 'client_admin');
    const platformAdmin = user('platform-admin', null, 'platform_admin');
    const dispatcher = user('dispatcher', null, 'dispatcher');
    const platformTech = user('platform-tech', null, 'our_technician');
    const users = [
      reporter,
      owner,
      technician,
      offDuty,
      lead,
      foreignOwner,
      platformAdmin,
      dispatcher,
      platformTech,
    ];
    const messages = await captureEmail(
      context,
      users.map(({ email }) => email),
    );

    const first = await createApp({ logger: false });
    const database = await first.get(Database).connect();
    context.after(async () => {
      try {
        await database.dropDatabase();
      } finally {
        await first.close();
      }
    });
    const second = await createApp({ logger: false });
    context.after(() => second.close());
    await Promise.all([first.listen(0, '127.0.0.1'), second.listen(0, '127.0.0.1')]);
    const firstUrl = await first.getUrl();
    const secondUrl = await second.getUrl();
    const rabbitMq = first.get(RabbitMqClient);
    const redis = first.get(RedisClient);
    await waitFor(async () => {
      const probe = await rabbitMq.createConfirmChannel();
      try {
        const queue = await probe.checkQueue('events.notification');
        const subscribers = await redis.pubsub('NUMSUB', 'notification:inbox-updates');
        return queue.consumerCount === 2 && Number(subscribers[1]) === 2;
      } catch {
        return false;
      } finally {
        await probe.close().catch(() => undefined);
      }
    }, 'both notification replicas');
    const channel = await rabbitMq.createConfirmChannel();
    context.after(() => channel.close().catch(() => undefined));

    async function publish(event: EventEnvelope) {
      channel.publish(eventExchange, event.type, Buffer.from(JSON.stringify(event)), {
        persistent: true,
      });
      await channel.waitForConfirms();
      await waitFor(
        async () => (await redis.get(`events:notification:${event.eventId}`)) === 'processed',
        event.type,
      );
    }

    for (const data of users) await publish(emailEvent('UserUpdated', data));
    await publish(clientAccess(clientId, 1, [owner, reporter, technician, offDuty, lead]));
    await publish(clientAccess(foreignClientId, 1, [foreignOwner]));
    for (const { userId, role } of [platformAdmin, dispatcher, platformTech]) {
      await publish(platformAccess(userId, role));
    }
    await publish(
      emailEvent('ClientTeamSnapshot', {
        orgId: clientId,
        membershipRevision: 2,
        mode: 'self',
        active: true,
        siteCities: [],
        members: [owner, lead, technician, offDuty].map(({ userId, role }) => ({
          userId,
          role,
          status: 'active',
          active: true,
          permissions: userId === lead.userId ? ['manage_maintenance'] : [],
          unitIds: [],
          cityCodes: [],
          skills: [],
          allSkills: false,
        })),
      }),
    );
    await publish(
      emailEvent('ClientTeamSnapshot', {
        orgId: foreignClientId,
        membershipRevision: 1,
        mode: 'managed',
        active: true,
        siteCities: [],
        members: [],
      }),
    );

    const token = (
      { userId, orgId, role, unitIds }: MemberFixture & { orgId: string | null },
      ttl = '10m',
    ) =>
      new SignJWT({ orgId, roles: [role], unitIds: unitIds ?? [] })
        .setProtectedHeader({ alg: 'RS256' })
        .setSubject(userId)
        .setExpirationTime(ttl)
        .sign(privateKey);
    const socketUrl = (base: string) => base.replace(/^http:/, 'ws:') + '/ws';
    const openInbox = async (base: string, accessToken: string) => {
      const socket = new WebSocket(socketUrl(base), ['notifications', 'bearer.' + accessToken], {
        origin,
      });
      const received: string[] = [];
      context.after(() => socket.terminate());
      socket.on('message', (message) => received.push(message.toString()));
      await once(socket, 'open');
      await waitFor(async () => received.length === 1, 'initial inbox update');
      assert.equal(socket.protocol, 'notifications');
      return { socket, received };
    };
    const request = (accessToken: string, path = '', method = 'GET') =>
      fetch(secondUrl + '/api/v1/notifications' + path, {
        method,
        headers: { Authorization: 'Bearer ' + accessToken },
      });
    const inbox = async (accessToken: string, path = '') => {
      const response = await request(accessToken, path);
      assert.equal(response.status, 200);
      assert.equal(response.headers.get('cache-control'), 'no-store');
      return (await response.json()) as {
        data: { id: string; type: string; title: string; message: string; readAt: string | null }[];
        meta: { total: number };
      };
    };
    const [
      techToken,
      foreignToken,
      ownerToken,
      reporterToken,
      adminToken,
      offDutyToken,
      leadToken,
      dispatcherToken,
    ] = await Promise.all(
      [technician, foreignOwner, owner, reporter, platformAdmin, offDuty, lead, dispatcher].map(
        (member) => token(member),
      ),
    );
    const [liveFirst, liveSecond, foreignSocket] = await Promise.all([
      openInbox(firstUrl, techToken),
      openInbox(secondUrl, techToken),
      openInbox(secondUrl, foreignToken),
    ]);
    const anonymousSocket = new WebSocket(socketUrl(firstUrl));
    const [socketError] = await once(anonymousSocket, 'error');
    assert.match(String(socketError), /401/);
    assert.equal((await fetch(secondUrl + '/api/v1/notifications')).status, 401);
    const missingToken = await token(user('unknown', clientId, 'client_user'));
    assert.equal((await request(missingToken)).status, 403);
    assert.equal((await request(missingToken, '/read-all', 'PATCH')).status, 403);
    const missingSocket = new WebSocket(
      socketUrl(firstUrl),
      ['notifications', 'bearer.' + missingToken],
      { origin },
    );
    assert.match(String((await once(missingSocket, 'error'))[0]), /403/);

    const now = new Date().toISOString();
    const target = {
      workOrderId: randomUUID(),
      clientId,
      nodeId: '507f1f77bcf86cd799439011',
      reporterId: reporter.userId,
      previousAssigneeId: null,
      occurredAt: now,
    };
    const workEvent = (type: string, data: object) => ({
      ...emailEvent(type, data),
      producer: 'maintenance',
    });
    const offer = workEvent('WorkOrderOffered', { ...target, recipientIds: [technician.userId] });
    await publish(offer);
    await waitFor(
      async () => liveFirst.received.length === 2 && liveSecond.received.length === 2,
      'update on both replicas',
    );
    for (const connection of [liveFirst, liveSecond]) {
      assert.deepEqual(
        connection.received.map((frame) => JSON.parse(frame)),
        [{ type: 'notifications.updated' }, { type: 'notifications.updated' }],
      );
    }
    await redis.del(`events:notification:${offer.eventId}`);
    await publish(offer);
    const alert = (await inbox(techToken)).data[0];
    assert.ok(alert);
    assert.equal(alert.title, 'Ofertë mirëmbajtjeje');
    assert.equal((await inbox(techToken)).meta.total, 1);
    assert.equal((await inbox(leadToken)).meta.total, 1);
    assert.equal((await inbox(offDutyToken)).meta.total, 0);
    assert.equal((await inbox(foreignToken)).meta.total, 0);
    assert.equal(foreignSocket.received.length, 1);
    assert.equal((await request(foreignToken, '/' + alert.id + '/read', 'PATCH')).status, 404);
    assert.deepEqual(await (await request(techToken, '/unread-count')).json(), { unreadCount: 1 });
    const read = await request(techToken, '/' + alert.id + '/read', 'PATCH');
    assert.equal(read.status, 200);
    assert.deepEqual(await read.json(), { unreadCount: 0 });
    assert.ok((await inbox(techToken)).data[0].readAt);

    await publish(
      workEvent('WorkOrderOffered', {
        ...target,
        clientId: foreignClientId,
        workOrderId: randomUUID(),
        reporterId: foreignOwner.userId,
        recipientIds: [platformTech.userId],
      }),
    );
    assert.equal((await inbox(dispatcherToken)).meta.total, 1);
    assert.equal((await inbox(leadToken)).meta.total, 1);

    const change = {
      ...target,
      team: 'client',
      assigneeId: technician.userId,
      number: 'WO-2026-00042',
      itemId: null,
      locationPath: ['Stairwell'],
      category: 'plumbing',
      title: 'Leak',
      description: 'private work order details',
      priority: 'normal',
      dueAt: now,
      acknowledgedAt: now,
      source: 'manual',
      createdAt: now,
    };
    await publish(
      workEvent('WorkOrderStatusChanged', {
        ...change,
        status: 'en_route',
        fromStatus: 'in_progress',
        etaMinMinutes: 60,
        etaMaxMinutes: 180,
      }),
    );
    await publish(
      workEvent('WorkOrderReopened', {
        ...change,
        status: 'reopened',
        fromStatus: 'done',
        assigneeId: null,
        previousAssigneeId: technician.userId,
        reason: 'private reason',
      }),
    );
    await publish(
      workEvent('WorkOrderMessagePosted', {
        workOrderId: target.workOrderId,
        clientId,
        nodeId: target.nodeId,
        messageId: randomUUID(),
        authorId: reporter.userId,
        participantIds: [reporter.userId, owner.userId, foreignOwner.userId],
      }),
    );
    assert.deepEqual((await inbox(reporterToken)).data.map(({ type }) => type).sort(), [
      'WorkOrderReopened',
      'WorkOrderStatusChanged',
    ]);
    assert.ok((await inbox(adminToken)).data.some(({ type }) => type === 'WorkOrderReopened'));
    assert.ok((await inbox(techToken)).data.some(({ type }) => type === 'WorkOrderReopened'));
    assert.ok((await inbox(ownerToken)).data.some(({ type }) => type === 'WorkOrderMessagePosted'));

    const billing = {
      orgId: clientId,
      subscriptionId: randomUUID(),
      registrationRequestId: randomUUID(),
      invoiceId: randomUUID(),
      dueAt: now,
      graceEndsAt: now,
      payer: { email: owner.email, language: owner.language },
      staff: [{ email: platformAdmin.email, language: platformAdmin.language }],
    };
    const recoveryToken = 'owner-only+verification';
    const billingEvents = [
      emailEvent(
        'SubscriptionRenewalFailed',
        {
          ...billing,
          organizationId: clientId,
          paymentAttemptId: null,
          amountCents: 7400,
          currency: 'EUR',
          reason: 'missed',
        },
        2,
      ),
      emailEvent('SubscriptionRenewalWarning', billing),
      emailEvent('SubscriptionAccessSuspended', billing),
      emailEvent('SubscriptionAccessRestored', {
        ...billing,
        accessActive: false,
        manualHold: true,
        paidThrough: now.slice(0, 10),
      }),
      emailEvent('SubscriptionRecoveryRequested', {
        ...billing.payer,
        orgId: clientId,
        subscriptionId: billing.subscriptionId,
        registrationRequestId: billing.registrationRequestId,
        linkId: randomUUID(),
        expiresAt: new Date(Date.now() + 60_000).toISOString(),
        token: recoveryToken,
      }),
    ];
    for (const event of billingEvents) await publish(event);
    const recovery = billingEvents.at(-1)!;
    await redis.del('events:notification:' + recovery.eventId);
    await publish(recovery);
    const localAudit = await database.collection('audit_logs').find({ clientId }).toArray();
    const recoveryActivity = localAudit.filter(
      ({ action }) => action === 'subscription.recovery_requested',
    );
    assert.equal(recoveryActivity.length, 1);
    assert.equal(recoveryActivity[0].correlationId, recovery.eventId);
    assert.deepEqual(recoveryActivity[0].target, {
      type: 'subscription',
      id: billing.subscriptionId,
    });
    assert.ok(localAudit.some(({ action }) => action === 'notification.inbox_delivery'));
    assert.ok(
      localAudit.some(
        ({ action, correlationId, outcome }) =>
          action === 'notification.email_delivery' &&
          correlationId === recovery.eventId &&
          outcome === 'succeeded',
      ),
    );
    assert.doesNotMatch(
      JSON.stringify(localAudit),
      /owner-only|example\.test|private reason|private work order|https:\/\//,
    );
    for (const accessToken of [ownerToken, adminToken]) {
      const { data, meta } = await inbox(accessToken);
      for (const event of billingEvents) assert.ok(data.some(({ type }) => type === event.type));
      assert.doesNotMatch(JSON.stringify(data), /owner-only|private reason|private work order/);
      const page = await inbox(accessToken, '?pageSize=1');
      assert.equal(page.data.length, 1);
      assert.equal(page.meta.total, meta.total);
    }
    assert.deepEqual(await (await request(ownerToken, '/read-all', 'PATCH')).json(), {
      unreadCount: 0,
    });
    const emails = (await messages()).map(({ recipient, mail }) => ({
      recipient,
      text: bodyFrom(mail),
    }));
    assert.equal(
      emails.filter(
        ({ recipient, text }) =>
          recipient === technician.email && text.includes('në dispozicion të ekipit'),
      ).length,
      1,
    );
    assert.ok(
      emails.some(
        ({ recipient, text }) =>
          recipient === dispatcher.email && text.includes('available for the team'),
      ),
    );
    assert.ok(
      emails.some(
        ({ recipient, text }) =>
          recipient === owner.email && text.includes('lidhjen e verifikimit'),
      ),
    );
    const recoveryEmails = emails.filter(({ text }) => text.includes('owner-only%2Bverification'));
    assert.deepEqual(
      recoveryEmails.map(({ recipient }) => recipient),
      [owner.email],
    );
    assert.ok(
      emails.every(
        ({ recipient }) => recipient !== foreignOwner.email && recipient !== offDuty.email,
      ),
    );
    assert.doesNotMatch(
      JSON.stringify(await database.collection('email_deliveries').find().toArray()),
      /owner-only/,
    );
    assert.equal((await inbox(foreignToken)).meta.total, 0);
    assert.equal((await inbox(offDutyToken)).meta.total, 0);
    assert.equal(foreignSocket.received.length, 1);

    const closures = [liveFirst, liveSecond].map(({ socket }) => once(socket, 'close'));
    await publish(emailEvent('UserDeactivated', { ...technician, active: false }));
    for (const [code] of await Promise.all(closures)) assert.equal(code, 1008);
    assert.equal((await request(techToken)).status, 403);

    const reporterLive = await openInbox(firstUrl, reporterToken);
    const expired = await openInbox(firstUrl, await token(foreignOwner, '3s'));
    const expiry = once(expired.socket, 'close');
    const stale = once(reporterLive.socket, 'close');
    const updated = [owner, { ...reporter, unitIds: [] }, technician, offDuty, lead];
    await publish(clientAccess(clientId, 2, updated));
    assert.equal((await stale)[0], 1008);
    assert.equal((await request(reporterToken)).status, 401);
    assert.equal((await request(await token({ ...reporter, unitIds: [] }))).status, 200);

    const ownerSockets = await Promise.all([
      openInbox(firstUrl, ownerToken),
      openInbox(secondUrl, ownerToken),
    ]);
    const suspended = ownerSockets.map(({ socket }) => once(socket, 'close'));
    await publish(clientAccess(clientId, 3, updated, false));
    for (const [code] of await Promise.all(suspended)) assert.equal(code, 1008);
    await publish(clientAccess(clientId, 2, updated));
    assert.equal((await request(ownerToken)).status, 403);
    assert.equal(
      (
        await fetch(secondUrl + '/api/v1/audit-logs', {
          headers: { Authorization: 'Bearer ' + ownerToken },
        })
      ).status,
      403,
    );
    assert.equal((await expiry)[0], 1008);
    assert.equal(foreignSocket.socket.readyState, WebSocket.OPEN);
    const termEnd = once(foreignSocket.socket, 'close');
    const ending = clientAccess(foreignClientId, 2, [foreignOwner]);
    await publish({
      ...ending,
      data: {
        ...ending.data,
        grantExpiresAt: new Date(Date.now() + 1_500).toISOString(),
      },
    });
    assert.equal((await termEnd)[0], 1008);
    assert.equal((await request(foreignToken)).status, 403);
  },
);

test(
  'records audit events once, paginates by tenant, and archives before expiry',
  { skip: process.env.E2E_USE_SERVICES !== 'true', timeout: 30_000 },
  async (context) => {
    const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const originalMongoUrl = process.env.MONGO_URL;
    const databaseUrl = new URL(originalMongoUrl ?? 'mongodb://127.0.0.1:27017');
    databaseUrl.pathname = '/notifications_audit_' + randomUUID();
    process.env.MONGO_URL = databaseUrl.href;
    process.env.JWT_PUBLIC_KEY = publicKey.export({ type: 'spki', format: 'pem' });
    process.env.CORS_ORIGIN = 'https://app.example.test';
    process.env.RABBITMQ_URL ??= 'amqp://guest:guest@127.0.0.1:5672';
    process.env.REDIS_URL ??= 'redis://127.0.0.1:6379';
    process.env.SMTP_HOST = '127.0.0.1';
    process.env.SMTP_PORT = '1025';
    process.env.SMTP_FROM = 'notifications@example.test';
    process.env.WEB_APP_URL = 'https://app.example.test';

    const app = await createApp({ logger: false });
    const database = await app.get(Database).connect();
    context.after(async () => {
      try {
        await database.dropDatabase();
      } finally {
        await app.close();
        if (originalMongoUrl) process.env.MONGO_URL = originalMongoUrl;
        else delete process.env.MONGO_URL;
      }
    });
    await app.listen(0, '127.0.0.1');
    const rabbit = app.get(RabbitMqClient);
    const channel = await rabbit.createConfirmChannel();
    context.after(() => channel.close().catch(() => undefined));
    await waitFor(async () => {
      const probe = await rabbit.createConfirmChannel();
      try {
        return (await probe.checkQueue('events.notification')).consumerCount === 1;
      } catch {
        return false;
      } finally {
        await probe.close().catch(() => undefined);
      }
    }, 'audit event consumer');

    const redis = app.get(RedisClient);
    const audit = app.get(AuditLog);
    const clientId = randomUUID();
    const otherClientId = randomUUID();
    const actor = randomUUID();
    const platformActor = randomUUID();
    const fields = {
      actor,
      clientId,
      action: 'work_order.updated',
      target: { type: 'work_order', id: randomUUID() },
      outcome: 'succeeded',
      correlationId: randomUUID(),
      changedFields: ['status', 'assigneeId'],
    };
    const newest = emailEvent('AuditRecorded', fields);
    const earlier = {
      ...emailEvent('AuditRecorded', fields),
      occurredAt: new Date(Date.parse(newest.occurredAt) - 60_000).toISOString(),
    };
    const outsider = emailEvent('AuditRecorded', {
      ...fields,
      clientId: otherClientId,
      actor: 'system',
    });

    async function publish(event: EventEnvelope) {
      const key = 'events:notification:' + event.eventId;
      await redis.del(key);
      channel.publish(eventExchange, event.type, Buffer.from(JSON.stringify(event)), {
        persistent: true,
      });
      await channel.waitForConfirms();
      await waitFor(async () => (await redis.get(key)) === 'processed', event.type);
    }

    for (const event of [earlier, newest, outsider]) await publish(event);
    await publish(clientAccess(clientId, 1, [{ userId: actor, role: 'client_admin' }]));
    await publish(platformAccess(platformActor, 'platform_admin'));
    await publish({ ...newest, data: { ...fields, outcome: 'failed' } });
    await assert.rejects(
      audit
        .subscription()
        .handle({ ...newest, data: { ...fields, values: { password: 'secret' } } }),
      /Invalid data for AuditRecorded v1/,
    );

    const url = (await app.getUrl()) + '/api/v1/audit-logs';
    async function read(role: UserRole, orgId: string | null, search = '') {
      const token = await new SignJWT({ roles: [role], orgId })
        .setProtectedHeader({ alg: 'RS256' })
        .setSubject(role === 'platform_admin' ? platformActor : actor)
        .setExpirationTime('5m')
        .sign(privateKey);
      return fetch(url + search, { headers: { authorization: 'Bearer ' + token } });
    }

    const firstPage = await read('client_admin', clientId, '?page=1&pageSize=1');
    assert.equal(firstPage.status, 200);
    assert.equal(firstPage.headers.get('cache-control'), 'no-store');
    assert.deepEqual(await firstPage.json(), {
      data: [{ ...fields, eventId: newest.eventId, occurredAt: newest.occurredAt }],
      meta: { page: 1, pageSize: 1, total: 2, totalPages: 2 },
    });
    const secondPage = await read('client_admin', clientId, '?page=2&pageSize=1');
    assert.equal(secondPage.status, 200);
    assert.deepEqual(await secondPage.json(), {
      data: [{ ...fields, eventId: earlier.eventId, occurredAt: earlier.occurredAt }],
      meta: { page: 2, pageSize: 1, total: 2, totalPages: 2 },
    });
    const denied = await read('client_admin', clientId, '?clientId=' + otherClientId);
    assert.equal(denied.status, 403);
    await denied.text();
    const resident = await read('client_user', clientId);
    assert.equal(resident.status, 403);
    await resident.text();
    const platform = await read('platform_admin', null, '?clientId=' + otherClientId);
    assert.equal(platform.status, 200);
    assert.deepEqual(await platform.json(), {
      data: [
        {
          ...fields,
          clientId: otherClientId,
          actor: 'system',
          eventId: outsider.eventId,
          occurredAt: outsider.occurredAt,
        },
      ],
      meta: { page: 1, pageSize: 20, total: 1, totalPages: 1 },
    });

    const live = database.collection<{
      _id: string;
      archiveAt: Date;
      retireAt: Date;
      expiresAt?: Date;
    }>('audit_logs');
    const archive = database.collection<{ _id: string; expiresAt: Date }>('audit_log_archive');
    const filter = { _id: newest.eventId };
    const now = new Date();
    await live.updateOne(filter, { $set: { archiveAt: now } });
    const retainUntil = (await live.findOne(filter))?.retireAt;
    assert.ok(retainUntil);
    const unavailable = context.mock.method(archive, 'bulkWrite', async () => {
      throw new Error('Archive unavailable');
    });
    await assert.rejects(audit.archiveDue(now), /Archive unavailable/);
    assert.equal((await live.findOne(filter))?.expiresAt, undefined);
    unavailable.mock.restore();
    await Promise.all([audit.archiveDue(now), audit.archiveDue(now)]);
    assert.equal(await archive.countDocuments(filter), 1);
    assert.deepEqual((await live.findOne(filter))?.expiresAt, retainUntil);
    assert.ok(((await archive.findOne(filter))?.expiresAt.getTime() ?? 0) > retainUntil.getTime());

    await live.deleteOne(filter);
    await publish(newest);
    assert.equal(await live.countDocuments(filter), 0);
    assert.equal(await archive.countDocuments(filter), 1);
  },
);

test(
  'retries only the Notifications dead letter and keeps completed deliveries and payloads private',
  { skip: process.env.E2E_USE_SERVICES !== 'true', timeout: 45_000 },
  async (context) => {
    const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const origin = 'https://app.example.test';
    const mongoUrl = new URL(process.env.MONGO_URL ?? 'mongodb://127.0.0.1:27017');
    mongoUrl.pathname = '/notifications_retry_' + randomUUID();
    const originalMongoUrl = process.env.MONGO_URL;
    Object.assign(process.env, {
      MONGO_URL: mongoUrl.href,
      JWT_PUBLIC_KEY: publicKey.export({ type: 'spki', format: 'pem' }),
      CORS_ORIGIN: origin,
      SMTP_HOST: '127.0.0.1',
      SMTP_FROM: 'notifications@example.test',
      WEB_APP_URL: origin,
    });
    context.after(() => {
      if (originalMongoUrl) process.env.MONGO_URL = originalMongoUrl;
      else delete process.env.MONGO_URL;
    });

    const deliveryAddress = 'retry-' + randomUUID() + '@example.test';
    const permanentAddress = 'permanent-' + randomUUID() + '@example.test';
    const recipients = [deliveryAddress, permanentAddress];
    let mails: () => Promise<{ recipient: string; mail: string }[]>;
    let failSmtp: (recipient: string, code?: number) => Promise<void>;
    if (mailpitApi && process.env.MAILPIT_TEST_CHAOS === 'true') {
      const chaos = new URL('/api/v1/chaos', mailpitApi);
      const original = await fetch(chaos);
      assert.equal(original.status, 200);
      const originalConfig = await original.text();
      const setChaos = async (body: string) => {
        const response = await fetch(chaos, {
          method: 'PUT',
          headers: { 'Content-Type': 'application/json' },
          body,
        });
        assert.equal(response.status, 200, await response.text());
      };
      context.after(() => setChaos(originalConfig));
      failSmtp = (_, code) =>
        setChaos(JSON.stringify(code ? { Recipient: { ErrorCode: code, Probability: 100 } } : {}));
      mails = await captureEmail(context, recipients);
    } else {
      const fixture = smtpInbox();
      fixture.server.listen(0, '127.0.0.1');
      await once(fixture.server, 'listening');
      context.after(() => new Promise<void>((resolve) => fixture.server.close(() => resolve())));
      const address = fixture.server.address();
      assert.ok(address && typeof address !== 'string');
      process.env.SMTP_PORT = String(address.port);
      failSmtp = async (recipient, code) => {
        fixture.responses.set(recipient, code ?? 451);
        fixture.failures.set(recipient, code ? Infinity : 0);
      };
      mails = async () =>
        fixture.attempts.filter(
          ({ accepted, recipient }) => accepted && recipients.includes(recipient),
        );
    }

    const app = await createApp({ logger: false });
    const database = await app.get(Database).connect();
    context.after(async () => {
      try {
        await database.dropDatabase();
      } finally {
        await app.close();
      }
    });
    await app.listen(0, '127.0.0.1');
    const broker = app.get(RabbitMqClient);
    const channel = await broker.createConfirmChannel();
    context.after(() => channel.close().catch(() => undefined));
    await waitFor(async () => {
      const probe = await broker.createConfirmChannel();
      try {
        const input = await probe.checkQueue('events.notification');
        const dead = await probe.checkQueue('events.notification.dead-letter');
        return input.consumerCount === 1 && dead.consumerCount === 1;
      } catch {
        return false;
      } finally {
        await probe.close().catch(() => undefined);
      }
    }, 'dead-letter and event consumers');
    const { queue: observer } = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(observer, eventExchange, 'PasswordResetRequested');
    const redis = app.get(RedisClient);
    const key = (event: EventEnvelope) => 'events:notification:' + event.eventId;
    const dispatch = async (event: EventEnvelope) => {
      const body = Buffer.from(JSON.stringify(event));
      channel.publish(eventExchange, event.type, body, {
        persistent: true,
        messageId: event.eventId,
      });
      await channel.waitForConfirms();
      return body;
    };
    const processed = (event: EventEnvelope) =>
      waitFor(async () => (await redis.get(key(event))) === 'processed', event.type);
    const staffId = randomUUID();
    const clientId = randomUUID();
    const ownerId = randomUUID();
    const staff = platformAccess(staffId, 'platform_admin');
    const client = clientAccess(clientId, 1, [{ userId: ownerId, role: 'client_admin' }]);
    for (const event of [staff, client]) {
      await dispatch(event);
      await processed(event);
    }
    const sign = (id: string, role: UserRole, orgId: string | null = null) =>
      new SignJWT({ orgId, roles: [role] })
        .setProtectedHeader({ alg: 'RS256' })
        .setSubject(id)
        .setExpirationTime('5m')
        .sign(privateKey);
    const bearer = await sign(staffId, 'platform_admin');
    const owner = await sign(ownerId, 'client_admin', clientId);
    const unknown = await sign(randomUUID(), 'platform_admin');
    const api = (await app.getUrl()) + '/api/v1';
    const path = '/notifications/dead-letters';
    const request = (accessToken: string, resource = path, method = 'GET') =>
      fetch(api + resource, {
        method,
        headers: { Authorization: 'Bearer ' + accessToken, 'X-Correlation-Id': 'dead-letter-test' },
      });
    assert.equal((await request(owner)).status, 403);
    assert.equal((await request(unknown)).status, 403);
    const readList = async (search = '') => {
      const response = await request(bearer, path + search);
      assert.equal(response.status, 200);
      assert.equal(response.headers.get('cache-control'), 'no-store');
      const result = await response.text();
      assert.doesNotMatch(
        result,
        /903127|retry-.*@example|permanent-.*@example|secret-activation|content|body|SMTP delivery failed/i,
      );
      return JSON.parse(result) as {
        data: {
          id: string;
          eventId: string | null;
          type: string | null;
          version: number | null;
          producer: string | null;
          reason: string;
          status: string;
          retryable: boolean;
          retryCount: number;
          failedAt: string;
        }[];
        meta: { total: number };
      };
    };
    const reset = (email: string) =>
      emailEvent('PasswordResetRequested', {
        email,
        language: 'en',
        userId: randomUUID(),
        code: '903127',
        expiresAt: new Date(Date.now() + 300_000).toISOString(),
      });
    const event = reset(deliveryAddress);
    await failSmtp(deliveryAddress, 451);
    const body = await dispatch(event);
    let letter = (await readList()).data.find(({ eventId }) => eventId === event.eventId);
    await waitFor(async () => {
      letter = (await readList()).data.find(({ eventId }) => eventId === event.eventId);
      return letter?.status === 'failed';
    }, 'failed SMTP event to appear in the redacted list');
    assert.ok(letter);
    assert.deepEqual(letter, {
      id: letter.id,
      eventId: event.eventId,
      type: event.type,
      version: 1,
      producer: 'identity',
      reason: 'delivery_limit',
      status: 'failed',
      retryable: true,
      retryCount: 0,
      failedAt: letter.failedAt,
    });
    const original = await channel.get(observer, { noAck: true });
    assert.ok(original);
    assert.deepEqual(original.content, body);
    const deliveries = database.collection<DeliveryRecord>('email_deliveries');
    const before = await deliveries.findOne({ _id: event.eventId });
    assert.equal(before?.attempts, 4);
    assert.equal(before.error, 'SMTP delivery failed 451');

    const retryPath = path + '/' + letter.id + '/retry';
    assert.equal((await request(owner, retryPath, 'POST')).status, 403);
    await failSmtp(deliveryAddress);
    const retries = await Promise.all([
      request(bearer, retryPath, 'POST'),
      request(bearer, retryPath, 'POST'),
    ]);
    assert.deepEqual(retries.map(({ status }) => status).sort(), [202, 409]);
    const accepted = (await retries.find(({ status }) => status === 202)?.json()) as typeof letter;
    assert.equal(accepted.eventId, event.eventId);
    await processed(event);
    await waitFor(
      async () =>
        (await readList()).data.some(
          ({ id, status }) => id === letter?.id && status === 'resolved',
        ),
      'retry to resolve',
    );
    assert.equal(await channel.get(observer, { noAck: true }), false);
    assert.equal((await request(bearer, retryPath, 'POST')).status, 409);
    const sent = await deliveries.findOne({ _id: event.eventId });
    assert.deepEqual([sent?.status, sent?.attempts], ['sent', 5]);
    const stored = await database
      .collection<{ _id: string; content?: string }>('notification_dead_letters')
      .findOne({ _id: letter.id });
    assert.ok(stored);
    assert.equal(stored.content, undefined);
    await redis.del(key(event));
    await dispatch(event);
    await processed(event);
    const acceptedMail = (await mails()).filter(({ recipient }) => recipient === deliveryAddress);
    assert.equal(acceptedMail.length, 1);
    assert.match(bodyFrom(acceptedMail[0].mail), /903127/);
    assert.equal((await deliveries.findOne({ _id: event.eventId }))?.attempts, 5);

    const permanent = reset(permanentAddress);
    await failSmtp(permanentAddress, 550);
    await dispatch(permanent);
    const malformed = emailEvent('PasswordResetRequested', { token: 'secret-activation' }, 99);
    await dispatch(malformed);
    await waitFor(
      async () => (await readList()).meta.total === 3,
      'permanent and unsupported failures',
    );
    const page = await readList('?pageSize=1');
    assert.equal(page.data.length, 1);
    assert.equal(page.meta.total, 3);
    const failures = (await readList()).data;
    const permanentLetter = failures.find(({ eventId }) => eventId === permanent.eventId);
    const unsupported = failures.find(({ eventId }) => eventId === null);
    assert.ok(permanentLetter);
    assert.ok(unsupported);
    assert.equal(unsupported.retryable, false);
    assert.equal(
      (await request(bearer, path + '/' + unsupported.id + '/retry', 'POST')).status,
      409,
    );
    assert.equal(
      (await request(bearer, path + '/' + permanentLetter.id + '/retry', 'POST')).status,
      202,
    );
    await waitFor(
      async () =>
        (await readList()).data.some(
          ({ id, status, retryCount }) =>
            id === permanentLetter.id && status === 'failed' && retryCount === 1,
        ),
      'permanent SMTP failure after a bounded retry',
    );
    const permanentRecord = await deliveries.findOne({ _id: permanent.eventId });
    assert.deepEqual(
      [permanentRecord?.status, permanentRecord?.attempts, permanentRecord?.error],
      ['failed', 8, 'SMTP delivery failed 550'],
    );
    assert.equal(
      (await mails()).filter(({ recipient }) => recipient === permanentAddress).length,
      0,
    );

    const activity = (await (await request(bearer, '/audit-logs?pageSize=100')).json()) as {
      data: {
        actor: string;
        correlationId: string;
        action: string;
        outcome: string;
        target: { id: string };
      }[];
    };
    const audits = activity.data.filter(
      ({ action }) => action === 'notification.dead_letter_retry',
    );
    assert.equal(audits.length, 4);
    assert.ok(
      audits.every(
        ({ actor, correlationId }) => actor === staffId && correlationId === 'dead-letter-test',
      ),
    );
    assert.deepEqual(
      audits
        .filter(({ target }) => target.id === letter?.id)
        .map(({ outcome }) => outcome)
        .sort(),
      ['requested', 'succeeded'],
    );
    assert.deepEqual(
      audits
        .filter(({ target }) => target.id === permanentLetter.id)
        .map(({ outcome }) => outcome)
        .sort(),
      ['failed', 'requested'],
    );
    assert.doesNotMatch(
      JSON.stringify(audits),
      /903127|example\.test|SMTP delivery failed|secret-activation/,
    );

    const revoked = platformAccess(staffId, 'platform_admin', 2, false);
    await dispatch(revoked);
    await processed(revoked);
    const oldStaff = platformAccess(staffId, 'platform_admin');
    await dispatch(oldStaff);
    await processed(oldStaff);
    assert.equal((await request(bearer)).status, 403);
    assert.equal((await request(bearer, retryPath, 'POST')).status, 403);
  },
);
