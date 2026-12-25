import 'reflect-metadata';
import { MetadataScanner, ModulesContainer } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { before } from '@nestjs/swagger/plugin';
import { generateKeyPairSync } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import process from 'node:process';
import { format, resolveConfig } from 'prettier';
import ts from 'typescript';

const output = resolve('dist/openapi');
const require = createRequire(import.meta.url);
const string = { type: 'string' };
const integer = { type: 'integer' };
const uuid = { ...string, format: 'uuid' };
const dateTime = { ...string, format: 'date-time' };
const errorSchema = { $ref: '#/components/schemas/HttpError' };

function compileControllers() {
  const report = (diagnostic) => {
    throw new Error(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n'));
  };
  const config = ts.getParsedCommandLineOfConfigFile(
    'tsconfig.build.json',
    { outDir: output },
    { ...ts.sys, onUnRecoverableConfigFileDiagnostic: report },
  );
  if (!config) throw new Error('Could not read the build configuration');
  if (config.errors.length) report(config.errors[0]);
  const program = ts.createProgram(config.fileNames, config.options);
  const emit = program.emit(undefined, undefined, undefined, false, {
    before: [
      before(
        {
          dtoFileNameSuffix: ['-dto.ts', '-controller.ts'],
          controllerFileNameSuffix: [],
          classValidatorShim: true,
        },
        program,
      ),
    ],
  });
  const errors = [...ts.getPreEmitDiagnostics(program), ...emit.diagnostics];
  if (errors.length) report(errors[0]);
}

function controllerAccess(app, publicRouteKey, rolesKey) {
  const scanner = new MetadataScanner();
  const access = new Map();
  for (const module of app.get(ModulesContainer).values()) {
    for (const { metatype } of module.controllers.values()) {
      for (const method of scanner.getAllMethodNames(metatype.prototype)) {
        const handler = metatype.prototype[method];
        const read = (key) =>
          Reflect.getMetadata(key, handler) ?? Reflect.getMetadata(key, metatype);
        access.set(metatype.name + '.' + method, {
          public: read(publicRouteKey),
          roles: read(rolesKey),
        });
      }
    }
  }
  return access;
}

function jsonResponse(description, schema) {
  return { description, content: { 'application/json': { schema } } };
}

function pageSchema(item) {
  return {
    type: 'object',
    required: ['data', 'meta'],
    properties: {
      data: { type: 'array', items: item },
      meta: {
        type: 'object',
        required: ['page', 'pageSize', 'total', 'totalPages'],
        properties: { page: integer, pageSize: integer, total: integer, totalPages: integer },
      },
    },
  };
}

function documentAccess(document, access) {
  Object.assign(document.components.schemas, {
    HttpError: {
      type: 'object',
      required: ['statusCode', 'error', 'message', 'details', 'path', 'timestamp', 'correlationId'],
      properties: {
        statusCode: integer,
        error: string,
        message: string,
        details: { nullable: true },
        path: string,
        timestamp: dateTime,
        correlationId: string,
      },
    },
  });
  document.components.responses = {
    BadRequest: jsonResponse('Invalid input or an unknown field.', errorSchema),
    Unauthorized: jsonResponse('Missing, invalid, expired or stale access token.', errorSchema),
    Forbidden: jsonResponse(
      'Current membership or required permission is unavailable.',
      errorSchema,
    ),
    NotFound: jsonResponse('The resource is unavailable in the current scope.', errorSchema),
  };
  for (const [path, item] of Object.entries(document.paths)) {
    for (const operation of Object.values(item)) {
      const route = access.get(operation.operationId);
      if (!route) throw new Error('Could not resolve ' + operation.operationId);
      if (route.public) continue;
      operation.security = [{ accessToken: [] }];
      if (route.roles?.length) operation['x-roles'] = route.roles;
      operation.responses['400'] = { $ref: '#/components/responses/BadRequest' };
      operation.responses['401'] = { $ref: '#/components/responses/Unauthorized' };
      operation.responses['403'] = { $ref: '#/components/responses/Forbidden' };
      if (path.includes('{'))
        operation.responses['404'] = { $ref: '#/components/responses/NotFound' };
    }
  }
}

function documentNotifications(document, prefix) {
  const inboxPath = '/' + prefix + '/notifications';
  const auditPath = '/' + prefix + '/audit-logs';
  const deadLetters = inboxPath + '/dead-letters';
  const deadLetter = { $ref: '#/components/schemas/DeadLetter' };
  const unread = {
    type: 'object',
    required: ['unreadCount'],
    properties: { unreadCount: integer },
  };
  document.components.schemas.DeadLetter = {
    type: 'object',
    additionalProperties: false,
    required: [
      'id',
      'eventId',
      'type',
      'version',
      'producer',
      'reason',
      'status',
      'retryable',
      'retryCount',
      'failedAt',
    ],
    properties: {
      id: uuid,
      eventId: { ...string, nullable: true },
      type: { ...string, nullable: true },
      version: { ...integer, nullable: true },
      producer: { ...string, nullable: true },
      reason: { ...string, enum: ['rejected', 'delivery_limit', 'other'] },
      status: { ...string, enum: ['failed', 'retrying', 'resolved'] },
      retryable: { type: 'boolean' },
      retryCount: integer,
      failedAt: dateTime,
    },
  };
  document.paths[inboxPath].get.responses['200'] = jsonResponse(
    'The current member’s inbox.',
    pageSchema({
      type: 'object',
      properties: {
        id: string,
        type: string,
        title: string,
        message: string,
        href: string,
        createdAt: dateTime,
        readAt: { ...dateTime, nullable: true },
      },
      required: ['id', 'type', 'title', 'message', 'createdAt', 'readAt'],
    }),
  );
  document.paths[inboxPath + '/unread-count'].get.responses['200'] = jsonResponse(
    'Unread count.',
    unread,
  );
  for (const action of ['/read-all', '/{id}/read']) {
    document.paths[inboxPath + action].patch.responses['200'] = jsonResponse(
      'Unread count after marking read.',
      unread,
    );
  }
  document.paths[auditPath].get.responses['200'] = jsonResponse(
    'Audit activity in the current tenant scope, or across tenants for platform admins.',
    pageSchema({
      type: 'object',
      properties: {
        eventId: string,
        actor: string,
        clientId: { ...uuid, nullable: true },
        action: string,
        target: { type: 'object', properties: { type: string, id: string } },
        outcome: { ...string, enum: ['requested', 'succeeded', 'failed', 'denied'] },
        occurredAt: dateTime,
        correlationId: string,
        changedFields: { type: 'array', items: string },
      },
    }),
  );
  document.paths[deadLetters].get.responses['200'] = jsonResponse(
    'Redacted dead-letter metadata from the Notifications event queue.',
    pageSchema(deadLetter),
  );
  const retry = document.paths[deadLetters + '/{id}/retry'].post;
  retry.responses['202'] = jsonResponse(
    'Retry accepted for the Notifications event queue.',
    deadLetter,
  );
  retry.responses['409'] = jsonResponse(
    'The entry is already retrying, resolved, or has no retryable event.',
    errorSchema,
  );
  document.paths['/health'].get.responses['503'] = jsonResponse(
    'MongoDB or Redis is unavailable.',
    errorSchema,
  );
  document.paths['/metrics'].get.responses['200'] = {
    description: 'Prometheus metrics.',
    content: { 'text/plain': { schema: string } },
  };
}

async function generate() {
  compileControllers();
  const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  Object.assign(process.env, {
    JWT_PUBLIC_KEY: publicKey.export({ type: 'spki', format: 'pem' }),
    CORS_ORIGIN: 'http://localhost:5173',
    MONGO_URL: 'mongodb://127.0.0.1:1/notifications',
    REDIS_URL: 'redis://127.0.0.1:1',
    RABBITMQ_URL: 'amqp://127.0.0.1:1',
    RABBITMQ_TLS: 'false',
    SMTP_HOST: '127.0.0.1',
    SMTP_PORT: '1025',
    SMTP_FROM: 'notifications@example.test',
    PLATFORM_INTAKE_EMAIL: '',
    WEB_APP_URL: 'http://localhost:5173',
    AUDIT_ARCHIVE_AFTER_DAYS: '60',
    AUDIT_RETENTION_DAYS: '90',
    AUDIT_ARCHIVE_RETENTION_DAYS: '365',
  });
  const { createApp } = require(resolve(output, 'main.js'));
  const { apiPrefix } = require(resolve(output, 'environment.js'));
  const { publicRouteKey, rolesKey } = require(resolve(output, 'shared/auth-decorators.js'));
  const app = await createApp({ logger: false });
  try {
    const config = new DocumentBuilder()
      .setTitle('Facility Maintenance Notifications API')
      .setDescription(
        'Protected routes require an Identity access token and a current local membership snapshot.',
      )
      .setVersion('1.0.0')
      .addBearerAuth({ type: 'http', scheme: 'bearer', bearerFormat: 'JWT' }, 'accessToken')
      .build();
    const document = SwaggerModule.createDocument(app, config, {
      operationIdFactory: (controller, method) => controller + '.' + method,
    });
    documentAccess(document, controllerAccess(app, publicRouteKey, rolesKey));
    documentNotifications(document, apiPrefix);
    const file = 'docs/openapi.json';
    await mkdir('docs', { recursive: true });
    await writeFile(
      file,
      await format(JSON.stringify(document), { ...(await resolveConfig(file)), filepath: file }),
    );
    process.stdout.write(
      'Wrote ' + file + ' with ' + Object.keys(document.paths).length + ' paths\n',
    );
  } finally {
    await app.close();
  }
}

await generate();
