import 'reflect-metadata';
import { RequestMethod, type INestApplication, type NestApplicationOptions } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { existsSync } from 'node:fs';
import { loadEnvFile } from 'node:process';
import { AppModule } from './app-module';
import { apiPrefix, parsePort } from './environment';
import { NotificationSocket } from './notifications/notification-socket';
import { metricsPath } from './shared/metrics';
import { SharedConfig } from './shared/shared-config';
import { SharedModule } from './shared/shared-module';

export async function createApp(options: NestApplicationOptions = {}) {
  const app = await NestFactory.create(AppModule, {
    abortOnError: false,
    bufferLogs: options.logger === undefined,
    ...options,
  });
  SharedModule.configure(app, options);
  app.setGlobalPrefix(apiPrefix, {
    exclude: [
      { path: 'health', method: RequestMethod.GET },
      { path: metricsPath, method: RequestMethod.GET },
    ],
  });

  app.get(NotificationSocket).attach(app.getHttpServer());
  return app;
}

export const notificationsQueue = 'notifications';

export function configureNotificationsTransport(app: INestApplication) {
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.RMQ,
    options: {
      urls: [app.get(SharedConfig).rabbitMqUrl],
      queue: notificationsQueue,
      queueOptions: { durable: true },
      noAck: false,
    },
  });
}

async function bootstrap() {
  if (existsSync('.env')) loadEnvFile();

  const port = parsePort(process.env.PORT);
  const app = await createApp();
  configureNotificationsTransport(app);
  app.enableShutdownHooks();
  await app.listen(port);
  await app.startAllMicroservices();
}

if (require.main === module) void bootstrap();
