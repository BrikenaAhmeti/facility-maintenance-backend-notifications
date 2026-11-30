import 'reflect-metadata';
import { RequestMethod, type NestApplicationOptions } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { existsSync } from 'node:fs';
import { loadEnvFile } from 'node:process';
import { AppModule } from './app-module';
import { parsePort } from './environment';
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
  app.setGlobalPrefix('api/v1', {
    exclude: [
      { path: 'health', method: RequestMethod.GET },
      { path: metricsPath, method: RequestMethod.GET },
    ],
  });

  return app;
}

async function bootstrap() {
  if (existsSync('.env')) loadEnvFile();

  const port = parsePort(process.env.PORT);
  const app = await createApp();
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.RMQ,
    options: {
      urls: [app.get(SharedConfig).rabbitMqUrl],
      queue: 'notifications',
      queueOptions: { durable: true },
      noAck: false,
    },
  });
  app.enableShutdownHooks();
  await app.listen(port);
  await app.startAllMicroservices();
}

if (require.main === module) void bootstrap();
