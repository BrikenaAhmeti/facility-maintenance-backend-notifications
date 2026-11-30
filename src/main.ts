import 'reflect-metadata';
import { RequestMethod, type NestApplicationOptions } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { existsSync } from 'node:fs';
import { loadEnvFile } from 'node:process';
import { AppModule } from './app-module';
import { parsePort } from './environment';

export async function createApp(options: NestApplicationOptions = {}) {
  const app = await NestFactory.create(AppModule, options);
  app.setGlobalPrefix('api/v1', {
    exclude: [{ path: 'health', method: RequestMethod.GET }],
  });

  return app;
}

async function bootstrap() {
  if (existsSync('.env')) loadEnvFile();

  const port = parsePort(process.env.PORT);
  const app = await createApp();
  await app.listen(port);
}

if (require.main === module) void bootstrap();
