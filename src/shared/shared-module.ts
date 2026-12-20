import {
  Global,
  Module,
  ValidationPipe,
  type DynamicModule,
  type INestApplication,
  type NestApplicationOptions,
} from '@nestjs/common';
import { APP_FILTER, APP_GUARD, APP_PIPE } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import helmet from 'helmet';
import { JwtGuard, RolesGuard } from './auth-guards';
import { EventPublisher } from './event-publisher';
import { eventService } from './event';
import { HttpExceptionFilter } from './http-exception-filter';
import { Metrics, MetricsController } from './metrics';
import { RabbitMqClient } from './rabbitmq-client';
import { RedisClient } from './redis-client';
import { correlationIdHeader } from './request-context';
import { RequestMiddleware } from './request-middleware';
import { SharedConfig } from './shared-config';
import { SharedLogger } from './shared-logger';

@Global()
@Module({
  imports: [CqrsModule.forRoot()],
  controllers: [MetricsController],
  providers: [
    SharedConfig,
    SharedLogger,
    Metrics,
    RequestMiddleware,
    RedisClient,
    RabbitMqClient,
    EventPublisher,
    { provide: APP_FILTER, useClass: HttpExceptionFilter },
    { provide: APP_GUARD, useClass: JwtGuard },
    { provide: APP_GUARD, useClass: RolesGuard },
    {
      provide: APP_PIPE,
      useFactory: () =>
        new ValidationPipe({
          transform: true,
          whitelist: true,
          forbidNonWhitelisted: true,
          forbidUnknownValues: true,
        }),
    },
  ],
  exports: [CqrsModule, SharedConfig, RedisClient, RabbitMqClient, EventPublisher],
})
export class SharedModule {
  static forService(name: string): DynamicModule {
    return {
      module: SharedModule,
      providers: [{ provide: eventService, useValue: name }],
      exports: [eventService],
    };
  }

  static configure(app: INestApplication, options: NestApplicationOptions) {
    if (options.logger === undefined) app.useLogger(app.get(SharedLogger));

    const requests = app.get(RequestMiddleware);
    app.use(requests.use.bind(requests));
    app.use(helmet());
    app.enableCors({
      origin: [app.get(SharedConfig).corsOrigin],
      credentials: true,
      exposedHeaders: [correlationIdHeader],
    });
  }
}
