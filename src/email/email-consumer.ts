import { Inject, Injectable } from '@nestjs/common';
import type { ClassConstructor } from 'class-transformer';
import { EventConsumer } from '../shared/event-consumer';
import { eventSubscription, type EventSubscription } from '../shared/event-subscription';
import { eventService, InvalidEventError } from '../shared/event';
import { RabbitMqClient } from '../shared/rabbitmq-client';
import { RedisClient } from '../shared/redis-client';
import { EmailConfig } from './email-config';
import { EmailDelivery } from './email-delivery';
import {
  EmailRecipient,
  PasswordResetEvent,
  RegistrationApprovedEvent,
  RegistrationRejectedEvent,
  RegistrationVerificationEvent,
  TokenEmailEvent,
} from './email-events';
import { templates, type EmailContent } from './email-templates';

@Injectable()
export class EmailConsumer extends EventConsumer {
  protected readonly subscriptions: readonly EventSubscription[];

  constructor(
    rabbitMq: RabbitMqClient,
    redis: RedisClient,
    @Inject(eventService) service: string,
    private readonly config: EmailConfig,
    private readonly delivery: EmailDelivery,
  ) {
    super(rabbitMq, redis, service);
    this.subscriptions = [
      this.subscribe('EmailVerificationRequested', TokenEmailEvent, ({ language, token }) =>
        templates[language].verification(this.link('verify-email', { token })),
      ),
      this.subscribe(
        'EmailVerificationRequested',
        RegistrationVerificationEvent,
        ({ language, code, registrationRequestId, expiresAt }) => ({
          ...templates[language].verification(
            this.link('verify-email', { requestId: registrationRequestId }),
            code,
          ),
          expiresAt,
        }),
        2,
      ),
      this.subscribe('RegistrationApproved', EmailRecipient, ({ language }) =>
        templates[language].approval(this.link('login')),
      ),
      this.subscribe(
        'RegistrationApproved',
        RegistrationApprovedEvent,
        ({ language, token, expiresAt }) => ({
          ...templates[language].approval(this.link('activate', { token }), true),
          expiresAt,
        }),
        2,
      ),
      this.subscribe('RegistrationRejected', RegistrationRejectedEvent, ({ language, reason }) =>
        templates[language].rejection(reason),
      ),
      this.subscribe('UserInvited', TokenEmailEvent, ({ language, token }) =>
        templates[language].invitation(this.link('activate', { token })),
      ),
      this.subscribe(
        'PasswordResetRequested',
        PasswordResetEvent,
        ({ language, code, expiresAt }) => ({
          ...templates[language].passwordReset(code, this.link('reset-password')),
          expiresAt,
        }),
      ),
    ];
  }

  private subscribe<T extends EmailRecipient>(
    type: string,
    schema: ClassConstructor<T>,
    render: (data: T) => EmailContent,
    version = 1,
  ) {
    return eventSubscription(type, version, schema, ({ eventId, producer, data }) => {
      if (producer !== 'identity') throw new InvalidEventError('Unexpected email event producer');
      return this.delivery.send(eventId, type, data.email, render(data));
    });
  }

  private link(path: string, query: Record<string, string> = {}) {
    const url = new URL(path, this.config.webAppUrl);
    for (const [name, value] of Object.entries(query)) url.searchParams.set(name, value);
    return url.href;
  }
}
