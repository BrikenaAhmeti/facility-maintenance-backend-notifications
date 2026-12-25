import { Inject, Injectable } from '@nestjs/common';
import type { ConsumeMessage } from 'amqplib';
import type { ClassConstructor } from 'class-transformer';
import { AuditLog } from '../audit/audit-log';
import { DeadLetters } from '../dead-letters/dead-letters';
import { finishDeliveries } from '../notifications/notification-delivery';
import { NotificationEvents, serviceSubscription } from '../notifications/notification-events';
import { EventConsumer } from '../shared/event-consumer';
import type { EventSubscription } from '../shared/event-subscription';
import { eventService, InvalidEventError, type EventEnvelope } from '../shared/event';
import { RabbitMqClient } from '../shared/rabbitmq-client';
import { RedisClient } from '../shared/redis-client';
import { EmailConfig } from './email-config';
import { EmailDelivery } from './email-delivery';
import {
  EmailRecipient,
  PasswordResetEvent,
  PaymentFailedEvent,
  PaymentSucceededEvent,
  RegistrationApprovedEvent,
  RegistrationRejectedEvent,
  RegistrationSubmittedEvent,
  RegistrationVerificationEvent,
  TokenEmailEvent,
  UserStateEvent,
  UserInvitationEvent,
} from './email-events';
import { templates, type EmailContent } from './email-templates';
import {
  RegistrationEmailStore,
  type PaymentMail,
  type PendingPayment,
} from './registration-email-store';

@Injectable()
export class EmailConsumer extends EventConsumer {
  protected readonly subscriptions: readonly EventSubscription[];

  constructor(
    rabbitMq: RabbitMqClient,
    redis: RedisClient,
    @Inject(eventService) service: string,
    private readonly config: EmailConfig,
    private readonly delivery: EmailDelivery,
    private readonly registrations: RegistrationEmailStore,
    private readonly notifications: NotificationEvents,
    audit: AuditLog,
    private readonly deadLetters: DeadLetters,
  ) {
    super(rabbitMq, redis, service);
    this.subscriptions = [
      this.email('EmailVerificationRequested', TokenEmailEvent, ({ language, token }) =>
        templates[language].verification(this.link('verify-email', { token })),
      ),
      this.subscribe(
        'EmailVerificationRequested',
        RegistrationVerificationEvent,
        (event) =>
          this.withBuyer(event.data, () => {
            const { language, code, registrationRequestId, expiresAt } = event.data;
            return this.send(event, {
              ...templates[language].verification(
                this.link('verify-email', { requestId: registrationRequestId }),
                code,
              ),
              expiresAt,
            });
          }),
        2,
      ),
      this.subscribe('RegistrationSubmitted', RegistrationSubmittedEvent, (event) =>
        this.withBuyer(event.data, () => {
          const { email, organizationType, language, registrationRequestId } = event.data;
          const intake = this.config.intakeAddress;
          return finishDeliveries([
            this.notifications.application(event),
            ...(intake
              ? [
                  this.delivery.send(
                    event,
                    intake,
                    language,
                    templates[language].registrationSubmitted(
                      email,
                      organizationType,
                      registrationRequestId,
                      this.link('admin/registrations'),
                    ),
                    event.type + ':' + registrationRequestId,
                  ),
                ]
              : []),
          ]);
        }),
      ),
      this.email('RegistrationApproved', EmailRecipient, ({ language }) =>
        templates[language].approval({ web: this.link('login') }),
      ),
      this.subscribe(
        'RegistrationApproved',
        RegistrationApprovedEvent,
        (event) =>
          this.withBuyer(event.data, () => {
            const { language, token, expiresAt, registrationRequestId } = event.data;
            return this.send(
              event,
              {
                ...templates[language].approval(this.activationLinks(token), true),
                expiresAt,
              },
              event.type + ':' + registrationRequestId,
            );
          }),
        2,
      ),
      this.email('RegistrationRejected', RegistrationRejectedEvent, ({ language, reason }) =>
        templates[language].rejection(reason),
      ),
      this.subscribe('UserInvited', UserInvitationEvent, (event) => {
        const { language, token, invitationId } = event.data;
        return this.send(
          event,
          templates[language].invitation(this.activationLinks(token)),
          invitationId ? event.type + ':' + invitationId : undefined,
        );
      }),
      this.subscribe('UserActivated', UserStateEvent, async (event) => {
        await this.notifications.projectUser(event);
        const { active, orgId, role, fullName, email, language } = event.data;
        const intake = this.config.intakeAddress;
        if (!intake || !active || !orgId || role !== 'client_admin') return;
        await this.delivery.send(
          event,
          intake,
          language,
          templates[language].clientActivated(
            fullName,
            email,
            orgId,
            this.link('admin/clients/' + orgId),
          ),
          event.type + ':' + orgId,
        );
      }),
      this.email('PasswordResetRequested', PasswordResetEvent, ({ language, code, expiresAt }) => ({
        ...templates[language].passwordReset(code, this.link('reset-password')),
        expiresAt,
      })),
      this.subscribe('PaymentSucceeded', PaymentSucceededEvent, ({ eventId, data }) =>
        this.queuePayment(eventId, { type: 'PaymentSucceeded', data }),
      ),
      this.subscribe('PaymentFailed', PaymentFailedEvent, (event) =>
        finishDeliveries([
          this.queuePayment(event.eventId, { type: 'PaymentFailed', data: event.data }),
          this.notifications.paymentFailure(event),
        ]),
      ),
      ...this.notifications.subscriptions(),
      audit.subscription(),
    ];
    this.deadLetters.register(this.subscriptions);
  }

  protected retryDelivery(message: ConsumeMessage, process: () => Promise<boolean>) {
    return this.deadLetters.processRetry(message, process);
  }

  private subscribe<T extends object>(
    type: string,
    schema: ClassConstructor<T>,
    handle: (event: EventEnvelope<T>) => Promise<unknown> | void,
    version = 1,
  ) {
    return serviceSubscription('identity', type, schema, handle, version);
  }

  private email<T extends EmailRecipient>(
    type: string,
    schema: ClassConstructor<T>,
    render: (data: T) => EmailContent,
  ) {
    return this.subscribe(type, schema, (event) => this.send(event, render(event.data)));
  }

  private send(event: EventEnvelope<EmailRecipient>, email: EmailContent, deliveryKey?: string) {
    return this.delivery.send(event, event.data.email, event.data.language, email, deliveryKey);
  }

  private async withBuyer(
    buyer: EmailRecipient & { registrationRequestId: string },
    notify: () => Promise<unknown> | void,
  ) {
    await this.registrations.rememberBuyer(buyer);
    try {
      await notify();
    } finally {
      for (const payment of await this.registrations.pendingFor(buyer.registrationRequestId)) {
        await this.sendPayment(payment, buyer);
      }
    }
  }

  private async queuePayment(eventId: string, payment: PaymentMail) {
    const pending = await this.registrations.queuePayment(eventId, payment);
    const buyer = await this.registrations.buyer(pending.registrationRequestId);
    if (buyer) await this.sendPayment(pending, buyer);
  }

  private async sendPayment(pending: PendingPayment, { email, language }: EmailRecipient) {
    const { payment } = pending;
    const { invoiceId, registrationRequestId } = payment.data;
    const template = templates[language];
    const content =
      payment.type === 'PaymentSucceeded'
        ? template.paymentReceipt(payment.data.amountCents, invoiceId, payment.data.receiptId)
        : template.paymentFailed(
            payment.data.reason,
            invoiceId,
            this.link('verify-email', { requestId: registrationRequestId }),
          );
    try {
      const sent = await this.delivery.send(
        { eventId: pending.eventId, type: payment.type, data: payment.data },
        email,
        language,
        content,
        pending._id,
      );
      if (sent) await this.registrations.removePayment(pending._id);
    } catch (error) {
      if (error instanceof InvalidEventError) await this.registrations.removePayment(pending._id);
      throw error;
    }
  }

  private activationLinks(token: string) {
    const web = this.link('activate', { token });
    if (!this.config.testInvitations) return { web };
    const app = new URL('domuscare://activate');
    app.searchParams.set('token', token);
    return { web, app: app.href };
  }

  private link(path: string, query: Record<string, string> = {}) {
    const url = new URL(path, this.config.webAppUrl);
    for (const [name, value] of Object.entries(query)) url.searchParams.set(name, value);
    return url.href;
  }
}
