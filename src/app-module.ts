import { Module } from '@nestjs/common';
import { AuditConfig } from './audit/audit-config';
import { AuditController, ReadAuditHandler } from './audit/audit-controller';
import { AuditLog } from './audit/audit-log';
import { Database } from './database/database';
import {
  DeadLetterController,
  ListDeadLettersHandler,
  RetryDeadLetterHandler,
} from './dead-letters/dead-letter-controller';
import { DeadLetters } from './dead-letters/dead-letters';
import { EmailConfig } from './email/email-config';
import { EmailConsumer } from './email/email-consumer';
import { EmailDelivery } from './email/email-delivery';
import { RegistrationEmailStore } from './email/registration-email-store';
import { HealthController } from './health/health-controller';
import {
  MarkInboxReadHandler,
  NotificationController,
  ReadInboxHandler,
} from './notifications/notification-controller';
import { NotificationDelivery } from './notifications/notification-delivery';
import { NotificationDirectory } from './notifications/notification-directory';
import { NotificationEvents } from './notifications/notification-events';
import { NotificationInbox } from './notifications/notification-inbox';
import { NotificationSocket } from './notifications/notification-socket';
import { SharedModule } from './shared/shared-module';

@Module({
  imports: [SharedModule.forService('notification')],
  controllers: [HealthController, NotificationController, AuditController, DeadLetterController],
  providers: [
    Database,
    DeadLetters,
    ListDeadLettersHandler,
    RetryDeadLetterHandler,
    AuditConfig,
    AuditLog,
    ReadAuditHandler,
    EmailConfig,
    EmailConsumer,
    EmailDelivery,
    RegistrationEmailStore,
    NotificationDirectory,
    NotificationEvents,
    NotificationDelivery,
    NotificationInbox,
    NotificationSocket,
    ReadInboxHandler,
    MarkInboxReadHandler,
  ],
})
export class AppModule {}
