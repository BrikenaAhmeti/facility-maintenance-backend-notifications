import { Module } from '@nestjs/common';
import { Database } from './database/database';
import { EmailConfig } from './email/email-config';
import { EmailConsumer } from './email/email-consumer';
import { EmailDelivery } from './email/email-delivery';
import { RegistrationEmailStore } from './email/registration-email-store';
import { HealthController } from './health/health-controller';
import { SharedModule } from './shared/shared-module';

@Module({
  imports: [SharedModule.forService('notification')],
  controllers: [HealthController],
  providers: [Database, EmailConfig, EmailConsumer, EmailDelivery, RegistrationEmailStore],
})
export class AppModule {}
