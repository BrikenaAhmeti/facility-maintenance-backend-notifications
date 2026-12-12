import { Module } from '@nestjs/common';
import { Database } from './database/database';
import { HealthController } from './health/health-controller';
import { SharedModule } from './shared/shared-module';

@Module({
  imports: [SharedModule.forService('notification')],
  controllers: [HealthController],
  providers: [Database],
})
export class AppModule {}
