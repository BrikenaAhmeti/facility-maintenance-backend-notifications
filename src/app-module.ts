import { Module } from '@nestjs/common';
import { HealthController } from './health/health-controller';
import { SharedModule } from './shared/shared-module';

@Module({ imports: [SharedModule], controllers: [HealthController] })
export class AppModule {}
