import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { Database } from '../database/database';
import { Public } from '../shared/auth-decorators';
import { RedisClient } from '../shared/redis-client';

@Public()
@Controller('health')
export class HealthController {
  constructor(
    private readonly database: Database,
    private readonly redis: RedisClient,
  ) {}

  @Get()
  async getHealth() {
    const [database, redis] = await Promise.allSettled([this.database.ping(), this.pingRedis()]);
    const checks = {
      database: database.status === 'fulfilled' ? 'up' : 'down',
      redis: redis.status === 'fulfilled' ? 'up' : 'down',
    };

    if (checks.database === 'down' || checks.redis === 'down') {
      throw new ServiceUnavailableException({
        message: 'Dependency health check failed',
        details: checks,
      });
    }

    return { status: 'ok', checks };
  }

  private async pingRedis() {
    const probe = this.redis.duplicate({
      lazyConnect: true,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      retryStrategy: () => null,
    });

    try {
      await probe.ping();
    } finally {
      probe.disconnect();
    }
  }
}
