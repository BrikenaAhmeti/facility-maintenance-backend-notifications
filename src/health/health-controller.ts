import { Controller, Get } from '@nestjs/common';
import { Public } from '../shared/auth-decorators';

@Public()
@Controller('health')
export class HealthController {
  @Get()
  getHealth() {
    return { status: 'ok' };
  }
}
