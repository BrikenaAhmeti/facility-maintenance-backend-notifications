import { Controller, ForbiddenException, Get, Header, Query } from '@nestjs/common';
import { Query as CqrsQuery, QueryBus, QueryHandler, type IQueryHandler } from '@nestjs/cqrs';
import { IsOptional, IsUUID } from 'class-validator';
import { NotificationDirectory } from '../notifications/notification-directory';
import { PageDto } from '../notifications/page-dto';
import { CurrentUser, Roles, type AuthenticatedUser } from '../shared/auth-decorators';
import { AuditLog } from './audit-log';

class AuditPage extends PageDto {
  @IsOptional()
  @IsUUID()
  clientId?: string;
}

class ReadAuditQuery extends CqrsQuery<Awaited<ReturnType<AuditLog['list']>>> {
  constructor(
    readonly user: AuthenticatedUser,
    readonly filters: AuditPage,
  ) {
    super();
  }
}

@QueryHandler(ReadAuditQuery)
export class ReadAuditHandler implements IQueryHandler<ReadAuditQuery> {
  constructor(
    private readonly audit: AuditLog,
    private readonly directory: NotificationDirectory,
  ) {}

  async execute({ user, filters }: ReadAuditQuery) {
    const role = user.orgId ? 'client_admin' : 'platform_admin';
    const {
      owner: { orgId },
    } = await this.directory.checkSession(user, role);
    const clientId = filters.clientId?.toLowerCase();
    if (orgId && clientId && orgId !== clientId) {
      throw new ForbiddenException('Audit log access is unavailable');
    }
    return this.audit.list(orgId ?? clientId, filters.page, filters.pageSize);
  }
}

@Roles('client_admin', 'platform_admin')
@Controller('audit-logs')
export class AuditController {
  constructor(private readonly queries: QueryBus) {}

  @Get()
  @Header('Cache-Control', 'no-store')
  list(@CurrentUser() user: AuthenticatedUser, @Query() filters: AuditPage) {
    return this.queries.execute(new ReadAuditQuery(user, filters));
  }
}
