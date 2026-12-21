import { Controller, ForbiddenException, Get, Header, Query } from '@nestjs/common';
import { Query as CqrsQuery, QueryBus, QueryHandler, type IQueryHandler } from '@nestjs/cqrs';
import { Transform } from 'class-transformer';
import { IsInt, IsOptional, IsUUID, Max, Min } from 'class-validator';
import { inboxOwner, NotificationDirectory } from '../notifications/notification-directory';
import { CurrentUser, Roles, type AuthenticatedUser } from '../shared/auth-decorators';
import { AuditLog } from './audit-log';

const toInteger = ({ value }: { value: unknown }) =>
  typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value;

class AuditPage {
  @IsOptional()
  @IsUUID()
  clientId?: string;

  @Transform(toInteger)
  @IsInt()
  @Min(1)
  @Max(2_147_483_647)
  page = 1;

  @Transform(toInteger)
  @IsInt()
  @Min(1)
  @Max(100)
  pageSize = 20;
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
    const orgId = inboxOwner(user).orgId?.toLowerCase();
    const clientId = filters.clientId?.toLowerCase();
    const role = orgId ? 'client_admin' : 'platform_admin';
    if (!user.roles.includes(role) || (orgId && clientId && orgId !== clientId)) {
      throw new ForbiddenException('Audit log access is unavailable');
    }
    await this.directory.checkSession(user, role);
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
