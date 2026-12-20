import { Controller, Get, Header, Param, Patch, Query } from '@nestjs/common';
import {
  Command,
  CommandBus,
  CommandHandler,
  Query as CqrsQuery,
  QueryBus,
  QueryHandler,
  type ICommandHandler,
  type IQueryHandler,
} from '@nestjs/cqrs';
import { Transform } from 'class-transformer';
import { IsInt, Matches, Max, Min } from 'class-validator';
import { CurrentUser, type AuthenticatedUser } from '../shared/auth-decorators';
import { NotificationDirectory } from './notification-directory';
import { NotificationInbox } from './notification-inbox';

const toInteger = ({ value }: { value: unknown }) =>
  typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value;

class InboxPage {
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

class InboxId {
  @Matches(/^[a-f0-9]{64}$/)
  id!: string;
}

type UnreadCount = Awaited<ReturnType<NotificationInbox['unread']>>;
type Page = Awaited<ReturnType<NotificationInbox['list']>>;

class ReadInboxQuery extends CqrsQuery<UnreadCount | Page> {
  constructor(
    readonly user: AuthenticatedUser,
    readonly page?: InboxPage,
  ) {
    super();
  }
}

@QueryHandler(ReadInboxQuery)
export class ReadInboxHandler implements IQueryHandler<ReadInboxQuery> {
  constructor(
    private readonly directory: NotificationDirectory,
    private readonly inbox: NotificationInbox,
  ) {}

  async execute({ user, page }: ReadInboxQuery) {
    const owner = await this.directory.checkSession(user);
    return page ? this.inbox.list(owner, page.page, page.pageSize) : this.inbox.unread(owner);
  }
}

class MarkInboxReadCommand extends Command<UnreadCount> {
  constructor(
    readonly user: AuthenticatedUser,
    readonly id?: string,
  ) {
    super();
  }
}

@CommandHandler(MarkInboxReadCommand)
export class MarkInboxReadHandler implements ICommandHandler<MarkInboxReadCommand> {
  constructor(
    private readonly directory: NotificationDirectory,
    private readonly inbox: NotificationInbox,
  ) {}

  async execute({ user, id }: MarkInboxReadCommand) {
    return this.inbox.markRead(await this.directory.checkSession(user), id);
  }
}

@Controller('notifications')
export class NotificationController {
  constructor(
    private readonly queries: QueryBus,
    private readonly commands: CommandBus,
  ) {}

  @Get()
  @Header('Cache-Control', 'no-store')
  list(@CurrentUser() user: AuthenticatedUser, @Query() page: InboxPage) {
    return this.queries.execute(new ReadInboxQuery(user, page));
  }

  @Get('unread-count')
  @Header('Cache-Control', 'no-store')
  unread(@CurrentUser() user: AuthenticatedUser) {
    return this.queries.execute(new ReadInboxQuery(user));
  }

  @Patch('read-all')
  @Header('Cache-Control', 'no-store')
  readAll(@CurrentUser() user: AuthenticatedUser) {
    return this.commands.execute(new MarkInboxReadCommand(user));
  }

  @Patch(':id/read')
  @Header('Cache-Control', 'no-store')
  read(@CurrentUser() user: AuthenticatedUser, @Param() { id }: InboxId) {
    return this.commands.execute(new MarkInboxReadCommand(user, id));
  }
}
