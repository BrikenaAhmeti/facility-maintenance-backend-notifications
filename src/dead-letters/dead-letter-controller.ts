import {
  Controller,
  Get,
  Header,
  HttpCode,
  Param,
  ParseUUIDPipe,
  Post,
  Query as HttpQuery,
} from '@nestjs/common';
import {
  Command,
  CommandBus,
  CommandHandler,
  Query,
  QueryBus,
  QueryHandler,
  type ICommandHandler,
  type IQueryHandler,
} from '@nestjs/cqrs';
import { CurrentUser, Roles, type AuthenticatedUser } from '../shared/auth-decorators';
import { NotificationDirectory } from '../notifications/notification-directory';
import { PageDto } from '../notifications/page-dto';
import { DeadLetters } from './dead-letters';

class ListDeadLettersQuery extends Query<Awaited<ReturnType<DeadLetters['list']>>> {
  constructor(
    readonly user: AuthenticatedUser,
    readonly page: PageDto,
  ) {
    super();
  }
}

@QueryHandler(ListDeadLettersQuery)
export class ListDeadLettersHandler implements IQueryHandler<ListDeadLettersQuery> {
  constructor(
    private readonly directory: NotificationDirectory,
    private readonly deadLetters: DeadLetters,
  ) {}

  async execute({ user, page }: ListDeadLettersQuery) {
    await this.directory.checkSession(user, 'platform_admin');
    return this.deadLetters.list(page.page, page.pageSize);
  }
}

class RetryDeadLetterCommand extends Command<Awaited<ReturnType<DeadLetters['requestRetry']>>> {
  constructor(
    readonly user: AuthenticatedUser,
    readonly id: string,
  ) {
    super();
  }
}

@CommandHandler(RetryDeadLetterCommand)
export class RetryDeadLetterHandler implements ICommandHandler<RetryDeadLetterCommand> {
  constructor(
    private readonly directory: NotificationDirectory,
    private readonly deadLetters: DeadLetters,
  ) {}

  async execute({ user, id }: RetryDeadLetterCommand) {
    const { owner } = await this.directory.checkSession(user, 'platform_admin');
    return this.deadLetters.requestRetry(id.toLowerCase(), owner.userId);
  }
}

@Roles('platform_admin')
@Controller('notifications/dead-letters')
export class DeadLetterController {
  constructor(
    private readonly queries: QueryBus,
    private readonly commands: CommandBus,
  ) {}

  @Get()
  @Header('Cache-Control', 'no-store')
  list(@CurrentUser() user: AuthenticatedUser, @HttpQuery() page: PageDto) {
    return this.queries.execute(new ListDeadLettersQuery(user, page));
  }

  @Post(':id/retry')
  @HttpCode(202)
  @Header('Cache-Control', 'no-store')
  retry(@CurrentUser() user: AuthenticatedUser, @Param('id', ParseUUIDPipe) id: string) {
    return this.commands.execute(new RetryDeadLetterCommand(user, id));
  }
}
