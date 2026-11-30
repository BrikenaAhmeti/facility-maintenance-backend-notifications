import { ConsoleLogger, Injectable, type LogLevel } from '@nestjs/common';
import { correlationContext } from './request-context';

@Injectable()
export class SharedLogger extends ConsoleLogger {
  constructor() {
    const development = process.env.NODE_ENV === 'development';
    super({ json: !development, colors: development, compact: true, flattenParams: true });
  }

  protected override printMessages(
    messages: unknown[],
    context?: string,
    logLevel?: LogLevel,
    writeStreamType?: 'stdout' | 'stderr',
    errorStack?: unknown,
    params?: Record<string, unknown>,
  ) {
    const correlationId = correlationContext.getStore();
    super.printMessages(
      messages,
      context,
      logLevel,
      writeStreamType,
      errorStack,
      correlationId ? { ...params, correlationId } : params,
    );
  }
}
