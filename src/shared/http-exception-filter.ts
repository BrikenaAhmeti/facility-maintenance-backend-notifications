import {
  Catch,
  HttpException,
  Logger,
  type ArgumentsHost,
  type ExceptionFilter,
} from '@nestjs/common';
import type { Request, Response } from 'express';
import { STATUS_CODES } from 'node:http';
import { correlationContext, correlationIdHeader, requestCorrelationId } from './request-context';

type ExceptionBody = {
  error?: unknown;
  message?: unknown;
  details?: unknown;
};

function getStatusCode(exception: unknown) {
  if (exception instanceof HttpException) return exception.getStatus();
  if (exception instanceof Error && 'statusCode' in exception) {
    const { statusCode } = exception;
    if (
      typeof statusCode === 'number' &&
      Number.isInteger(statusCode) &&
      statusCode >= 400 &&
      statusCode <= 599
    ) {
      return statusCode;
    }
  }
  return 500;
}

@Catch()
export class HttpExceptionFilter implements ExceptionFilter {
  private readonly logger = new Logger(HttpExceptionFilter.name);

  catch(exception: unknown, host: ArgumentsHost) {
    const http = host.switchToHttp();
    const request = http.getRequest<Request>();
    const response = http.getResponse<Response>();
    if (response.headersSent) {
      response.end();
      return;
    }

    const statusCode = getStatusCode(exception);
    const statusName = STATUS_CODES[statusCode] ?? 'Error';
    const rawBody = exception instanceof HttpException ? exception.getResponse() : undefined;
    const body = typeof rawBody === 'object' ? (rawBody as ExceptionBody) : undefined;
    const message = typeof rawBody === 'string' ? rawBody : body?.message;
    const correlationId = correlationContext.getStore() ?? requestCorrelationId(request);

    if (statusCode >= 500) {
      correlationContext.run(correlationId, () => this.logger.error(exception));
    }
    response.setHeader(correlationIdHeader, correlationId);
    response.status(statusCode).json({
      statusCode,
      error: typeof body?.error === 'string' ? body.error : statusName,
      message: typeof message === 'string' ? message : statusName,
      details: body?.details ?? (Array.isArray(message) ? message : null),
      path: request.originalUrl.split('?')[0],
      timestamp: new Date().toISOString(),
      correlationId,
    });
  }
}
