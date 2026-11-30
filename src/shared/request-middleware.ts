import { Injectable, Logger, type NestMiddleware } from '@nestjs/common';
import type { NextFunction, Request, Response } from 'express';
import { Metrics, metricsPath } from './metrics';
import { correlationContext, correlationIdHeader, requestCorrelationId } from './request-context';

@Injectable()
export class RequestMiddleware implements NestMiddleware {
  private readonly logger = new Logger('HTTP');

  constructor(private readonly metrics: Metrics) {}

  use(request: Request, response: Response, next: NextFunction) {
    const correlationId = requestCorrelationId(request);
    const startedAt = performance.now();
    response.setHeader(correlationIdHeader, correlationId);

    response.once('finish', () => {
      const route = typeof request.route?.path === 'string' ? request.route.path : 'unmatched';
      const { method } = request;
      const { statusCode } = response;
      const durationMs = performance.now() - startedAt;

      if (route !== `/${metricsPath}`) {
        this.metrics.observeRequest(method, route, statusCode, durationMs / 1_000);
      }
      correlationContext.run(correlationId, () =>
        this.logger.log('Request completed', { method, route, statusCode, durationMs }),
      );
    });

    correlationContext.run(correlationId, next);
  }
}
