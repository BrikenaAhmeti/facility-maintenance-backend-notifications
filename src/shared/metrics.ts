import { Controller, Get, Injectable, Res } from '@nestjs/common';
import type { Response } from 'express';
import { collectDefaultMetrics, Counter, Histogram, Registry } from '@prometheus-io/client';
import { Public } from './auth-decorators';

export const metricsPath = 'metrics';
const requestLabels = ['method', 'route', 'status_code'] as const;

@Injectable()
export class Metrics {
  private readonly registry = new Registry();
  private readonly requestCount = new Counter({
    name: 'http_requests_total',
    help: 'Completed HTTP requests.',
    labelNames: requestLabels,
    registers: [this.registry],
  });
  private readonly requestDuration = new Histogram({
    name: 'http_request_duration_seconds',
    help: 'Time to complete HTTP requests in seconds.',
    labelNames: requestLabels,
    registers: [this.registry],
  });

  constructor() {
    collectDefaultMetrics({ register: this.registry });
  }

  observeRequest(method: string, route: string, statusCode: number, seconds: number) {
    const labels = { method, route, status_code: statusCode };
    this.requestCount.inc(labels);
    this.requestDuration.observe(labels, seconds);
  }

  get contentType() {
    return this.registry.contentType;
  }

  render() {
    return this.registry.metrics();
  }
}

@Public()
@Controller(metricsPath)
export class MetricsController {
  constructor(private readonly metrics: Metrics) {}

  @Get()
  getMetrics(@Res({ passthrough: true }) response: Response) {
    response.setHeader('Content-Type', this.metrics.contentType);
    return this.metrics.render();
  }
}
