import client from 'prom-client';

/**
 * Per-service Prometheus registry. RED metrics:
 *   Rate     -> http_requests_total
 *   Errors   -> http_requests_total{status=~"5..|429"}
 *   Duration -> http_request_duration_seconds
 * plus business metrics (reservations, saga outcomes, outbox/consumer lag ...).
 */
export class Metrics {
  readonly registry = new client.Registry();
  private counters = new Map<string, client.Counter<string>>();
  private gauges = new Map<string, client.Gauge<string>>();
  private histos = new Map<string, client.Histogram<string>>();
  readonly httpRequests: client.Counter<string>;
  readonly httpDuration: client.Histogram<string>;

  constructor(readonly service: string) {
    this.registry.setDefaultLabels({ service });
    if (process.env.METRICS_DEFAULTS !== 'false') client.collectDefaultMetrics({ register: this.registry, prefix: '' });
    this.httpRequests = this.counter('http_requests_total', 'HTTP requests', ['method', 'route', 'status']);
    this.httpDuration = this.histogram('http_request_duration_seconds', 'HTTP latency', ['method', 'route', 'code_class'], [
      0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5,
    ]);
  }

  counter(name: string, help: string, labelNames: string[] = []) {
    let c = this.counters.get(name);
    if (!c) {
      c = new client.Counter({ name, help, labelNames, registers: [this.registry] });
      this.counters.set(name, c);
    }
    return c;
  }

  gauge(name: string, help: string, labelNames: string[] = []) {
    let g = this.gauges.get(name);
    if (!g) {
      g = new client.Gauge({ name, help, labelNames, registers: [this.registry] });
      this.gauges.set(name, g);
    }
    return g;
  }

  histogram(name: string, help: string, labelNames: string[] = [], buckets?: number[]) {
    let h = this.histos.get(name);
    if (!h) {
      h = new client.Histogram({ name, help, labelNames, buckets: buckets ?? [0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10], registers: [this.registry] });
      this.histos.set(name, h);
    }
    return h;
  }
}
