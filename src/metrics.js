// Prometheus metrics and a health check, served on METRICS_PORT when it is set (off by default).
//   GET /metrics  Prometheus text format
//   GET /healthz  200 while the consumer is in its group, 503 otherwise
import http from "node:http";

const BUCKETS = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];
const P = "condense_http_sink";

const label = (v) => String(v).replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");

export class Metrics {
  constructor(version) {
    this.version = version;
    this.delivered = new Map(); // topic -> records
    this.rejected = new Map();
    this.requests = new Map(); // status -> count
    this.buckets = BUCKETS.map(() => 0);
    this.durationSum = 0;
    this.durationCount = 0;
    this.lastDelivery = 0;
    this.up = false;
  }

  request(status, ms) {
    this.requests.set(status, (this.requests.get(status) || 0) + 1);
    const s = ms / 1000;
    BUCKETS.forEach((b, i) => {
      if (s <= b) this.buckets[i] += 1;
    });
    this.durationSum += s;
    this.durationCount += 1;
  }

  records(topic, delivered, rejected) {
    if (delivered) {
      this.delivered.set(topic, (this.delivered.get(topic) || 0) + delivered);
      this.lastDelivery = Date.now() / 1000;
    }
    if (rejected) this.rejected.set(topic, (this.rejected.get(topic) || 0) + rejected);
  }

  render() {
    const out = [];
    const counter = (name, help, map, key) => {
      out.push(`# HELP ${P}_${name} ${help}`, `# TYPE ${P}_${name} counter`);
      for (const [k, v] of map) out.push(`${P}_${name}{${key}="${label(k)}"} ${v}`);
    };
    out.push(`# HELP ${P}_info Connector version.`, `# TYPE ${P}_info gauge`, `${P}_info{version="${label(this.version)}"} 1`);
    out.push(`# HELP ${P}_up 1 while the consumer is in its group.`, `# TYPE ${P}_up gauge`, `${P}_up ${this.up ? 1 : 0}`);
    counter("records_delivered_total", "Records the endpoint accepted.", this.delivered, "topic");
    counter("records_rejected_total", "Records refused as bad (REJECT_STATUSES) and dropped or sent to the DLQ.", this.rejected, "topic");
    counter("requests_total", "HTTP requests by answer status; 0 = no answer.", this.requests, "status");
    out.push(`# HELP ${P}_request_duration_seconds HTTP request duration.`, `# TYPE ${P}_request_duration_seconds histogram`);
    BUCKETS.forEach((b, i) => out.push(`${P}_request_duration_seconds_bucket{le="${b}"} ${this.buckets[i]}`));
    out.push(
      `${P}_request_duration_seconds_bucket{le="+Inf"} ${this.durationCount}`,
      `${P}_request_duration_seconds_sum ${this.durationSum}`,
      `${P}_request_duration_seconds_count ${this.durationCount}`,
    );
    out.push(
      `# HELP ${P}_last_delivery_timestamp_seconds Unix time of the last accepted request.`,
      `# TYPE ${P}_last_delivery_timestamp_seconds gauge`,
      `${P}_last_delivery_timestamp_seconds ${this.lastDelivery}`,
    );
    return out.join("\n") + "\n";
  }
}

export function serveMetrics(port, metrics, host = "0.0.0.0") {
  const server = http.createServer((req, res) => {
    if (req.method !== "GET") {
      res.writeHead(405).end();
    } else if (req.url === "/metrics") {
      res.writeHead(200, { "content-type": "text/plain; version=0.0.4" }).end(metrics.render());
    } else if (req.url === "/healthz") {
      res.writeHead(metrics.up ? 200 : 503, { "content-type": "application/json" }).end(JSON.stringify({ up: metrics.up }));
    } else {
      res.writeHead(404).end();
    }
  });
  return new Promise((resolve, reject) => {
    server.once("error", (err) => reject(new Error(`metrics server on ${host}:${port}: ${err.code || err.message}`)));
    server.listen(port, host, () => resolve(server));
  });
}
