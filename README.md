# AI-Powered Incident Remediation Platform

## Local alert ingestion demo

The platform receives alerts from Prometheus Alertmanager through FastAPI and persists individual alert events in Apache Kafka. We use the open-source [OpenTelemetry Astronomy Shop](https://github.com/open-telemetry/opentelemetry-demo) as a monitored microservices application with controllable failure scenarios and correlated telemetry.

```mermaid
flowchart LR
    A[Astronomy Shop] --> B[OpenTelemetry Collector]
    B --> C[Prometheus]
    C --> D[Alertmanager]
    D --> E[FastAPI webhook]
    E --> K[Kafka alert events]
    B --> F[Jaeger]
    B --> G[OpenSearch]
```

### Start the demo

Install Docker with Compose v2.24 or later, Python 3, and Git. Allocate enough Docker memory for the demo and observability services (at least 6 GB is recommended). The first startup downloads the pinned Astronomy Shop release and its container images. The source checkout is stored in `.local/otel-demo`.

```bash
bash scripts/alert-demo.sh up
bash scripts/alert-demo.sh ps
```

| Service | Local URL |
| --- | --- |
| Astronomy Shop | http://127.0.0.1:8080 |
| FastAPI documentation | http://127.0.0.1:8000/docs |
| Kafka broker | `localhost:9092` |
| Prometheus | http://127.0.0.1:9090 |
| Alertmanager | http://127.0.0.1:9093 |
| Jaeger | http://127.0.0.1:16686/jaeger/ui/ |
| OpenSearch | http://127.0.0.1:19200 |

### Trigger and resolve an alert

Allow the demo's load generator to produce baseline telemetry. The payment alert fires when more than 20% of charge calls fail over a three-minute window and the condition remains true for 30 seconds.

```bash
bash scripts/alert-demo.sh fault-on
bash scripts/alert-demo.sh logs -f incident-api
```

The API receives a `firing` webhook and logs the number of alerts. Open Prometheus's Alerts page to monitor the rule and Alertmanager to inspect notifications.

After a firing alert arrives, disable the simulated failure in another terminal.

```bash
bash scripts/alert-demo.sh fault-off
```

As successful payments replace failed calls in the metrics window, Prometheus clears the alert and Alertmanager sends a `resolved` webhook. Both notifications are delivered to `POST /webhooks/alertmanager`. The endpoint validates each notification and returns HTTP 200 after Kafka acknowledges all individual alert events. Invalid input returns HTTP 422. Unconfirmed Kafka delivery returns HTTP 503 so Alertmanager can retry.

### Inspect persisted alerts

The local Kafka broker creates the `incident.alerts.v1` topic with three partitions. Each alert becomes a JSON event containing a stable event ID, an incident key, the normalized alert, its notification metadata, and the receipt timestamp. The incident key routes firing and resolved events from the same lifecycle to the same partition. Consumers can identify repeated deliveries using the event ID.

```bash
bash scripts/alert-demo.sh messages
```

Press Ctrl+C to finish reading. The output includes the Kafka key, partition, offset, and JSON value. The Kafka message log is stored in the `incident-kafka-data` named Docker volume, with no time-based expiry for this local topic. The volume survives ordinary `down`, `up`, and container recreation. The demo uses one broker. Production replication and retention will be configured when the deployment topology is established.

The API connects to Kafka using `KAFKA_BOOTSTRAP_SERVERS`, publishes to `KAFKA_ALERT_TOPIC`, and bounds delivery confirmation using `KAFKA_PUBLISH_TIMEOUT_SECONDS` (default 10 seconds). The Compose setup creates the topic and starts Kafka before the API.

Stop the demo when finished.

```bash
bash scripts/alert-demo.sh down
```

### API tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

Check the Prometheus alert rule against simulated unhealthy, healthy, and recovered payment metrics.

```bash
docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/infra/alerting:/rules:ro" -w /rules \
  quay.io/prometheus/prometheus:v3.16.0 test rules payment-rules.test.yml
```
