# AI-Powered Incident Remediation Platform

## Local alert ingestion demo

The platform receives alerts from Prometheus Alertmanager through FastAPI. We use the open-source [OpenTelemetry Astronomy Shop](https://github.com/open-telemetry/opentelemetry-demo) as a monitored microservices application with controllable failure scenarios and correlated telemetry.

```mermaid
flowchart LR
    A[Astronomy Shop] --> B[OpenTelemetry Collector]
    B --> C[Prometheus]
    C --> D[Alertmanager]
    D --> E[FastAPI webhook]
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

As successful payments replace failed calls in the metrics window, Prometheus clears the alert and Alertmanager sends a `resolved` webhook. Both notifications are delivered to `POST /webhooks/alertmanager`. The current endpoint validates and acknowledges the payload. Kafka publishing is the next integration phase.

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
