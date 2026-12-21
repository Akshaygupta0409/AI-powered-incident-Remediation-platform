#!/usr/bin/env bash

# Start and manage the monitored example application without copying its source
# into our own Git repository. The version is pinned so the setup is repeatable.
set -euo pipefail

platform_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
demo_dir="$platform_root/.local/otel-demo"
demo_version="3.2.0"
demo_commit="a099e92e31106ccd7466378655365bcafbfd5ccf"

if [[ $# -eq 0 ]]; then
    echo "Usage: bash scripts/alert-demo.sh {up|down|ps|logs|messages|db|fault-on|fault-off}"
    exit 1
fi

action="$1"
shift

if [[ "$action" == "up" && ! -d "$demo_dir/.git" ]]; then
    mkdir -p "$platform_root/.local"
    git clone --depth 1 --branch "$demo_version" https://github.com/open-telemetry/opentelemetry-demo.git "$demo_dir"
fi

# Check that we have the version used by the alert rule and Compose configuration.
if [[ ! -d "$demo_dir/.git" || "$(git -C "$demo_dir" rev-parse HEAD)" != "$demo_commit" ]]; then
    echo "The demo checkout must be OpenTelemetry Astronomy Shop $demo_version."
    exit 1
fi

# Docker Compose resolves the paths in all layers relative to the first Compose
# file. Start from the demo directory and add our alerting layer at the end.
cd "$demo_dir"
export DEMO_VERSION="$demo_version"

# Generate a random password once for the local incident database. The file is
# inside the ignored .local directory and is readable only by its owner.
database_env="$platform_root/.local/incident-db.env"
if [[ ! -f "$database_env" ]]; then
    (umask 077; python3 -c 'import secrets; print("INCIDENT_DB_PASSWORD=" + secrets.token_hex(32))' > "$database_env")
fi

compose=(docker compose --project-name incident-otel-demo --env-file .env --env-file .env.override --env-file "$database_env"
    -f compose.yaml -f compose.observability.yaml -f compose.extras.yaml
    -f "$platform_root/infra/alerting/compose.yaml")

case "$action" in
    up)
        # Preserve the upstream Prometheus telemetry settings and add our rules.
        cat src/prometheus/prometheus-config.yaml "$platform_root/infra/alerting/prometheus-alerting.yml" > .incident-prometheus.yml
        # Build only our API. The demo services use their published versioned images.
        "${compose[@]}" build incident-api
        "${compose[@]}" up -d --no-build "$@"
        ;;
    down|ps|logs)
        "${compose[@]}" "$action" "$@"
        ;;
    messages)
        # Read the retained Kafka records from the beginning without committing
        # offsets for our future investigation consumer group.
        "${compose[@]}" exec -T incident-kafka /opt/kafka/bin/kafka-console-consumer.sh \
            --bootstrap-server incident-kafka:29092 \
            --topic "${KAFKA_ALERT_TOPIC:-incident.alerts.v1}" --from-beginning \
            --formatter-property print.key=true --formatter-property print.partition=true \
            --formatter-property print.offset=true "$@"
        ;;
    db)
        # Inspect the dedicated incident database using its PostgreSQL client.
        "${compose[@]}" exec -T incident-db psql -U incident_app -d incident_platform "$@"
        ;;
    fault-on|fault-off)
        # Change the demo's existing payment feature flag. The flag service watches
        # the configuration file and the payment service receives the new value.
        python3 - "$action" <<'PY'
import json
import sys
from pathlib import Path

path = Path("src/flagd/demo.flagd.json")
config = json.loads(path.read_text())
variant = "100%" if sys.argv[1] == "fault-on" else "off"
config["flags"]["paymentFailure"]["defaultVariant"] = variant
path.write_text(json.dumps(config, indent=2) + "\n")
print(f"Payment failure scenario is now {variant}.")
PY
        ;;
    *)
        echo "Unknown action: $action"
        exit 1
        ;;
esac
