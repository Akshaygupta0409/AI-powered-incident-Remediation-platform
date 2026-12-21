from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from app.schemas.alert_event import AlertEvent


async def persist_alert_event(
    connection: AsyncConnection,
    event: AlertEvent,
    topic: str,
    partition: int,
    offset: int,
) -> None:
    """Store the incident state and its normalized alert event atomically."""

    alert = event.alert

    # A firing alert can carry a zero-time placeholder in ends_at. Only an
    # actual resolved notification provides a meaningful recovery timestamp.
    resolved_at = (
        alert.ends_at if alert.status == "resolved" and alert.ends_at.year > 1 else None
    )

    async with connection.transaction():
        # Insert the incident on its first notification. Subsequent notifications
        # reuse the same key and update its alert lifecycle. A resolved incident
        # cannot be reopened by a late firing event for the same occurrence.
        # Fields written by future investigation agents are kept out of the
        # conflict update so incoming alerts cannot erase their findings.
        await connection.execute(
            """
            INSERT INTO incidents (
                incident_key, source, fingerprint, alert_name, service, severity,
                environment, alert_status, summary, description, labels,
                annotations, generator_url, starts_at, resolved_at,
                first_received_at, last_received_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (incident_key) DO UPDATE SET
                alert_status = CASE
                    WHEN EXCLUDED.alert_status = 'resolved' THEN 'resolved'
                    ELSE incidents.alert_status
                END,
                resolved_at = COALESCE(incidents.resolved_at, EXCLUDED.resolved_at),
                first_received_at = LEAST(incidents.first_received_at, EXCLUDED.first_received_at),
                last_received_at = GREATEST(incidents.last_received_at, EXCLUDED.last_received_at),
                updated_at = NOW()
            """,
            (
                event.incident_key,
                event.source,
                alert.fingerprint,
                alert.labels.get("alertname"),
                alert.labels.get("service"),
                alert.labels.get("severity"),
                alert.labels.get("environment"),
                alert.status,
                alert.annotations.get("summary"),
                alert.annotations.get("description"),
                Jsonb(alert.labels),
                Jsonb(alert.annotations),
                alert.generator_url,
                alert.starts_at,
                resolved_at,
                event.received_at,
                event.received_at,
            ),
        )

        # Save the complete normalized event, including notification metadata,
        # and its original position in Kafka. A repeated event ID is safe to
        # ignore because the original event has already been stored.
        await connection.execute(
            """
            INSERT INTO incident_alert_events (
                event_id, incident_key, alert_status, received_at,
                kafka_topic, kafka_partition, kafka_offset, payload
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                event.event_id,
                event.incident_key,
                alert.status,
                event.received_at,
                topic,
                partition,
                offset,
                Jsonb(event.model_dump(mode="json", by_alias=False)),
            ),
        )
