from datetime import datetime, timezone
from typing import Literal
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import AwareDatetime, BaseModel

from app.schemas.alertmanager import (
    AlertmanagerAlert,
    AlertmanagerNotification,
    AlertmanagerWebhook,
)


class AlertEvent(BaseModel):
    """One normalized alert record stored in the Kafka alerts topic."""

    # The event schema version allows us to evolve the message format as the
    # platform grows. The source identifies the monitoring system that sent it.
    schema_version: Literal[1] = 1
    source: Literal["alertmanager"] = "alertmanager"

    event_id: UUID
    incident_key: UUID
    received_at: AwareDatetime

    # Preserve the individual alert and the information shared by its original
    # notification so investigation workers have the context they need later.
    alert: AlertmanagerAlert
    notification: AlertmanagerNotification


def build_alert_events(payload: AlertmanagerWebhook) -> list[AlertEvent]:
    """Convert a webhook containing grouped alerts into individual Kafka events."""

    received_at = datetime.now(timezone.utc)
    notification = AlertmanagerNotification.model_validate(
        payload.model_dump(by_alias=True, exclude={"alerts"})
    )

    events = []
    for alert in payload.alerts:
        # A fingerprint identifies an alert's label set. Include its starting
        # timestamp because the same alert can occur again in a future incident.
        # Normalizing the timestamp to UTC keeps the key stable across timezones.
        started_at = alert.starts_at.astimezone(timezone.utc).isoformat()
        incident_key = uuid5(
            NAMESPACE_URL, f"alertmanager/{alert.fingerprint}/{started_at}"
        )

        # Repeated webhook deliveries for the same alert lifecycle and status
        # produce the same event ID. Future consumers can use this to handle
        # retries without opening duplicate incidents.
        event_id = uuid5(incident_key, alert.status)

        events.append(
            AlertEvent(
                event_id=event_id,
                incident_key=incident_key,
                received_at=received_at,
                alert=alert,
                notification=notification,
            )
        )

    return events
