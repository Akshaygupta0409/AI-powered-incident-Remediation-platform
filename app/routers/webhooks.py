import logging
from typing import Annotated

from aiokafka.errors import KafkaError
from fastapi import APIRouter, Depends, HTTPException, Request, status

from app.schemas.alert_event import build_alert_events
from app.schemas.alertmanager import AlertmanagerWebhook, AlertmanagerWebhookResponse
from app.services.kafka import KafkaAlertPublisher


logger = logging.getLogger(__name__)

# All endpoints that receive notifications from external systems live under /webhooks.
router = APIRouter(prefix="/webhooks", tags=["Webhooks"])


def get_alert_publisher(request: Request) -> KafkaAlertPublisher:
    """Return the shared Kafka publisher initialized during API startup."""
    return request.app.state.alert_publisher


@router.post(
    "/alertmanager",
    status_code=status.HTTP_200_OK,
    responses={503: {"description": "Kafka alert publishing unavailable"}},
)
async def receive_alertmanager_webhook(
    payload: AlertmanagerWebhook,
    publisher: Annotated[KafkaAlertPublisher, Depends(get_alert_publisher)],
) -> AlertmanagerWebhookResponse:
    """Receive, validate, and persist alerts from Prometheus Alertmanager."""

    # FastAPI validates the incoming JSON using the AlertmanagerWebhook model
    # before calling this function. Invalid requests automatically receive a 422.
    alerts_received = len(payload.alerts)

    # Record the number and status of alerts so we can monitor incoming traffic.
    # Avoid logging the full payload because alert details can contain sensitive data.
    logger.info(
        "Received Alertmanager webhook with %d alerts, status=%s, truncated=%d",
        alerts_received,
        payload.status,
        payload.truncated_alerts,
    )

    # Alertmanager can group several alerts in one webhook. Each alert becomes
    # its own Kafka event so future workers can investigate it independently.
    events = build_alert_events(payload)
    try:
        await publisher.publish(events)
    except (KafkaError, TimeoutError) as error:
        # Alertmanager retries server errors. Return 503 if Kafka delivery could
        # not be confirmed so the sender can retry instead of losing an alert.
        logger.warning("Kafka alert delivery could not be confirmed: %s", error)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Unable to persist alerts to Kafka. Retry the notification.",
        ) from error

    # Return a successful acknowledgement only when Kafka confirms every event.
    return AlertmanagerWebhookResponse(alerts_received=alerts_received)
