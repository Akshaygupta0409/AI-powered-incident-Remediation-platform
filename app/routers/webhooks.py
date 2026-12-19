import logging

from fastapi import APIRouter, status

from app.schemas.alertmanager import AlertmanagerWebhook, AlertmanagerWebhookResponse


logger = logging.getLogger(__name__)

# All endpoints that receive notifications from external systems live under /webhooks.
router = APIRouter(prefix="/webhooks", tags=["Webhooks"])


@router.post("/alertmanager", status_code=status.HTTP_200_OK)
async def receive_alertmanager_webhook(
    payload: AlertmanagerWebhook,
) -> AlertmanagerWebhookResponse:
    """Receive and validate a notification from Prometheus Alertmanager."""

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

    # For this milestone, the API acknowledges receipt of the validated alerts.
    # Kafka publishing and asynchronous investigation will be added in the next phase.
    return AlertmanagerWebhookResponse(alerts_received=alerts_received)
