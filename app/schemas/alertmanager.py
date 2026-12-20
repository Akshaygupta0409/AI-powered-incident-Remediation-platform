from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


# Alertmanager tells us whether an alert is still active or has recovered.
AlertStatus = Literal["firing", "resolved"]


class AlertmanagerAlert(BaseModel):
    """A single alert inside an Alertmanager webhook notification."""

    # Keep additional fields if Alertmanager adds more information in the future.
    # Accept the original JSON aliases and the normalized Python field names so
    # stored Kafka records can be validated using this same model.
    model_config = ConfigDict(extra="allow", validate_by_alias=True, validate_by_name=True)

    status: AlertStatus

    # Labels identify the alert and its affected service, instance, and severity.
    # Annotations usually contain a human-readable description and troubleshooting details.
    labels: dict[str, str]
    annotations: dict[str, str]

    # AwareDatetime validates timestamps and requires timezone information.
    # Alertmanager uses camelCase in its JSON, so aliases let us use normal Python names.
    starts_at: AwareDatetime = Field(alias="startsAt")
    ends_at: AwareDatetime = Field(alias="endsAt")

    # The generator URL points back to the source of the alert. The fingerprint
    # identifies the same alert across repeated firing and resolved notifications.
    generator_url: str = Field(alias="generatorURL")
    fingerprint: str


class AlertmanagerNotification(BaseModel):
    """Information shared by every alert in one Alertmanager notification."""

    # Kafka stores this group metadata using Python-style field names.
    model_config = ConfigDict(extra="allow", validate_by_alias=True, validate_by_name=True)

    version: str
    receiver: str
    status: AlertStatus

    # Alertmanager can combine multiple related alerts into one notification.
    # The group key identifies that group, and truncatedAlerts tells us how many
    # alerts were left out because of the sender's configured alert limit.
    group_key: str = Field(alias="groupKey")
    truncated_alerts: int = Field(alias="truncatedAlerts", ge=0)

    # Shared labels and annotations describe the group as a whole.
    group_labels: dict[str, str] = Field(alias="groupLabels")
    common_labels: dict[str, str] = Field(alias="commonLabels")
    common_annotations: dict[str, str] = Field(alias="commonAnnotations")
    external_url: str = Field(alias="externalURL")

    # Older Alertmanager versions may omit the notification reason.
    notification_reason: str | None = None


class AlertmanagerWebhook(AlertmanagerNotification):
    """The complete default JSON notification sent by Prometheus Alertmanager."""

    # Each item contains the evidence needed to identify and investigate an alert.
    alerts: list[AlertmanagerAlert]


class AlertmanagerWebhookResponse(BaseModel):
    """Acknowledgement returned after all alerts have been published to Kafka."""

    status: Literal["received"] = "received"
    alerts_received: int
