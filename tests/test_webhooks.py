import asyncio
import json
from copy import deepcopy
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock, Mock, patch

from aiokafka.errors import KafkaError
from fastapi.testclient import TestClient

from app.main import app
from app.routers.webhooks import get_alert_publisher
from app.schemas.alert_event import AlertEvent, build_alert_events
from app.schemas.alertmanager import AlertmanagerWebhook
from app.services.kafka import KafkaAlertPublisher


class AlertmanagerWebhookTests(TestCase):
    def setUp(self) -> None:
        # Use an injected publisher so API validation and error handling can be
        # tested without requiring a running Kafka broker for every unit test.
        self.publisher = Mock(spec=KafkaAlertPublisher)
        app.dependency_overrides[get_alert_publisher] = lambda: self.publisher
        self.addCleanup(app.dependency_overrides.pop, get_alert_publisher)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)
        self.endpoint = "/webhooks/alertmanager"

        # This payload follows Alertmanager's default webhook format and represents
        # a payment service alert that is still active.
        self.payload = {
            "version": "4",
            "receiver": "incident-platform",
            "status": "firing",
            "groupKey": '{}:{alertname="HighPaymentErrorRate"}',
            "truncatedAlerts": 0,
            "groupLabels": {"alertname": "HighPaymentErrorRate"},
            "commonLabels": {"service": "payment", "severity": "critical"},
            "commonAnnotations": {"summary": "Payment errors are elevated"},
            "externalURL": "http://alertmanager:9093",
            "alerts": [
                {
                    "status": "firing",
                    "labels": {
                        "alertname": "HighPaymentErrorRate",
                        "service": "payment",
                        "instance": "payment-1",
                        "severity": "critical",
                    },
                    "annotations": {"summary": "Payment errors are elevated"},
                    "startsAt": "2026-12-19T06:00:00Z",
                    "endsAt": "0001-01-01T00:00:00Z",
                    "generatorURL": "http://prometheus:9090/graph",
                    "fingerprint": "a1b2c3d4e5f67890",
                }
            ],
        }

    def test_accepts_grouped_alerts(self) -> None:
        # A single notification can contain both active and resolved alerts.
        resolved_alert = deepcopy(self.payload["alerts"][0])
        resolved_alert["status"] = "resolved"
        resolved_alert["labels"]["instance"] = "payment-2"
        resolved_alert["endsAt"] = "2026-12-19T06:05:00Z"
        resolved_alert["fingerprint"] = "b2c3d4e5f67890a1"
        self.payload["alerts"].append(resolved_alert)
        self.payload["notification_reason"] = "group_interval"
        self.payload["extra_notification_field"] = "preserved"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "received", "alerts_received": 2})
        self.publisher.publish.assert_awaited_once()
        events = self.publisher.publish.await_args.args[0]
        self.assertEqual(len(events), 2)
        self.assertEqual([event.alert.status for event in events], ["firing", "resolved"])
        self.assertNotEqual(events[0].incident_key, events[1].incident_key)
        self.assertEqual(events[0].notification.notification_reason, "group_interval")
        self.assertEqual(events[0].notification.model_extra["extra_notification_field"], "preserved")

    def test_accepts_resolved_notification(self) -> None:
        # A resolved notification has the same structure and confirms recovery.
        self.payload["status"] = "resolved"
        self.payload["alerts"][0]["status"] = "resolved"
        self.payload["alerts"][0]["endsAt"] = "2026-12-19T06:05:00Z"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "received", "alerts_received": 1})
        event = self.publisher.publish.await_args.args[0][0]
        self.assertEqual(event.alert.status, "resolved")

    def test_repeated_and_resolved_alerts_share_incident_key(self) -> None:
        # The same lifecycle must use one Kafka key, while its firing and
        # resolved events need distinct IDs to represent both state transitions.
        self.client.post(self.endpoint, json=self.payload)
        firing = self.publisher.publish.await_args.args[0][0]

        self.payload["alerts"][0]["startsAt"] = "2026-12-19T11:30:00+05:30"
        self.client.post(self.endpoint, json=self.payload)
        repeated = self.publisher.publish.await_args.args[0][0]
        self.assertEqual(firing.event_id, repeated.event_id)
        self.assertEqual(firing.incident_key, repeated.incident_key)

        self.payload["status"] = "resolved"
        self.payload["alerts"][0]["status"] = "resolved"
        self.payload["alerts"][0]["endsAt"] = "2026-12-19T06:05:00Z"
        self.client.post(self.endpoint, json=self.payload)
        resolved = self.publisher.publish.await_args.args[0][0]
        self.assertEqual(firing.incident_key, resolved.incident_key)
        self.assertNotEqual(firing.event_id, resolved.event_id)

    def test_returns_service_unavailable_when_kafka_delivery_fails(self) -> None:
        # A server error tells Alertmanager to retry an unconfirmed notification.
        for error in (KafkaError("broker unavailable"), TimeoutError()):
            with self.subTest(error=type(error).__name__):
                self.publisher.publish.side_effect = error
                response = self.client.post(self.endpoint, json=self.payload)
                self.assertEqual(response.status_code, 503)

    def test_publishes_normalized_json_with_incident_key(self) -> None:
        events = build_alert_events(AlertmanagerWebhook.model_validate(self.payload))
        with patch("app.services.kafka.AIOKafkaProducer") as producer_class:
            producer = producer_class.return_value
            producer.send_and_wait = AsyncMock(
                return_value=SimpleNamespace(topic="incident.alerts.v1", partition=0, offset=1)
            )
            publisher = KafkaAlertPublisher("localhost:9092", "incident.alerts.v1", 10)

            asyncio.run(publisher.publish(events))

            producer.send_and_wait.assert_awaited_once()
            args, kwargs = producer.send_and_wait.await_args
            self.assertEqual(args[0], "incident.alerts.v1")
            self.assertEqual(kwargs["key"].decode(), str(events[0].incident_key))
            decoded = json.loads(kwargs["value"])
            self.assertEqual(decoded["event_id"], str(events[0].event_id))
            self.assertEqual(decoded["source"], "alertmanager")
            self.assertEqual(decoded["alert"]["labels"]["service"], "payment")
            self.assertIn("starts_at", decoded["alert"])
            self.assertIn("group_key", decoded["notification"])
            # Future consumers must be able to deserialize and validate exactly
            # the normalized JSON that the producer writes to Kafka.
            self.assertEqual(AlertEvent.model_validate_json(kwargs["value"]), events[0])

    def test_rejects_missing_alerts(self) -> None:
        del self.payload["alerts"]

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)
        self.publisher.publish.assert_not_awaited()

    def test_rejects_invalid_alert_status(self) -> None:
        self.payload["alerts"][0]["status"] = "unknown"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)
        self.publisher.publish.assert_not_awaited()

    def test_rejects_invalid_alert_timestamp(self) -> None:
        self.payload["alerts"][0]["startsAt"] = "invalid timestamp"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)
        self.publisher.publish.assert_not_awaited()
