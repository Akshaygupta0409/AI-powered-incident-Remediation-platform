from copy import deepcopy
from unittest import TestCase

from fastapi.testclient import TestClient

from app.main import app


class AlertmanagerWebhookTests(TestCase):
    def setUp(self) -> None:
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

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "received", "alerts_received": 2})

    def test_accepts_resolved_notification(self) -> None:
        # A resolved notification has the same structure and confirms recovery.
        self.payload["status"] = "resolved"
        self.payload["alerts"][0]["status"] = "resolved"
        self.payload["alerts"][0]["endsAt"] = "2026-12-19T06:05:00Z"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "received", "alerts_received": 1})

    def test_rejects_missing_alerts(self) -> None:
        del self.payload["alerts"]

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)

    def test_rejects_invalid_alert_status(self) -> None:
        self.payload["alerts"][0]["status"] = "unknown"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)

    def test_rejects_invalid_alert_timestamp(self) -> None:
        self.payload["alerts"][0]["startsAt"] = "invalid timestamp"

        response = self.client.post(self.endpoint, json=self.payload)

        self.assertEqual(response.status_code, 422)
