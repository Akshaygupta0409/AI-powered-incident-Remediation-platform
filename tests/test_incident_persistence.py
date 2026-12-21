import os
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, skipUnless
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from aiokafka.structs import TopicPartition
from psycopg import AsyncConnection, sql
from psycopg.errors import NotNullViolation

from app.db.incidents import persist_alert_event
from app.db.migrations import apply_migrations
from app.schemas.alert_event import AlertEvent, build_alert_events
from app.schemas.alertmanager import AlertmanagerWebhook
from app.workers.incident_consumer import process_record


def make_event(status: str, starts_at: str = "2026-12-20T09:35:59Z") -> AlertEvent:
    """Build events with the same schema and identifiers used by the webhook."""

    labels = {
        "alertname": "HighPaymentErrorRate",
        "service": "payment",
        "severity": "critical",
        "environment": "demo",
    }
    annotations = {"summary": "Payment errors are elevated", "description": "Payment failure"}
    webhook = AlertmanagerWebhook.model_validate(
        {
            "version": "4",
            "receiver": "incident-platform",
            "status": status,
            "groupKey": "payment-alert-group",
            "truncatedAlerts": 0,
            "groupLabels": {"service": "payment"},
            "commonLabels": labels,
            "commonAnnotations": annotations,
            "externalURL": "http://alertmanager:9093",
            "alerts": [
                {
                    "status": status,
                    "labels": labels,
                    "annotations": annotations,
                    "startsAt": starts_at,
                    "endsAt": "2026-12-20T10:00:00Z" if status == "resolved" else "0001-01-01T00:00:00Z",
                    "generatorURL": "http://prometheus:9090/graph",
                    "fingerprint": "737455cc70fc7d99",
                }
            ],
        }
    )
    return build_alert_events(webhook)[0]


class IncidentConsumerTests(IsolatedAsyncioTestCase):
    async def test_database_commit_precedes_kafka_offset_commit(self) -> None:
        event = make_event("firing")
        record = SimpleNamespace(
            value=event.model_dump_json().encode(), topic="incident.alerts.v1", partition=1, offset=7
        )
        consumer = SimpleNamespace(commit=AsyncMock())
        connection = object()

        async def persist(*args):
            consumer.commit.assert_not_awaited()

        with patch("app.workers.incident_consumer.persist_alert_event", side_effect=persist) as save:
            await process_record(consumer, connection, record)

        save.assert_awaited_once_with(connection, event, record.topic, 1, 7)
        consumer.commit.assert_awaited_once_with({TopicPartition(record.topic, 1): 8})

    async def test_database_error_leaves_kafka_offset_uncommitted(self) -> None:
        event = make_event("firing")
        record = SimpleNamespace(
            value=event.model_dump_json().encode(), topic="incident.alerts.v1", partition=1, offset=7
        )
        consumer = SimpleNamespace(commit=AsyncMock())

        with patch("app.workers.incident_consumer.persist_alert_event", side_effect=RuntimeError("database unavailable")):
            with self.assertRaises(RuntimeError):
                await process_record(consumer, object(), record)

        consumer.commit.assert_not_awaited()


@skipUnless(os.getenv("TEST_INCIDENT_DATABASE_URL"), "Set TEST_INCIDENT_DATABASE_URL to run PostgreSQL integration tests")
class IncidentDatabaseTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        # Use a new isolated schema for each test so real stored incidents are
        # never changed by the integration tests.
        self.connection = await AsyncConnection.connect(
            os.environ["TEST_INCIDENT_DATABASE_URL"], autocommit=True
        )
        self.schema_name = f"test_incidents_{uuid4().hex}"
        self.addAsyncCleanup(self.clean_test_schema)
        await self.connection.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema_name))
        )
        await self.connection.execute(
            sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema_name))
        )
        await apply_migrations(self.connection)

    async def clean_test_schema(self) -> None:
        try:
            await self.connection.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema_name))
            )
        finally:
            await self.connection.close()

    async def test_firing_resolved_and_duplicate_preserve_investigation_fields(self) -> None:
        firing = make_event("firing")
        resolved = make_event("resolved")

        await persist_alert_event(self.connection, firing, "incident.alerts.v1", 1, 0)
        await self.connection.execute(
            """
            UPDATE incidents SET root_cause = %s, recommended_fix = %s, applied_fix = %s,
                investigation_status = 'completed' WHERE incident_key = %s
            """,
            ("Injected payment failure", "Disable failure flag", "Flag disabled", firing.incident_key),
        )
        await persist_alert_event(self.connection, resolved, "incident.alerts.v1", 1, 1)
        await persist_alert_event(self.connection, firing, "incident.alerts.v1", 1, 2)
        await persist_alert_event(self.connection, resolved, "incident.alerts.v1", 1, 3)

        # Reapplying an already recorded migration must also be safe.
        await apply_migrations(self.connection)

        cursor = await self.connection.execute(
            """
            SELECT incident_key, alert_status, resolved_at, root_cause,
                recommended_fix, applied_fix, investigation_status FROM incidents
            """
        )
        self.assertEqual(
            await cursor.fetchall(),
            [(
                firing.incident_key, "resolved", datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
                "Injected payment failure", "Disable failure flag", "Flag disabled", "completed",
            )],
        )

        cursor = await self.connection.execute(
            "SELECT alert_status, kafka_offset, payload FROM incident_alert_events ORDER BY kafka_offset"
        )
        rows = await cursor.fetchall()
        self.assertEqual([(row[0], row[1]) for row in rows], [("firing", 0), ("resolved", 1)])
        self.assertEqual(rows[0][2], firing.model_dump(mode="json"))
        self.assertEqual(rows[1][2], resolved.model_dump(mode="json"))

    async def test_new_occurrence_creates_distinct_incident(self) -> None:
        first = make_event("firing")
        second = make_event("firing", "2026-12-20T11:00:00Z")
        await persist_alert_event(self.connection, first, "incident.alerts.v1", 1, 0)
        await persist_alert_event(self.connection, second, "incident.alerts.v1", 1, 1)
        cursor = await self.connection.execute("SELECT incident_key FROM incidents")
        self.assertEqual({row[0] for row in await cursor.fetchall()}, {first.incident_key, second.incident_key})

    async def test_failed_history_insert_rolls_back_incident(self) -> None:
        firing = make_event("firing")
        # Deliberately violate the history table constraint to verify that a
        # partial database failure cannot leave a standalone incident row.
        with self.assertRaises(NotNullViolation):
            await persist_alert_event(self.connection, firing, None, 1, 0)
        cursor = await self.connection.execute("SELECT count(*) FROM incidents")
        self.assertEqual(await cursor.fetchone(), (0,))
