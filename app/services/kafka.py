import asyncio
import logging

from aiokafka import AIOKafkaProducer

from app.schemas.alert_event import AlertEvent


logger = logging.getLogger(__name__)


class KafkaAlertPublisher:
    """Publish normalized alerts to the configured Kafka topic."""

    def __init__(
        self, bootstrap_servers: str, topic: str, delivery_timeout_seconds: float
    ) -> None:
        self.topic = topic
        self.delivery_timeout_seconds = delivery_timeout_seconds

        # A single producer is shared by the API for its entire lifetime. Kafka
        # acknowledges each message after every available replica has accepted it.
        # Producer idempotence avoids duplicate writes from its internal retries.
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            enable_idempotence=True,
        )

    async def start(self) -> None:
        """Connect to Kafka when FastAPI starts."""
        await self._producer.start()
        logger.info("Kafka alert publisher connected, topic=%s", self.topic)

    async def stop(self) -> None:
        """Flush pending messages and close the producer during shutdown."""
        await self._producer.stop()

    async def publish(self, events: list[AlertEvent]) -> None:
        """Wait for Kafka to acknowledge every alert in the notification."""

        # Bound the webhook's wait time even if the broker becomes unreachable.
        # Idempotent Kafka sends may continue retrying internally after a timeout.
        # Stable event IDs allow consumers to recognize a subsequent retry.
        async with asyncio.timeout(self.delivery_timeout_seconds):
            for event in events:
                # Kafka uses the key to choose a partition. Firing and resolved
                # events for the same incident go to the same partition, allowing
                # one consumer to read those records in their publication order.
                metadata = await self._producer.send_and_wait(
                    self.topic,
                    key=str(event.incident_key).encode("utf-8"),
                    value=event.model_dump_json(by_alias=False).encode("utf-8"),
                )

                # Record the location of the stored event for operational checks.
                logger.info(
                    "Published alert to Kafka, event_id=%s, topic=%s, partition=%d, offset=%d",
                    event.event_id,
                    metadata.topic,
                    metadata.partition,
                    metadata.offset,
                )
