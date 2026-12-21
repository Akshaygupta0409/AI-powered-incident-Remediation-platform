import asyncio
import logging
import os
import signal

from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord, TopicPartition
from psycopg import AsyncConnection

from app.db.incidents import persist_alert_event
from app.db.migrations import apply_migrations
from app.schemas.alert_event import AlertEvent


logger = logging.getLogger(__name__)


async def process_record(
    consumer: AIOKafkaConsumer, connection: AsyncConnection, record: ConsumerRecord
) -> None:
    """Validate one Kafka record, persist it, then acknowledge its offset."""

    event = AlertEvent.model_validate_json(record.value)

    # The database transaction must finish before Kafka is told that this record
    # was processed. If the worker fails between these two operations, Kafka can
    # deliver the record again and the database's stable keys prevent duplicates.
    await persist_alert_event(
        connection, event, record.topic, record.partition, record.offset
    )
    await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})

    logger.info(
        "Persisted alert, incident_key=%s, status=%s, partition=%d, offset=%d",
        event.incident_key,
        event.alert.status,
        record.partition,
        record.offset,
    )


async def consume_incidents() -> None:
    """Run the incident persistence worker independently of the FastAPI server."""

    # The Docker environment supplies standard PostgreSQL connection variables.
    # A connection URL can also be supplied for another database deployment.
    connection = await AsyncConnection.connect(
        os.getenv("INCIDENT_DATABASE_URL", ""), autocommit=True, connect_timeout=10
    )

    try:
        await apply_migrations(connection)

        topic = os.getenv("KAFKA_ALERT_TOPIC", "incident.alerts.v1")
        group_id = os.getenv("KAFKA_INCIDENT_CONSUMER_GROUP", "incident-persistence-v1")

        # A new consumer group starts with the earliest retained alerts. A
        # restarted worker resumes from its last successfully committed offset.
        # Automatic commits are disabled because they could acknowledge a record
        # before PostgreSQL has completed its transaction.
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )

        try:
            await consumer.start()
            logger.info("Incident consumer started, topic=%s, group=%s", topic, group_id)

            # Processing sequentially preserves the order of events in each
            # assigned partition. An unhandled processing or database error
            # stops the worker with the failed offset uncommitted. Docker then
            # restarts it so it can retry from the saved consumer position.
            async for record in consumer:
                await process_record(consumer, connection, record)
        finally:
            await consumer.stop()
    finally:
        await connection.close()


async def main() -> None:
    """Allow Docker to stop the worker cleanly between alert events."""

    logging.basicConfig(level=logging.INFO)
    task = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await consume_incidents()
    except asyncio.CancelledError:
        logger.info("Incident consumer stopped")


if __name__ == "__main__":
    asyncio.run(main())
