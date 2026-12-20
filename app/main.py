import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.routers import webhooks
from app.services.kafka import KafkaAlertPublisher

# Enable application-level information logs so we can see webhook receipts
# in the local terminal and in Docker logs.
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Connect the shared Kafka producer at startup and close it at shutdown."""

    # Local Python development uses the Kafka broker's published host port.
    # Docker supplies the internal broker address through an environment variable.
    publisher = KafkaAlertPublisher(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_ALERT_TOPIC", "incident.alerts.v1"),
        delivery_timeout_seconds=float(os.getenv("KAFKA_PUBLISH_TIMEOUT_SECONDS", "10")),
    )

    try:
        # Wait for the broker before accepting webhook requests. Store the
        # producer on the application so every request can reuse its connection.
        await publisher.start()
        app.state.alert_publisher = publisher
        yield
    finally:
        # Do not let a broker outage block the application's shutdown forever.
        try:
            await asyncio.wait_for(publisher.stop(), timeout=10)
        except TimeoutError:
            logger.warning("Kafka producer shutdown exceeded the timeout")


app = FastAPI(
    title="AI-powered Incident Remediation Platform",
    version="0.1.0",
    lifespan=lifespan,
)

# Register the webhook router so external monitoring systems can send alerts to the API.
app.include_router(webhooks.router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "AI-powered Incident Remediation Platform API"}


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
