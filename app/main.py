import logging

from fastapi import FastAPI

from app.routers import webhooks

# Enable application-level information logs so we can see webhook receipts
# in the local terminal and in Docker logs.
logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="AI-powered Incident Remediation Platform",
    version="0.1.0",
)

# Register the webhook router so external monitoring systems can send alerts to the API.
app.include_router(webhooks.router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "AI-powered Incident Remediation Platform API"}


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
