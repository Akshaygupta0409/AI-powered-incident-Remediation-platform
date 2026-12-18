from fastapi import FastAPI

app = FastAPI(
    title="AI-powered Incident Remediation Platform",
    version="0.1.0",
)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "AI-powered Incident Remediation Platform API"}


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
