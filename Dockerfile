# Use the same Python version as our local development environment.
FROM python:3.14-slim

# Keep the application in one directory and make logs available immediately.
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# Install dependencies before copying the code so Docker can cache this layer.
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY app ./app

# Run the API as a non-root user inside the container.
USER 10001
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
