FROM python:3.13-slim AS base

WORKDIR /app

# Install deps first (layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY broker.py worker.py ./

# Run as non-root
RUN useradd -m appuser && chown -R appuser:appuser /app
USER appuser

# Dramatiq worker entrypoint
CMD ["dramatiq", "worker"]
