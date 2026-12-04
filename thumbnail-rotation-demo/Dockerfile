FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Pillow ships manylinux wheels; no system build toolchain required.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY web /app/web

# Data dir is provided by compose volumes (collector.db + thumbnails + worker state).
RUN mkdir -p /data

EXPOSE 8000

# Default command runs the collector; the worker service overrides this.
CMD ["uvicorn", "app.collector:app", "--host", "0.0.0.0", "--port", "8000"]
