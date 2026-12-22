FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    TZ=UTC

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-runtime.lock /app/requirements-runtime.lock
RUN pip install --no-cache-dir -r /app/requirements-runtime.lock

COPY . /app

EXPOSE 8000

CMD ["sh", "-c", "alembic upgrade head && python cli.py bootstrap && python cli.py serve --host 0.0.0.0 --port 8000"]
