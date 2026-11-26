# Webhook DLQ Proxy

Zero-dependency SQLite-backed webhook proxy with exponential retry backoff and a Dead-Letter Queue (DLQ) replay API. Built for developers who need reliable webhook delivery without standing up Redis, Kafka, or RabbitMQ.

## Quick Start

- Install dependencies: `pip install -r requirements.txt`
- Run the server: `uvicorn src.app:app --reload`

## Endpoints

- `POST /ingest` — Queues an incoming JSON payload with an `X-Target-Url` header.
- `GET /dlq` — Lists all events that exhausted `MAX_RETRIES`.
- `POST /dlq/{event_id}/replay` — Resets the attempt counter and re-queues a failed event.
