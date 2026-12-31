# Distributed Job Processing Platform

Asynchronous invoice processing built with FastAPI, Apache Kafka, PostgreSQL and Docker Compose. Upload a batch, process it across scalable workers, and track progress live.

## Features
- Kafka consumer-group workers over 6 partitions
- Retries with exponential back-off and a dead-letter queue
- At-least-once delivery with idempotent state transitions
- Live progress over WebSockets using PostgreSQL LISTEN/NOTIFY
- Field extraction with accuracy evaluation on labelled data

## Architecture
Client → FastAPI → Kafka → Workers → PostgreSQL → WebSocket updates

See [docs/DESIGN.md](docs/DESIGN.md) for the flow, schema and API.

## Quick start
```bash
docker compose up --build
```
UI: http://localhost:8000 · API docs: http://localhost:8000/docs

Scale workers:
```bash
docker compose up -d --scale worker=4
```

Load test:
```bash
pip install httpx
python scripts/load_test.py --count 5000
```

## Performance
5,000 synthetic documents, single-node Kafka, 16 concurrent jobs per worker:

| Workers | Before optimisation | After optimisation |
|---|---|---|
| 2 | 37 docs/sec | 103 docs/sec |
| 4 | 51 docs/sec | 98 docs/sec |

The main bottleneck was row-lock contention on the batch counter. Reducing it to a single atomic update raised throughput. After the fix, 4 workers did not outperform 2. Details: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Run without Kafka
```bash
docker compose up -d postgres
pip install -r requirements.txt
DATABASE_URL=postgresql+asyncpg://jobs:jobs@localhost:5433/jobs BUS=local uvicorn app.api:app --reload
```

## Tests and evaluation
```bash
pip install -r requirements-dev.txt
docker compose up -d postgres
docker compose exec postgres createdb -U jobs jobs_test
TEST_DATABASE_URL=postgresql+asyncpg://jobs:jobs@localhost:5433/jobs_test pytest
python scripts/evaluate.py -v
```
Accuracy is measured on synthetic data.

## Known limitations
- Kafka retry and worker-crash recovery have not been tested against a live broker.
- A job can remain in PROCESSING if its worker crashes and the message is redelivered before the lease expires.
- If the API fails between the database commit and Kafka publish, the batch must be requeued.
- No authentication.
