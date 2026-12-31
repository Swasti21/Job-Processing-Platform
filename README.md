# Distributed Job Processing Platform

Asynchronous document processing: upload a batch → Kafka → scalable workers → PostgreSQL, with retries, a dead-letter queue, live WebSocket progress and an accuracy check. See **PLAN.md** for the design, schema and flow.

## Run it (Docker)

```bash
docker compose up --build            # postgres, kafka, api, 2 workers
# open http://localhost:8000         (UI)   and   http://localhost:8000/docs   (API)
```

Click **Run 5,000 synthetic docs** in the UI, or from a terminal:

```bash
pip install httpx && python scripts/load_test.py --count 5000
```

Scale workers (6 partitions → up to 6 useful consumers):

```bash
docker compose up -d --scale worker=4
```

Failure drills:

```bash
docker compose kill worker           # jobs pause; nothing is lost
docker compose up -d worker          # they resume and the batch finishes
docker compose logs -f worker        # watch claims, retries
```

The compose file turns on demo knobs (`PROCESSING_DELAY_MS=100`, `FAILURE_RATE=0.03`) so progress is visible and retries actually happen. Set both to `0` for raw speed.

## Run without Kafka (fallback)

```bash
docker compose up -d postgres
pip install -r requirements.txt
DATABASE_URL=postgresql+asyncpg://jobs:jobs@localhost:5432/jobs BUS=local uvicorn app.api:app --reload
```

`BUS=local` runs the workers inside the API process on an in-memory queue. Same database, same state machine, same retries.

## Tests and accuracy

```bash
pip install -r requirements-dev.txt
docker compose up -d postgres
docker compose exec postgres createdb -U jobs jobs_test
TEST_DATABASE_URL=postgresql+asyncpg://jobs:jobs@localhost:5432/jobs_test pytest
python scripts/evaluate.py -v        # no database needed
```

## Layout

```
app/api.py         FastAPI routes + WebSocket          app/processing.py  job state machine (claim/complete/retry/fail)
app/worker.py      Kafka consumer loop                 app/bus.py         Kafka + in-memory publishers, topic creation
app/extraction.py  regex field extraction              app/progress.py    LISTEN/NOTIFY → WebSocket hub
app/synthetic.py   labelled test-doc generator         app/local.py       no-Kafka worker runner
app/evaluation.py  accuracy scoring                    app/models.py      SQLAlchemy tables (db/schema.sql is generated)
```

## What was verified, and what was not

Verified (in a sandbox with a real PostgreSQL 16, no Docker or Kafka available there):
- 23 tests pass: extraction, state machine, retries, DLQ, duplicate delivery, concurrent claims, lease reclaim, NOTIFY, every API route.
- A 5,000-document batch ran end to end through the API with the in-memory bus (`BUS=local`), progress streamed over a real WebSocket, and ~150 injected transient failures all recovered through retries.
- aiokafka call signatures were checked against the installed library.

Verified with Docker Compose and real Kafka (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):
- **Docker Compose stack**: `postgres:16-alpine`, `apache/kafka:3.8.0` (single-node KRaft), `api`, and scaled `worker` containers ran via Compose (`name: job-platform`, `BUS=kafka`, `KAFKA_BOOTSTRAP=kafka:9092`, `TOPIC_PARTITIONS=6`, `WORKER_CONCURRENCY=16`, `PROCESSING_DELAY_MS=0`, `FAILURE_RATE=0`). Baseline container metrics are captured in `stats_2_workers.txt` and `stats_4_workers.txt`.
- **Real Kafka load tests** (`scripts/load_test.py --count 5000`, `corrupt_rate=0.02`, 5,000 synthetic docs through `api` → Kafka → workers → PostgreSQL):
  - Baseline (before the `_count_and_notify` fix): 2 workers finished in 136.0 s (37 docs/sec; 4,895 completed, 105 failed); 4 workers finished in 98.9 s (51 docs/sec; 4,906 completed, 94 failed).
  - Post-fix: 2 workers finished in 48.5 s (103 docs/sec; 4,912 completed, 88 failed); 4 workers finished in 50.8 s (98 docs/sec; 4,905 completed, 95 failed).
  - Corrupt documents raised `PermanentError` and bypassed retries to `documents.dlq`.
- **Health check and UI flow**: in the running Compose stack, `GET /health` returned `{"status":"ok","bus":"kafka"}`, `aiokafka` workers joined consumer group `doc-workers` across the 6 partitions for `documents.submitted` and `documents.retry`, and a 3-file `.txt` upload completed end to end in the UI (`static/index.html`) with results downloaded.

**Still not verified:**
- The Kafka retry path (`documents.retry`) under transient failures: the benchmark runs used `FAILURE_RATE=0`, so zero messages were queued for retry.
- Failure drills (`docker compose kill worker` / restart) and lease reclaim over real Kafka redelivery.
- Post-fix `docker stats` logs were not saved to the repo (`stats_2_workers.txt` and `stats_4_workers.txt` only cover the baseline runs), and the Docker daemon was stopped during this audit so the Compose stack could not be re-run here. If Kafka misbehaves, check `docker compose logs kafka`, and use the `BUS=local` fallback above to keep working.

## Before you put numbers on your resume

- `scripts/evaluate.py` scores 40 **synthetic** cases at about 99% field accuracy. That is not a real-world number: the documents come from this project's own generator, and the only misses are the OCR typos the generator injects on purpose.
- Get your own figure: put 30–40 real or realistic invoices in a folder with a `labels.json` (format in the script's docstring) and run `python scripts/evaluate.py --dir yourfolder`. Quote exactly what it prints.
- The same goes for throughput: quote what `scripts/load_test.py` reports on your machine with Kafka running.

## Known limitations

- A job whose worker dies mid-processing stays `PROCESSING`. It is recovered only if Kafka redelivers its message after the 30 s lease has expired; if the redelivery comes sooner, the job is skipped and stays stuck (a sweeper that re-queues stale jobs is the fix, see PLAN.md). The lease is `PROCESSING_LEASE_SECONDS`.
- Publishing to Kafka happens after the DB commit; if the API dies in between, use `POST /api/batches/{id}/requeue`.
- Dates like `03/04/2026` are read as DD/MM/YYYY.
