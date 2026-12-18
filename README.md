# Job Queue Service

A distributed background job processing system: a FastAPI service accepts job
submissions, PostgreSQL stores all job state, Redis dispatches ready jobs, and
separate worker processes claim and execute them with lease-based ownership,
automatic retries with exponential backoff, priorities, scheduled execution,
and idempotent submission.

## How to run

Requirements: Docker with the Compose plugin. No local Python needed.

```bash
docker compose up -d --build
```

This builds the image and starts PostgreSQL, Redis, a migration job
(Alembic), the API on `http://localhost:8000`, three workers, and one
background maintenance service. If port 8000 is taken on your machine:

```bash
API_PORT=18000 docker compose up -d --build
```

Interactive API documentation (Swagger UI): `http://localhost:8000/docs`.

Configuration is environment-based with working defaults — see
[.env.example](.env.example) for every variable and its meaning. Note how
values reach containers: each service's `environment:` block in
[docker-compose.yml](docker-compose.yml) passes specific variables; a local
`.env` file is read by Compose only to substitute `${VAR}` references in the
compose file itself (such as `API_PORT`) and is **not** forwarded wholesale
into containers. To override an application setting (say `MAX_ATTEMPTS`), add
it to the relevant service's `environment:` block.

## How to run the tests

```bash
# Unit + integration tests (runs against dedicated, isolated test containers;
# the application's database and Redis are never touched):
docker compose run --rm test

# Unit tests only, on the host (no infrastructure needed):
pip install -r requirements-dev.txt && pytest tests
```

End-to-end tests run on the host and drive real containers (including a real
worker crash via `docker kill`). They need Docker, the dev requirements, and a
free port 18100 (`E2E_API_PORT` overrides). Do not run them at the same time
as `docker compose run --rm test` — both use the isolated test stores.

```bash
RUN_E2E=1 pytest tests/e2e -v
```

Current results: 80 unit + 100 integration tests (`docker compose run --rm
test` → 180 passed), 5 end-to-end tests (5 passed).

## Submitting a test job (examples)

Submit an email job and capture its id (the response is `202 Accepted` with
the job resource and a `Location` header). The capture one-liner needs a local
Python 3 — alternatively, copy the `job_id` from the response by hand:

```bash
JOB_ID=$(curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type": "email",
       "payload": {"to": "user@example.com", "subject": "Hello", "body": "Hi there"},
       "priority": 8}' \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["job_id"])')
```

Check its status (poll a few times — the simulated work takes 1–3 s):

```bash
curl -s "http://localhost:8000/api/v1/jobs/$JOB_ID"
```

Scheduled job — `scheduled_at` must be in the future (a past or omitted time
runs as soon as a worker is free); the command below computes a time one hour
ahead (GNU `date`; on macOS use `date -u -v+1H ...`). Shown with an
idempotency key (resubmitting the same key returns the original job with
`200`, creating nothing):

```bash
SCHEDULED_AT=$(date -u -d '+1 hour' +%Y-%m-%dT%H:%M:%S+00:00)
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type": "report",
       "payload": {"report_name": "monthly-sales", "parameters": {"month": "2026-12"}},
       "scheduled_at": "'"$SCHEDULED_AT"'",
       "idempotency_key": "monthly-sales-2026-12"}'
```

Batch job with progress reporting:

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type": "batch", "payload": {"items": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]}}'
```

List, filter, paginate (newest first):

```bash
curl -s 'http://localhost:8000/api/v1/jobs?status=completed&type=email&limit=10&offset=0'
```

Cancel and manual retry — use the id of a **pending or scheduled** job for
cancel (idempotent: repeating returns `200` again) and the id of a **failed**
job for retry (allowed up to 3 times; resets the attempt budget, preserves the
full attempt history; any other state returns `409`):

```bash
curl -s -X POST "http://localhost:8000/api/v1/jobs/$PENDING_JOB_ID/cancel"
curl -s -X POST "http://localhost:8000/api/v1/jobs/$FAILED_JOB_ID/retry"
```

Health and queue statistics:

```bash
curl -s http://localhost:8000/health
```

### API summary

| Method | Path                        | Purpose                                      |
|--------|-----------------------------|----------------------------------------------|
| POST   | `/api/v1/jobs`              | Submit a job (202; idempotent replay → 200)   |
| GET    | `/api/v1/jobs`              | List jobs; `status`/`type` filters, pagination |
| GET    | `/api/v1/jobs/{id}`         | Full job details incl. payload/result/error   |
| POST   | `/api/v1/jobs/{id}/cancel`  | Cancel a pending/scheduled job (idempotent)   |
| POST   | `/api/v1/jobs/{id}/retry`   | Manual retry of a failed job (max 3)          |
| GET    | `/health`                   | Dependency health + queue statistics          |

### Job types

| Type      | Payload fields                                        | Simulated behavior                     |
|-----------|-------------------------------------------------------|----------------------------------------|
| `email`   | `to`, `subject`, `body`                               | 1–3 s, returns a mock `message_id`     |
| `webhook` | `url` (validated, **never contacted**), optional `body` | 1–2 s, 80 % success / 20 % failure   |
| `report`  | `report_name`, optional `parameters`                  | 3–5 s, returns a mock `file_url`       |
| `batch`   | `items` (1–1000)                                      | per-item delay, progress updates, summary |

## Architecture overview

```
            ┌──────────┐   all state (source of truth)   ┌────────────┐
 client ───▶│   API    │────────────────────────────────▶│ PostgreSQL │
            │ FastAPI  │                                 │ jobs       │
            └──────────┘                                 │ attempts   │
                                                         │ logs       │
            ┌────────────────────┐    reads PENDING      └─────▲──────┘
            │ background service │◀──────────────────────────┐ │
            │  publisher         │── ZADD NX ──┐              │ │ claims,
            │  scheduler         │             ▼              │ │ leases,
            │  reaper            │       ┌───────────┐       │ │ results
            └────────────────────┘       │   Redis   │       │ │
                                         │ ready set │       │ │
            ┌──────────┐   BZPOPMAX      │  (ZSET)   │       │ │
            │ worker ×3│◀────────────────└───────────┘       │ │
            │          │─────────────────────────────────────┘ │
            └──────────┘                                       │
```

**PostgreSQL is the single source of truth** for all job state; **Redis is
disposable dispatch state** that the publisher can rebuild from PENDING rows
at any time (it runs with persistence off). Only the background publisher
adds members to Redis and only workers remove them. The API **never publishes
jobs to Redis**; its health endpoint only *reads* Redis — connectivity
(`PING`) and the ready-set size (`ZCARD`).

**Happy path:** the API validates and inserts the job (`pending`) in one
transaction; the publisher puts a member on the Redis sorted set (score =
priority, FIFO tie-break for equal priorities); a worker pops it and claims
the job in a short guarded transaction (row lock → fresh database clock →
status/sequence/budget checks) that sets a **lease** (owner token + expiry)
and opens an attempt record; the handler runs while a renewal thread keeps the
lease alive; completion is a guarded compare-and-set that stores the result
and closes the attempt atomically.

**Crash path:** if a worker dies, its lease stops being renewed and expires;
the reaper closes the attempt as `worker_lost` and reschedules the job with
backoff (or fails it when the attempt budget is spent); another worker claims
it with a **new lease token**, and any late write from the dead worker is
rejected because its token no longer matches (fencing). Execution is therefore
**at-least-once within a bounded attempt budget**: a job may run more than
once (fencing prevents stale *state writes*, not duplicate *execution*), each
attempt has at most one committed outcome, and successful execution is not
guaranteed — a job that exhausts its budget ends as `failed`, with its full
attempt history preserved.

### Components

| Component    | Role |
|--------------|------|
| `api`        | HTTP endpoints; validation; never publishes to Redis (health reads `PING`/`ZCARD` only) |
| `postgres`   | Source of truth: `jobs`, `job_attempts`, `job_logs` |
| `redis`      | Ready-job dispatch (one sorted set); ephemeral by design |
| `worker` ×3  | Claim → execute → complete/fail, lease renewal, graceful shutdown |
| `background` | Publisher (reconciles PENDING → Redis), scheduler (due jobs → PENDING), reaper (expired leases → recovery) |
| `migrate`    | Runs Alembic migrations; everything else starts after it succeeds |

All services write structured JSON logs to stdout (one JSON object per line —
`docker compose logs worker`); payload contents and credentials are never
logged by construction.

### Project structure

```
src/jobqueue/
  api.py          HTTP layer (validation, error envelope, body-size limits)
  schemas.py      Pydantic request/response + per-type payload schemas
  lifecycle.py    EVERY job state transition (claims, leases, fencing, retry)
  queue.py        Redis member codec, publish/pop
  worker.py       Worker process (renewal thread, timeout, exit policy)
  background.py   Publisher, scheduler, reaper (supervised threads)
  handlers/       email, webhook, report, batch (pure functions + registry)
  config.py       All configuration (env vars, validation)
  jsonlog.py      Structured JSON logging (stdlib; payloads never logged)
  models.py       SQLAlchemy models; constraints live in the database
migrations/       Alembic (hand-written initial migration)
tests/            unit/ (no infra), integration/ (isolated containers), e2e/
```

Design decisions, trade-offs, and known limitations: see
[DECISIONS.md](DECISIONS.md). AI tool usage: see [AI_USAGE.md](AI_USAGE.md).
