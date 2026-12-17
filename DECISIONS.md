# Design Decisions

Stack: Python 3.12, FastAPI (sync endpoints), PostgreSQL 16, Redis 7,
SQLAlchemy 2.0 + psycopg, Alembic, Pydantic v2, pytest, Docker Compose.
Deliberately boring choices: every piece is mainstream, well understood, and
small enough to defend line by line. Synchronous Python throughout — the
workload is a handful of concurrent requests and workers, and sync code with
explicit transactions is easier to reason about (and to review) than asyncio.

## 1. Job Pickup Strategy

### Approach chosen

**PostgreSQL is the single source of truth; Redis is only a dispatch
mechanism.** Jobs are inserted as rows; a background *publisher* copies
PENDING rows into one Redis sorted set (`ZADD NX`, so republication is
harmless); workers block on `BZPOPMAX`.

Popping a member does **not** grant ownership. The worker then *claims* the
job in one short PostgreSQL transaction: row lock, then a **fresh database
clock reading taken after the lock is held**, then guards (status is
`pending`, the member's `ready_sequence` matches the row, the job is due, the
attempt budget is not exhausted). Two workers can hold members for the same
job (e.g. after republication) — only one wins the row; the loser's guard
returns nothing and it moves on. Every queue entry carries the job's current
`ready_sequence`, reallocated on every transition into PENDING, so stale
members self-reject at the claim.

### Why

Blocking pop gives event-driven pickup without polling the database, and the
sorted set provides the required priority ordering. Keeping all authority in
PostgreSQL means the claim — not the queue — decides ownership, so duplicate
or stale queue entries are harmless by construction. Because Redis holds no
authoritative state, it runs with persistence disabled, and if it loses
everything the publisher simply rebuilds the ready set from PENDING rows.

### Trade-offs

The publisher is one more moving part and dispatch latency becomes "a
publisher tick", a target rather than a guarantee — accepted in exchange for
never writing to two stores in one request path (the API touches only
PostgreSQL, so there is no dual-write consistency problem to solve).

*Alternative considered:* a transactional outbox table instead of the
reconciling publisher. An outbox records durable publication *intent* in the
same transaction as the job insert — but it does not inherently make
publication exactly-once; duplicate delivery remains possible either way. Our
consumers re-validate every claim against the database anyway, so duplicate
publication is already harmless — the reconciler achieves the same safety
with one less table, plus the rebuild-from-truth property for free.

## 2. Worker Crash Recovery

### Approach chosen

Ownership is a **hard lease**: the claim stores a worker id, a unique lease
token, and an expiry. A renewal thread inside the worker extends the expiry on
its own database session; every worker write (progress, completion, failure)
is a guarded compare-and-set requiring `status = processing`, the caller's
token, and an **unexpired** lease — checked against a fresh database clock
after the row lock, never against worker-local time.

### Why

The lease token makes ownership *verifiable in the data* rather than assumed
by the process: after any crash, restart, or network partition, exactly one
token is valid and every write proves it holds it. Using only the database
clock removes clock-skew arguments entirely, and routing crash recovery
through the same failure transition as handler errors means there is one
retry/budget code path to test instead of two.

### What happens if a worker crashes mid-job

Renewals stop and the lease expires. The *reaper* finds the expired lease,
closes the open attempt as `worker_lost`, and reschedules the job with
backoff while the attempt budget allows (`failed` after). The boundary is
strict and complementary — workers may write while `lease_expires_at > now`,
recovery acts once `lease_expires_at <= now` — so no instant exists where
both sides may act. Another worker then claims the job with a **new token**;
if the "dead" worker was actually alive-but-slow, its late writes hit zero
rows and it stops (fencing). The runtime budget (default 300 s per attempt)
is enforced by the renewal thread; late *failure* reporting is allowed, but a
late *success* is rejected and recorded as a timeout.

**Semantics, stated precisely:** execution is **at-least-once within a
bounded attempt budget** — and successful execution is not guaranteed: a job
that exhausts its budget ends as `failed`. Duplicate computation is possible
(a fenced worker may keep computing until it notices); fencing prevents stale
*state writes*, not duplicate *execution*; each accepted attempt has at most
one committed outcome. Exactly-once execution is not guaranteed and not
claimed. Recovery timing (lease expiry + reaper interval + backoff +
promotion + publication) is a target, not a guarantee.

## 3. Priority Queue Implementation

### Approach chosen

One Redis sorted set. The **score is the priority** (1–10, default 5), so
`BZPOPMAX` always yields the highest-priority ready job. Ties are broken FIFO
by encoding an **inverted, zero-padded `ready_sequence`** into the member
string (`{2^63-1 - seq:019d}:{job_id}`): among equal scores Redis pops the
lexicographically largest member, and a lower sequence inverts to a larger
string — oldest first, verified end-to-end. Scheduled jobs don't touch Redis
at all: they wait in PostgreSQL as `scheduled` rows, and the *scheduler*
promotes them to `pending` (with a fresh sequence) when their time arrives by
the database clock.

### Why

One structure carries both orderings — priority by score, FIFO by member —
with a single atomic blocking pop; no second index, no delayed-queue
machinery, and the same member doubles as the claim's staleness check. Limits,
stated honestly: FIFO holds among *currently published, eligible* jobs of
equal priority; there is no preemption and no starvation prevention — a
sustained stream of priority-10 jobs will starve priority-1 jobs. Priority
aging is a deliberate non-feature at this scale.

## 4. Retry Backoff Strategy

### Approach chosen

Exponential backoff implemented purely in PostgreSQL: a failed attempt
reschedules the job (`scheduled` + `scheduled_at`), reusing the
scheduled-jobs mechanism — no delayed-queue machinery in Redis. Failure
classes: handler errors marked *permanent* (e.g. a payload that can never
succeed) fail immediately without consuming retries; retryable errors,
timeouts, and `worker_lost` recoveries all follow the backoff budget.
Unexpected exceptions are treated as retryable — a bounded number of wasted
attempts beats permanently failing a job on a transient bug. A **manual
retry** (`POST /api/v1/jobs/{id}/retry`, allowed 3 times) starts a fresh
cycle: attempt counter, progress, error, result and timestamps reset, a new
queue entry issued — while the job id and the complete attempt history are
preserved.

### Timing

- Attempt 1 runs as soon as a worker picks the job up.
- Retry delays follow `30s × 4^(n-1)`: **30 s** after the first failed
  attempt, **120 s** after the second.
- After **3** failed attempts (configurable, persisted per job) the job is
  `failed`.
- Worst case with manual retries: 3 automatic attempts × (1 + 3 retries) =
  12 attempts per job, all visible in `job_attempts`.
- A crashed worker adds its lease expiry and the reaper interval before the
  backoff starts; all such delays are targets, not guarantees.

## 5. One Thing I Would Do Differently With More Time

**Subprocess isolation for job handlers.** Handlers currently run in the
worker's main thread. Python threads cannot be killed, so the 300-second
runtime budget is enforced *around* the handler (the renewal thread records a
timeout and the worker process exits, letting Compose restart it) rather than
*on* it — a stuck handler costs us a worker restart, and a handler that
blocks the GIL could delay its own lease renewals. Running each attempt in a
child process would give a real kill switch (`SIGKILL` on deadline), per-type
timeouts, and crash containment without restarting the worker loop. It costs
process-spawn overhead, result marshalling, and a second IPC surface to test
— the right trade for production, more machinery than a take-home needs.

## Known Limitations

- **At-least-once:** duplicate execution is possible by design. The
  simulated handlers have no real external side effects (nothing is actually
  sent or written — e.g. the email handler just returns a random mock message
  id), so duplicates are visible only as extra attempts; real handlers would
  need idempotent operations or deduplication on their side.
- All loop intervals and recovery times are **targets, not guarantees**.
- Maintenance scans take the first N candidates in order; a batch made
  entirely of locked/corrupted rows would delay later candidates (observed
  only via error logs). Starvation is unlikely, not impossible.
- A job with inconsistent attempt history is skipped by the reaper every tick
  (logged each time) and needs operator attention.
- Offset pagination can drift under concurrent inserts; ordering is stable
  (`created_at DESC, id DESC`) but pages are not snapshots.
- No authentication — the API trusts its network (localhost-only port
  binding by default).
- Job submission is not capacity-limited; the API concurrency limit (100)
  bounds concurrent requests, not total queue growth.

## Future Enhancements

Deliberately documented instead of implemented:

- API-key authentication, per-client rate limiting, and a global active-job
  capacity limit.
- Cursor-based pagination (replacing offset drift).
- Transactional outbox, if durable publication tracking is ever needed in its
  own right.
- Fairer maintenance scanning (rotating cursor) against pathological batches.
- Backoff jitter and priority aging.
- Per-job-type timeouts and the subprocess isolation described above.
- Redis AOF persistence and a worker-availability registry (liveness
  dashboard); Prometheus-style metrics.
- A dead-letter queue beyond `failed`-with-history; an attempt-history API
  endpoint; multi-value list filters.
