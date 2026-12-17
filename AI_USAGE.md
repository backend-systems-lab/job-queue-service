# AI Tool Usage

## Tools I Used

- **Claude (Claude Code, CLI)** — design drafts, implementation, and tests,
  working step by step on my Linux workstation.
- **ChatGPT** — independent design and code review of the system design and
  of every implementation step's code; design proposals and implementation
  reports were shared between both assistants.

The process was built around independent review: I prepared a system design
with one assistant, had the other review it decision by decision, and merged
the results before any code existed. Implementation then went in small steps;
each step produced a review package (full sources + test results) for
independent review, and nothing was committed before the findings were
addressed. I reviewed and approved every architectural decision and every
step myself.

## What Helped Most

1. **Design-space exploration with failure scenarios.** Comparing queue
   designs (Redis sorted set vs. streams vs. database-only polling), lease
   models (hard vs. soft), and publication strategies (reconciler vs.
   transactional outbox) — each with concrete failure scenarios ("worker dies
   between pop and claim", "publisher reinserts before the claim commits",
   "commit outcome unknown mid-claim"). This surfaced edge cases I would
   otherwise have met in production, and the trade-off arguments in
   DECISIONS.md come from that debate.

2. **Test construction at the concurrency layer.** The multi-threaded claim
   contention test, the fencing matrix (wrong token / expired lease / zombie
   worker), the deterministic fail→fail→success retry test, and the real
   container-kill E2E test were largely AI-written — thorough in a way that is
   time-expensive to do by hand in 48 hours, and they caught real bugs before
   review (see below).

## What I Had to Fix

1. **Concurrency: database clock read *inside* a guarded UPDATE.** The first
   claim design was a single `UPDATE ... WHERE status='pending' AND ... AND
   scheduled_at <= clock_timestamp()`, on the assumption that the time
   predicate would effectively be evaluated after the row lock was acquired.
   The reviewing assistant rejected this: predicate evaluation order relative
   to lock acquisition is not something to build a correctness argument on.
   The fix became a rule applied everywhere: **explicit `SELECT ... FOR
   UPDATE`, then a fresh `clock_timestamp()` reading, then the guarded
   write** — three steps whose order is guaranteed because the code performs
   them sequentially, not an optimizer's implementation detail.

2. **Thread-unsafe lazy engine initialization.** The generated database module
   created the SQLAlchemy engine lazily with a bare `if _engine is None:
   _engine = create_engine(...)`. The reviewer demonstrated with an
   eight-thread simulation that concurrent first access creates multiple
   engines (and connection pools). Fixed with double-checked locking around
   the initialization, plus a regression test that releases eight threads
   through a barrier into first access and asserts exactly one engine is
   created — a test that still guards the fix today.

## What AI Struggled With

- **Trusting leftover environment state.** Twice, tests "passed" only because
  a previous run had left state behind (an already-migrated test database; a
  Redis test container another suite had started). Clean reruns exposed both.
  The lesson became process: fresh infrastructure for every verification run.
- **Overclaiming guarantees.** Early drafts said "exactly-once state
  recording" and "starvation is impossible"; review reduced both to what the
  mechanisms actually provide (at-least-once execution with fenced writes;
  starvation unlikely, not impossible). Documentation wording needed the same
  careful review as code.
- **Quietly drifting from decisions.** Dependency versions got upgraded past
  the agreed majors during scaffolding and had to be reverted; a global
  `time.sleep` monkeypatch in tests silently neutered every delay in the
  process and masked a failing test (a 0.18 s runtime for a test with a 2.5 s
  sleep gave it away).
- **Subtle test-environment blind spots.** Hardcoded backoff values that
  failed under the compressed test timers; a simulation helper that aged a
  database row but not the in-memory copy a thread was watching.

The findings above were caught by the independent review loop or by running
the tests against real infrastructure, and were corrected before the relevant
step was committed. That, more than code generation, is where the
two-assistant setup paid off: each assistant repeatedly caught issues the
other had missed.
