# Job Queue Service

A distributed background job processing system: a FastAPI service accepts job
submissions, PostgreSQL stores all job state, Redis dispatches ready jobs, and
separate worker processes claim and execute them with lease-based ownership,
retries with exponential backoff, priorities, scheduled execution, and
idempotent submission.

> **Status: work in progress.** The sections below are completed together with
> the implementation.

## How to run

_TBD — one `docker compose up` command._

## How to run the tests

_TBD._

## Submitting a test job (example)

_TBD — curl examples._

## Architecture overview

_TBD — component diagram and a job lifecycle walkthrough._
