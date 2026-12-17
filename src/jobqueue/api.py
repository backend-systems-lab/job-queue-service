"""The API service: submit, get, list, cancel, manual retry, health.

Controllers stay thin: validate -> lifecycle.* -> HTTP mapping.  All error
responses use one envelope: {"error": {"code", "message", "details"}}.
Validation error details are sanitized — locations and messages only, never
the submitted values.
"""

import json
import uuid

import redis as redis_lib
from pydantic import ValidationError
from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import InterfaceError, OperationalError
from starlette.exceptions import HTTPException as StarletteHTTPException

from jobqueue import config, db, lifecycle, queue, schemas
from jobqueue.jsonlog import setup_logging
from jobqueue.models import JOB_STATUSES, JOB_TYPES

config.validate()  # fail-closed: an invalid configuration stops the service
logger = setup_logging("api", config.LOG_LEVEL)

# The request envelope (JSON syntax, field names) may add a little on top of
# the payload cap; beyond that the body is rejected before parsing.
BODY_LIMIT_BYTES = config.MAX_PAYLOAD_BYTES + 16 * 1024

_ERROR_CODES = {
    404: "not_found",
    409: "conflict",
    413: "payload_too_large",
    422: "validation_error",
    503: "service_unavailable",
}

# Fixed, safe validation messages by pydantic error type.  Pydantic's own msg
# (and sometimes loc) can embed user-supplied text, so nothing dynamic is ever
# echoed back; unknown types fall back to "invalid value".
_SAFE_MESSAGES = {
    "missing": "field required",
    "extra_forbidden": "unknown field",
    "string_type": "expected a string",
    "dict_type": "expected an object",
    "list_type": "expected a list",
    "int_type": "expected an integer",
    "int_parsing": "expected an integer",
    "string_too_short": "value too short",
    "string_too_long": "value too long",
    "string_pattern_mismatch": "value does not match the required pattern",
    "greater_than_equal": "value below the allowed minimum",
    "less_than_equal": "value above the allowed maximum",
    "too_short": "too few items",
    "too_long": "too many items",
    "uuid_parsing": "invalid UUID",
    "datetime_parsing": "invalid datetime",
    "datetime_type": "invalid datetime",
    "json_invalid": "invalid JSON",
    "value_error": "invalid value",
}


def _sanitize_errors(errors, loc_prefix: tuple = ()) -> list[dict]:
    # Error details safe to echo: known field names only, static messages.
    details = []
    for error in errors:
        loc = [str(part) for part in loc_prefix]
        for part in error["loc"]:
            if isinstance(part, int):
                loc.append(str(part))
            elif part in schemas.KNOWN_FIELD_NAMES:
                loc.append(part)
            else:
                loc.append("<unknown-field>")
        details.append({
            "loc": loc,
            "msg": _SAFE_MESSAGES.get(error["type"], "invalid value"),
            "type": error["type"],
        })
    return details


def _contains_nul(value) -> bool:
    """True if any string key/value anywhere in the structure holds an actual
    NUL character (\x00).  The valid literal six-character text "\\u0000"
    is NOT a NUL and passes."""
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, dict):
        return any(_contains_nul(k) or _contains_nul(v)
                   for k, v in value.items())
    if isinstance(value, list):
        return any(_contains_nul(item) for item in value)
    return False


def _error_response(status_code: int, message: str,
                    details=None) -> JSONResponse:
    code = _ERROR_CODES.get(status_code, "error")
    body = {"error": {"code": code, "message": message, "details": details}}
    return JSONResponse(status_code=status_code, content=body)


def body_size_limit(inner_app, max_bytes: int):
    """Pure ASGI wrapper: counts the bytes actually received and rejects the
    request once they exceed max_bytes — independent of Content-Length, which
    may be missing (chunked transfer) or lying."""

    async def limited_app(scope, receive, send):
        if scope["type"] != "http":
            await inner_app(scope, receive, send)
            return

        received = 0
        response_started = False

        async def counting_receive():
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > max_bytes:
                    # An HTTPException survives FastAPI's body-reading
                    # error handling intact (a plain exception would be
                    # converted into a generic 400).
                    raise StarletteHTTPException(
                        413, f"request body exceeds {max_bytes} bytes")
            return message

        async def tracking_send(message):
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await inner_app(scope, counting_receive, tracking_send)
        except StarletteHTTPException as exc:
            # Safety net for consumers that let the 413 escape the app.
            if exc.status_code == 413 and not response_started:
                response = _error_response(413, str(exc.detail))
                await response(scope, receive, send)
            elif response_started:
                pass
            else:
                raise

    return limited_app


fastapi_app = FastAPI(title="Job Queue Service", version="1.0")


@fastapi_app.exception_handler(RequestValidationError)
def handle_validation_error(request: Request, exc: RequestValidationError):
    return _error_response(422, "request validation failed",
                           _sanitize_errors(exc.errors()))


@fastapi_app.exception_handler(OperationalError)
@fastapi_app.exception_handler(InterfaceError)
def handle_database_unavailable(request: Request, exc: Exception):
    # Connectivity/availability failures only — other SQL errors (integrity,
    # programming) are NOT availability and keep their normal behavior.
    logger.error("database unavailable", extra={"event": "db_unavailable"})
    return _error_response(503, "database unavailable")


@fastapi_app.exception_handler(StarletteHTTPException)
def handle_http_exception(request: Request, exc: StarletteHTTPException):
    return _error_response(exc.status_code, str(exc.detail))


@fastapi_app.exception_handler(lifecycle.SchedulingHorizonExceeded)
def handle_horizon(request: Request, exc: lifecycle.SchedulingHorizonExceeded):
    return _error_response(422, str(exc))


@fastapi_app.post("/api/v1/jobs", status_code=202,
                  response_model=schemas.JobDetails,
                  response_model_exclude_none=False)
def submit_job(body: schemas.JobSubmitRequest, response: Response):
    # Per-type payload validation, then canonical JSON for JSONB persistence.
    try:
        payload_model = schemas.SCHEMAS[body.type].model_validate(body.payload)
    except ValidationError as exc:
        return _error_response(422, "payload validation failed",
                               _sanitize_errors(exc.errors(),
                                                ("body", "payload")))
    payload = payload_model.model_dump(mode="json")

    # PostgreSQL JSONB cannot store NUL characters; reject actual \x00 in any
    # key or value up front as a clean validation error instead of a database
    # error.  (The literal six-character text "\\u0000" is valid data.)
    if _contains_nul(payload):
        return _error_response(
            422, "payload contains unsupported null characters")
    # The payload-size limit is defined over the UTF-8 encoding of the
    # canonical JSON serialization.
    serialized = json.dumps(payload)
    if len(serialized.encode("utf-8")) > config.MAX_PAYLOAD_BYTES:
        return _error_response(
            413, f"payload exceeds {config.MAX_PAYLOAD_BYTES} bytes")

    with db.new_session() as session, session.begin():
        view, created = lifecycle.submit_job(
            session,
            job_type=body.type,
            payload=payload,
            priority=body.priority,
            scheduled_at=body.scheduled_at,
            idempotency_key=body.idempotency_key,
        )
    # The transaction above has committed — only now do we acknowledge.
    response.status_code = 202 if created else 200
    response.headers["Location"] = f"/api/v1/jobs/{view['job_id']}"
    logger.info("job submitted" if created else "duplicate submit replayed",
                extra={"event": "submitted" if created else "replayed",
                       "job_id": view["job_id"], "job_type": view["type"],
                       "status": view["status"]})
    return view


@fastapi_app.get("/api/v1/jobs", response_model=schemas.JobListResponse)
def list_jobs(status: str | None = None,
              type: str | None = None,  # noqa: A002 — the public query param
              limit: int = Query(default=None, ge=1),
              offset: int = Query(default=0, ge=0)):
    if limit is None:
        limit = config.PAGE_SIZE_DEFAULT
    if limit > config.PAGE_SIZE_MAX:
        return _error_response(
            422, f"limit exceeds the maximum of {config.PAGE_SIZE_MAX}")
    if status is not None and status not in JOB_STATUSES:
        return _error_response(422, "invalid status filter")
    if type is not None and type not in JOB_TYPES:
        return _error_response(422, "invalid type filter")
    with db.new_session() as session:
        total, items = lifecycle.list_jobs(session, status=status,
                                           job_type=type, limit=limit,
                                           offset=offset)
    return {"total": total, "items": items}


@fastapi_app.get("/api/v1/jobs/{job_id}", response_model=schemas.JobDetails)
def get_job(job_id: uuid.UUID):
    with db.new_session() as session:
        view = lifecycle.get_job(session, job_id)
    if view is None:
        return _error_response(404, "job not found")
    return view


@fastapi_app.post("/api/v1/jobs/{job_id}/cancel",
                  response_model=schemas.JobDetails)
def cancel_job(job_id: uuid.UUID):
    with db.new_session() as session, session.begin():
        outcome, view = lifecycle.cancel_job(session, job_id=job_id)
    if outcome == "not_found":
        return _error_response(404, "job not found")
    if outcome == "conflict":
        return _error_response(
            409, f"job in status '{view['status']}' cannot be cancelled")
    # 'cancelled' and the idempotent 'already_cancelled' repeat both answer 200.
    logger.info("job cancelled", extra={"event": "cancelled",
                                        "job_id": view["job_id"],
                                        "status": view["status"]})
    return view


@fastapi_app.post("/api/v1/jobs/{job_id}/retry", status_code=202,
                  response_model=schemas.JobDetails)
def retry_job(job_id: uuid.UUID):
    with db.new_session() as session, session.begin():
        outcome, view = lifecycle.manual_retry(session, job_id=job_id)
    if outcome == "not_found":
        return _error_response(404, "job not found")
    if outcome == "conflict":
        return _error_response(409, "only failed jobs can be retried")
    if outcome == "exhausted":
        return _error_response(
            409, f"manual retry limit of {config.MAX_MANUAL_RETRIES} reached")
    logger.info("manual retry requested",
                extra={"event": "manual_retry", "job_id": view["job_id"],
                       "cycle": view["manual_retry_count"]})
    return view


@fastapi_app.get("/health")
def health():
    # Database first; the session is closed before Redis is checked.
    try:
        with db.new_session() as session:
            counts = dict(session.execute(text(
                "SELECT status, count(*) FROM jobs GROUP BY status")).all())
            overdue_scheduled = session.execute(text(
                "SELECT count(*) FROM jobs WHERE status = 'scheduled' "
                "AND scheduled_at <= now()")).scalar()
            expired_leases = session.execute(text(
                "SELECT count(*) FROM jobs WHERE status = 'processing' "
                "AND lease_expires_at <= now()")).scalar()
            # updated_at is touched on every transition into PENDING, so a
            # just-promoted scheduled job does not look ancient (created_at
            # would count from original submission).
            oldest_pending_seconds = session.execute(text(
                "SELECT COALESCE(EXTRACT(EPOCH FROM (now() - min(updated_at))), 0) "
                "FROM jobs WHERE status = 'pending'")).scalar()
    except Exception:
        logger.error("health: database unreachable",
                     extra={"event": "health_db_unreachable"})
        return _error_response(503, "database unreachable")

    redis_state, ready_set_size = "ok", None
    try:
        client = redis_lib.Redis.from_url(config.REDIS_URL,
                                          socket_connect_timeout=1,
                                          socket_timeout=1)
        try:
            client.ping()
            # Health READS queue statistics; it never adds or removes members.
            ready_set_size = int(client.zcard(queue.READY_SET))
        finally:
            client.close()
    except Exception:
        redis_state = "unreachable"

    status = "ok" if redis_state == "ok" else "degraded"
    return {
        "status": status,
        "database": "ok",
        "redis": redis_state,
        "queue": {
            "ready_set_size": ready_set_size,
            "status_counts": {s: counts.get(s, 0)
                              for s in ("pending", "scheduled", "processing",
                                        "completed", "failed", "cancelled")},
            "overdue_scheduled": overdue_scheduled,
            "expired_leases": expired_leases,
            "oldest_pending_age_seconds": float(oldest_pending_seconds),
        },
    }


# The ASGI entrypoint uvicorn serves: the app behind the byte-counting limit.
app = body_size_limit(fastapi_app, BODY_LIMIT_BYTES)
