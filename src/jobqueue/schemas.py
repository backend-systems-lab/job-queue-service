"""Pydantic models: payload schemas per job type, API request/response bodies.

Validation philosophy: reject invalid submissions before anything is stored
(`extra="forbid"` everywhere — unknown fields are typos, not extensions).
Timezone rule: datetimes must be timezone-aware; comparisons against "now"
happen later, against the database clock only (lifecycle), never here.
"""

from datetime import datetime
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    EmailStr,
    Field,
    HttpUrl,
    TypeAdapter,
    ValidationError,
    field_validator,
)

from jobqueue import config
from jobqueue.models import JOB_STATUSES, JOB_TYPES

# --- Payload schemas (one per job type) ---------------------------------------


class EmailPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    to: EmailStr = Field(max_length=320)
    subject: str = Field(min_length=1, max_length=200)
    body: str = Field(min_length=1, max_length=10_000)


_HTTP_URL = TypeAdapter(HttpUrl)


class WebhookPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Validated like production (pydantic HttpUrl: http/https, real URL
    # syntax), but the URL is NEVER contacted (simulation).  Stored as the
    # original string.
    url: str = Field(min_length=1, max_length=2_048)
    body: dict[str, Any] | None = None

    @field_validator("url")
    @classmethod
    def _valid_http_url(cls, value: str) -> str:
        try:
            _HTTP_URL.validate_python(value)
        except ValidationError:
            raise ValueError("url must be a valid http or https URL")
        return value


class ReportPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Slug-safe: the name lands in the mock result URL.
    report_name: str = Field(min_length=1, max_length=100,
                             pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
    parameters: dict[str, Any] = Field(default_factory=dict)


class BatchPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[Any] = Field(min_length=1, max_length=1_000)


# type -> payload schema; the single registry the API and workers validate by.
SCHEMAS: dict[str, type[BaseModel]] = {
    "email": EmailPayload,
    "webhook": WebhookPayload,
    "report": ReportPayload,
    "batch": BatchPayload,
}

assert set(SCHEMAS) == set(JOB_TYPES)

# --- API request bodies ---------------------------------------------------------


class JobSubmitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str
    payload: dict[str, Any]
    priority: int = Field(default=config.PRIORITY_DEFAULT,
                          ge=config.PRIORITY_MIN, le=config.PRIORITY_MAX)
    scheduled_at: datetime | None = None
    idempotency_key: str | None = Field(default=None, min_length=1,
                                        max_length=128)

    @field_validator("type")
    @classmethod
    def _known_type(cls, value: str) -> str:
        if value not in SCHEMAS:
            raise ValueError(f"unknown job type; expected one of {JOB_TYPES}")
        return value

    @field_validator("idempotency_key")
    @classmethod
    def _no_nul_characters(cls, value: str | None) -> str | None:
        if value is not None and "\x00" in value:
            raise ValueError("idempotency_key must not contain NUL characters")
        return value

    @field_validator("scheduled_at")
    @classmethod
    def _timezone_aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("scheduled_at must be timezone-aware (ISO-8601 "
                             "with offset)")
        return value


# --- API response bodies --------------------------------------------------------


class JobSummary(BaseModel):
    """List view: everything except payload/result/error bodies."""

    job_id: str
    type: str
    status: str
    priority: int
    progress: int
    attempt_count: int
    max_attempts: int
    manual_retry_count: int
    scheduled_at: datetime | None
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None


class JobDetails(JobSummary):
    """Single-job view: the full public resource (internals never exposed)."""

    payload: dict[str, Any]
    result: dict[str, Any] | None
    error: dict[str, Any] | None


class JobListResponse(BaseModel):
    total: int
    items: list[JobSummary]


class ErrorBody(BaseModel):
    code: str
    message: str
    details: Any | None = None


class ErrorEnvelope(BaseModel):
    error: ErrorBody


# Every field name the API may legitimately echo back in validation errors.
# Anything outside this set is user-supplied (e.g. an unknown field name) and
# is masked in error details.
KNOWN_FIELD_NAMES: frozenset[str] = frozenset(
    {"body", "query", "path", "payload",
     # list/path parameters
     "job_id", "status", "limit", "offset"}
    | set(JobSubmitRequest.model_fields)
    | {name for schema in SCHEMAS.values() for name in schema.model_fields}
)

assert set(JOB_STATUSES) == {"pending", "scheduled", "processing",
                             "completed", "failed", "cancelled"}
