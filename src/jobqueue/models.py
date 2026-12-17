"""Database models — the exact schema from the approved design.

The classes here are SQLAlchemy declarative models (the agreed exception to
the functions-only convention).  Every integrity rule that *can* live in the
database does: CHECK constraints, UNIQUE constraints, and foreign keys make
the schema reject what application bugs might attempt.

Time semantics: ``created_at``/``updated_at`` are initialized by the database
clock on insert; ``updated_at`` is maintained by application code on state
transitions only (no trigger, no generic onupdate) — lease renewal must not
touch it.
"""

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    Sequence,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Deterministic constraint/index names — addressable in future migrations.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

JOB_TYPES = ("email", "webhook", "report", "batch")
JOB_STATUSES = ("pending", "scheduled", "processing", "completed", "failed",
                "cancelled")
ATTEMPT_OUTCOMES = ("completed", "retryable_failure", "permanent_failure",
                    "timeout", "worker_lost")
LOG_LEVELS = ("info", "warning", "error")


def _sql_list(values: tuple[str, ...]) -> str:
    """('a', 'b') -> "'a', 'b'" for use inside CHECK ... IN (...)."""
    return ", ".join(f"'{v}'" for v in values)


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


# Allocated by lifecycle logic (nextval) on every transition into PENDING;
# values are never reused.  Nothing allocates it automatically.
job_ready_seq = Sequence("job_ready_seq", data_type=BigInteger,
                         metadata=Base.metadata)


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True,
        server_default=text("gen_random_uuid()"))
    type: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False,
                                        server_default=text("'pending'"))
    priority: Mapped[int] = mapped_column(Integer, nullable=False,
                                          server_default=text("5"))
    progress: Mapped[int] = mapped_column(Integer, nullable=False,
                                          server_default=text("0"))
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False,
                                               server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False,
                                              server_default=text("3"))
    manual_retry_count: Mapped[int] = mapped_column(Integer, nullable=False,
                                                    server_default=text("0"))
    idempotency_key: Mapped[str | None] = mapped_column(Text, unique=True)
    ready_sequence: Mapped[int | None] = mapped_column(BigInteger)
    worker_id: Mapped[str | None] = mapped_column(Text)
    lease_token: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True))
    scheduled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True))
    # none_as_null: Python None stores SQL NULL, not JSON null.
    result: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    error: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))

    __table_args__ = (
        CheckConstraint(f"type IN ({_sql_list(JOB_TYPES)})",
                        name="type_allowed"),
        CheckConstraint(f"status IN ({_sql_list(JOB_STATUSES)})",
                        name="status_allowed"),
        CheckConstraint("priority BETWEEN 1 AND 10", name="priority_range"),
        CheckConstraint("progress BETWEEN 0 AND 100", name="progress_range"),
        CheckConstraint("attempt_count BETWEEN 0 AND max_attempts",
                        name="attempt_count_within_budget"),
        CheckConstraint("max_attempts >= 1", name="max_attempts_min"),
        CheckConstraint("manual_retry_count >= 0",
                        name="manual_retry_count_min"),
        CheckConstraint(
            "num_nonnulls(worker_id, lease_token, lease_expires_at) IN (0, 3)",
            name="lease_trio_all_or_nothing"),
        CheckConstraint("(status = 'processing') = (lease_token IS NOT NULL)",
                        name="processing_iff_leased"),
        CheckConstraint("status <> 'pending' OR ready_sequence IS NOT NULL",
                        name="pending_requires_ready_sequence"),
        CheckConstraint("status <> 'scheduled' OR scheduled_at IS NOT NULL",
                        name="scheduled_requires_scheduled_at"),
        # Partial indexes: each serves exactly one maintenance scan.
        Index("ix_jobs_pending_ready_sequence", "ready_sequence",
              postgresql_where=text("status = 'pending'")),
        Index("ix_jobs_scheduled_due", "scheduled_at",
              postgresql_where=text("status = 'scheduled'")),
        Index("ix_jobs_processing_lease_expiry", "lease_expires_at",
              postgresql_where=text("status = 'processing'")),
        # Composite (ASC, ASC) serves the list sort (created_at DESC, id DESC)
        # via a backward index scan.
        Index("ix_jobs_list_order", "created_at", "id"),
        Index("ix_jobs_status", "status"),
    )


class JobAttempt(Base):
    """One row per accepted ownership of a job (claim)."""

    __tablename__ = "job_attempts"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("jobs.id"), nullable=False)
    cycle: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str] = mapped_column(Text, nullable=False)
    lease_token: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True))
    outcome: Mapped[str | None] = mapped_column(Text)
    error: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))

    __table_args__ = (
        UniqueConstraint("job_id", "cycle", "attempt_no",
                         name="uq_job_attempts_job_cycle_attempt"),
        CheckConstraint(
            f"outcome IS NULL OR outcome IN ({_sql_list(ATTEMPT_OUTCOMES)})",
            name="outcome_allowed"),
        CheckConstraint("cycle >= 0", name="cycle_min"),
        CheckConstraint("attempt_no >= 1", name="attempt_no_min"),
        Index("ix_job_attempts_job_id", "job_id"),
    )


class JobLog(Base):
    """Append-only per-job event trail (the assignment's recommended model)."""

    __tablename__ = "job_logs"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("jobs.id"), nullable=False)
    level: Mapped[str] = mapped_column(Text, nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    # Column is named "metadata" in the database; the Python attribute is
    # metadata_ because `metadata` is reserved on declarative classes.
    metadata_: Mapped[dict | None] = mapped_column(
        "metadata", JSONB(none_as_null=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(f"level IN ({_sql_list(LOG_LEVELS)})",
                        name="level_allowed"),
        Index("ix_job_logs_job_id_created_at", "job_id", "created_at"),
    )
