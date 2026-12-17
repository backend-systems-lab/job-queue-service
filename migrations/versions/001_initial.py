"""initial schema: jobs, job_attempts, job_logs, job_ready_seq

Revision ID: 001
Revises:
Create Date: 2026-12-17

Hand-written to mirror src/jobqueue/models.py exactly (constraint and index
names included).  Requires PostgreSQL 16+ (gen_random_uuid() is built in).
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Allocated by lifecycle logic on every transition into PENDING.
    op.execute("CREATE SEQUENCE job_ready_seq AS bigint")

    op.create_table(
        "jobs",
        sa.Column("id", UUID(as_uuid=True),
                  server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("type", sa.Text(), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("status", sa.Text(), server_default=sa.text("'pending'"),
                  nullable=False),
        sa.Column("priority", sa.Integer(), server_default=sa.text("5"),
                  nullable=False),
        sa.Column("progress", sa.Integer(), server_default=sa.text("0"),
                  nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"),
                  nullable=False),
        sa.Column("max_attempts", sa.Integer(), server_default=sa.text("3"),
                  nullable=False),
        sa.Column("manual_retry_count", sa.Integer(),
                  server_default=sa.text("0"), nullable=False),
        sa.Column("idempotency_key", sa.Text(), nullable=True),
        sa.Column("ready_sequence", sa.BigInteger(), nullable=True),
        sa.Column("worker_id", sa.Text(), nullable=True),
        sa.Column("lease_token", UUID(as_uuid=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True),
                  nullable=True),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result", JSONB(none_as_null=True), nullable=True),
        sa.Column("error", JSONB(none_as_null=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_jobs")),
        sa.UniqueConstraint("idempotency_key",
                            name=op.f("uq_jobs_idempotency_key")),
        sa.CheckConstraint(
            "type IN ('email', 'webhook', 'report', 'batch')",
            name=op.f("ck_jobs_type_allowed")),
        sa.CheckConstraint(
            "status IN ('pending', 'scheduled', 'processing', 'completed', "
            "'failed', 'cancelled')",
            name=op.f("ck_jobs_status_allowed")),
        sa.CheckConstraint("priority BETWEEN 1 AND 10",
                           name=op.f("ck_jobs_priority_range")),
        sa.CheckConstraint("progress BETWEEN 0 AND 100",
                           name=op.f("ck_jobs_progress_range")),
        sa.CheckConstraint("attempt_count BETWEEN 0 AND max_attempts",
                           name=op.f("ck_jobs_attempt_count_within_budget")),
        sa.CheckConstraint("max_attempts >= 1",
                           name=op.f("ck_jobs_max_attempts_min")),
        sa.CheckConstraint("manual_retry_count >= 0",
                           name=op.f("ck_jobs_manual_retry_count_min")),
        sa.CheckConstraint(
            "num_nonnulls(worker_id, lease_token, lease_expires_at) IN (0, 3)",
            name=op.f("ck_jobs_lease_trio_all_or_nothing")),
        sa.CheckConstraint(
            "(status = 'processing') = (lease_token IS NOT NULL)",
            name=op.f("ck_jobs_processing_iff_leased")),
        sa.CheckConstraint(
            "status <> 'pending' OR ready_sequence IS NOT NULL",
            name=op.f("ck_jobs_pending_requires_ready_sequence")),
        sa.CheckConstraint(
            "status <> 'scheduled' OR scheduled_at IS NOT NULL",
            name=op.f("ck_jobs_scheduled_requires_scheduled_at")),
    )
    op.create_index(op.f("ix_jobs_pending_ready_sequence"), "jobs",
                    ["ready_sequence"],
                    postgresql_where=sa.text("status = 'pending'"))
    op.create_index(op.f("ix_jobs_scheduled_due"), "jobs", ["scheduled_at"],
                    postgresql_where=sa.text("status = 'scheduled'"))
    op.create_index(op.f("ix_jobs_processing_lease_expiry"), "jobs",
                    ["lease_expires_at"],
                    postgresql_where=sa.text("status = 'processing'"))
    op.create_index(op.f("ix_jobs_list_order"), "jobs", ["created_at", "id"])
    op.create_index(op.f("ix_jobs_status"), "jobs", ["status"])

    op.create_table(
        "job_attempts",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("job_id", UUID(as_uuid=True), nullable=False),
        sa.Column("cycle", sa.Integer(), nullable=False),
        sa.Column("attempt_no", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.Text(), nullable=False),
        sa.Column("lease_token", UUID(as_uuid=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("outcome", sa.Text(), nullable=True),
        sa.Column("error", JSONB(none_as_null=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_job_attempts")),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"],
                                name=op.f("fk_job_attempts_job_id_jobs")),
        sa.UniqueConstraint("job_id", "cycle", "attempt_no",
                            name=op.f("uq_job_attempts_job_cycle_attempt")),
        sa.CheckConstraint(
            "outcome IS NULL OR outcome IN ('completed', 'retryable_failure', "
            "'permanent_failure', 'timeout', 'worker_lost')",
            name=op.f("ck_job_attempts_outcome_allowed")),
        sa.CheckConstraint("cycle >= 0", name=op.f("ck_job_attempts_cycle_min")),
        sa.CheckConstraint("attempt_no >= 1",
                           name=op.f("ck_job_attempts_attempt_no_min")),
    )
    op.create_index(op.f("ix_job_attempts_job_id"), "job_attempts", ["job_id"])

    op.create_table(
        "job_logs",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("job_id", UUID(as_uuid=True), nullable=False),
        sa.Column("level", sa.Text(), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("metadata", JSONB(none_as_null=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_job_logs")),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.id"],
                                name=op.f("fk_job_logs_job_id_jobs")),
        sa.CheckConstraint("level IN ('info', 'warning', 'error')",
                           name=op.f("ck_job_logs_level_allowed")),
    )
    op.create_index(op.f("ix_job_logs_job_id_created_at"), "job_logs",
                    ["job_id", "created_at"])


def downgrade() -> None:
    op.drop_table("job_logs")
    op.drop_table("job_attempts")
    op.drop_table("jobs")
    op.execute("DROP SEQUENCE job_ready_seq")
