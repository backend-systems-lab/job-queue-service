"""Unit tests for the database models and the initial migration.

Everything verifiable without a live PostgreSQL: table/column/constraint/index
definitions, DDL compilation for the PostgreSQL dialect, and the migration
module's shape.  Executing the migration against a real database happens in
the integration layer (Step 3+).
"""

import importlib.util
from pathlib import Path

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from jobqueue.models import Base, Job, JobAttempt, JobLog, job_ready_seq


def test_metadata_contains_exactly_the_three_tables():
    assert set(Base.metadata.tables) == {"jobs", "job_attempts", "job_logs"}


def test_ready_sequence_is_registered_in_the_metadata():
    assert job_ready_seq.name == "job_ready_seq"
    assert job_ready_seq.metadata is Base.metadata


def test_jobs_columns_match_the_approved_schema():
    expected = {
        "id", "type", "payload", "status", "priority", "progress",
        "attempt_count", "max_attempts", "manual_retry_count",
        "idempotency_key", "ready_sequence", "worker_id", "lease_token",
        "lease_expires_at", "scheduled_at", "created_at", "updated_at",
        "started_at", "completed_at", "result", "error",
    }
    assert set(Job.__table__.columns.keys()) == expected


def test_jobs_check_constraints_are_all_present():
    names = {c.name for c in Job.__table__.constraints}
    for expected in (
        "ck_jobs_type_allowed",
        "ck_jobs_status_allowed",
        "ck_jobs_priority_range",
        "ck_jobs_progress_range",
        "ck_jobs_attempt_count_within_budget",
        "ck_jobs_max_attempts_min",
        "ck_jobs_manual_retry_count_min",
        "ck_jobs_lease_trio_all_or_nothing",
        "ck_jobs_processing_iff_leased",
        "ck_jobs_pending_requires_ready_sequence",
        "ck_jobs_scheduled_requires_scheduled_at",
    ):
        assert expected in names, f"missing constraint {expected}"


def test_idempotency_key_is_unique_and_nullable():
    column = Job.__table__.columns["idempotency_key"]
    assert column.nullable
    assert column.unique


def test_partial_indexes_cover_the_three_maintenance_scans():
    indexes = {i.name: i for i in Job.__table__.indexes}
    cases = {
        "ix_jobs_pending_ready_sequence": "status = 'pending'",
        "ix_jobs_scheduled_due": "status = 'scheduled'",
        "ix_jobs_processing_lease_expiry": "status = 'processing'",
    }
    for name, where in cases.items():
        assert name in indexes, f"missing index {name}"
        assert where in str(indexes[name].dialect_options["postgresql"]["where"])
    assert "ix_jobs_list_order" in indexes
    assert "ix_jobs_status" in indexes


def test_job_attempts_uniqueness_and_checks():
    names = {c.name for c in JobAttempt.__table__.constraints}
    assert "uq_job_attempts_job_cycle_attempt" in names
    assert "ck_job_attempts_outcome_allowed" in names
    assert "ck_job_attempts_cycle_min" in names
    assert "ck_job_attempts_attempt_no_min" in names
    assert not JobAttempt.__table__.columns["lease_token"].nullable


def test_job_logs_metadata_column_name_is_metadata():
    # Python attribute metadata_ maps to the database column "metadata".
    assert "metadata" in JobLog.__table__.columns
    assert JobLog.metadata_.expression.name == "metadata"


def test_jobs_ddl_compiles_for_postgresql_with_db_generated_uuid():
    ddl = str(CreateTable(Job.__table__).compile(
        dialect=postgresql.dialect()))
    assert "gen_random_uuid()" in ddl
    assert "TIMESTAMP WITH TIME ZONE" in ddl
    assert "JSONB" in ddl


def test_nullable_jsonb_columns_store_python_none_as_sql_null():
    for column in (Job.__table__.c.result, Job.__table__.c.error,
                   JobAttempt.__table__.c.error,
                   JobLog.__table__.c["metadata"]):
        assert column.type.none_as_null, f"{column} must use none_as_null=True"
    # the required payload stays a plain JSONB (it can never be NULL)
    assert not Job.__table__.c.payload.type.none_as_null


def test_initial_migration_module_shape():
    path = (Path(__file__).resolve().parents[2]
            / "migrations" / "versions" / "001_initial.py")
    spec = importlib.util.spec_from_file_location("migration_001", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "001"
    assert module.down_revision is None
    assert callable(module.upgrade) and callable(module.downgrade)
