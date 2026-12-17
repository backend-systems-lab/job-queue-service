"""Live-PostgreSQL verification: the migration runs, and the migrated schema
is the schema the models describe.

compare_metadata() is the primary drift detector, complemented by direct
catalog inspections (sequence, CHECK constraints, partial-index predicates,
idempotency uniqueness) because an empty autogenerate diff alone is not
complete proof of equivalence.
"""

from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import text

from jobqueue import db
from jobqueue.models import Base

def _scalar(sql: str):
    with db.new_session() as session:
        return session.execute(text(sql)).scalar()


def _rows(sql: str):
    with db.new_session() as session:
        return session.execute(text(sql)).all()


def test_migration_reaches_head(migrated_db):
    assert _scalar("SELECT version_num FROM alembic_version") == "001"


def test_schema_matches_models_autogenerate_diff_is_empty(migrated_db):
    with db.get_engine().connect() as connection:
        context = MigrationContext.configure(connection)
        diff = compare_metadata(context, Base.metadata)
    assert diff == [], f"schema drift between migration and models: {diff}"


def test_ready_sequence_exists_as_bigint_and_is_monotonic(migrated_db):
    data_type = _scalar(
        "SELECT data_type FROM information_schema.sequences "
        "WHERE sequence_name = 'job_ready_seq'")
    assert data_type == "bigint"
    first = _scalar("SELECT nextval('job_ready_seq')")
    second = _scalar("SELECT nextval('job_ready_seq')")
    assert second == first + 1


def test_critical_check_constraints_exist_in_the_catalog(migrated_db):
    names = {row[0] for row in _rows(
        "SELECT conname FROM pg_constraint "
        "WHERE conrelid = 'jobs'::regclass AND contype = 'c'")}
    for expected in (
        "ck_jobs_status_allowed",
        "ck_jobs_type_allowed",
        "ck_jobs_priority_range",
        "ck_jobs_attempt_count_within_budget",
        "ck_jobs_lease_trio_all_or_nothing",
        "ck_jobs_processing_iff_leased",
        "ck_jobs_pending_requires_ready_sequence",
        "ck_jobs_scheduled_requires_scheduled_at",
    ):
        assert expected in names, f"missing CHECK constraint {expected}"


def test_partial_indexes_exist_with_their_predicates(migrated_db):
    index_defs = {row[0]: row[1] for row in _rows(
        "SELECT indexname, indexdef FROM pg_indexes "
        "WHERE tablename = 'jobs'")}
    cases = {
        "ix_jobs_pending_ready_sequence": ("ready_sequence", "'pending'"),
        "ix_jobs_scheduled_due": ("scheduled_at", "'scheduled'"),
        "ix_jobs_processing_lease_expiry": ("lease_expires_at", "'processing'"),
    }
    for name, (column, status_literal) in cases.items():
        assert name in index_defs, f"missing index {name}"
        definition = index_defs[name]
        assert column in definition
        assert "WHERE" in definition and status_literal in definition


def test_idempotency_key_uniqueness_constraint_exists(migrated_db):
    contype = _scalar(
        "SELECT contype FROM pg_constraint "
        "WHERE conname = 'uq_jobs_idempotency_key' "
        "AND conrelid = 'jobs'::regclass")
    assert contype == "u"


def test_downgrade_upgrade_round_trip(migrated_db, migration_runner):
    # Destructive: both operations run on a connection verified to target the
    # dedicated test database (the guard holds on the migrating connection).
    migration_runner(migrated_db, lambda: command.downgrade(migrated_db, "base"))
    assert _scalar("SELECT to_regclass('jobs')") is None
    assert _scalar(
        "SELECT count(*) FROM information_schema.sequences "
        "WHERE sequence_name = 'job_ready_seq'") == 0
    migration_runner(migrated_db, lambda: command.upgrade(migrated_db, "head"))
    assert _scalar("SELECT to_regclass('jobs')") is not None
    assert _scalar("SELECT version_num FROM alembic_version") == "001"
