"""E2E layer — runs on the HOST against the dedicated e2e compose profile.

Collection is skipped entirely unless RUN_E2E=1:

    RUN_E2E=1 .venv/bin/pytest tests/e2e -v

The e2e profile wires real api/worker/background containers to the ISOLATED
test stores (postgres-test/redis-test) with compressed timers.  The regular
application stack is never started, stopped, rebuilt, or modified.  Do not run
the integration suite (docker compose run --rm test) concurrently — both use
the shared test stores.
"""

import os

import pytest

if os.environ.get("RUN_E2E") != "1":
    collect_ignore_glob = ["test_*.py"]
else:
    import httpx

    from _stack import (API, E2E_SERVICES, PROFILES, TEST_STORES, compose,
                        psql, wait_until)

    @pytest.fixture(scope="session")
    def e2e_stack():
        # Start ONLY the e2e services and their test-store dependencies, all
        # named explicitly with the required profiles enabled.  redis-test
        # must be listed: Redis is deliberately not a startup *gate* for any
        # service (startup dependencies != runtime recovery), so depends_on
        # would never start it for us.
        compose(*PROFILES, "up", "-d", "--build",
                "postgres-test", "redis-test",
                "api-e2e", "worker-e2e", "background-e2e")

        def healthy():
            # Full health, not merely HTTP 200: "degraded" (Redis down) would
            # otherwise let tests start against a stack that cannot dispatch.
            try:
                response = httpx.get(f"{API}/health", timeout=2)
                return (response.status_code == 200
                        and response.json()["status"] == "ok")
            except httpx.HTTPError:
                return False

        wait_until(healthy, 120, "api-e2e did not become fully healthy")
        yield
        # Targeted teardown by name — never a project-wide down.
        compose(*PROFILES, "stop", *E2E_SERVICES, *TEST_STORES, check=False)
        compose(*PROFILES, "rm", "-f", *E2E_SERVICES, *TEST_STORES,
                check=False)

    @pytest.fixture(autouse=True)
    def clean_state(e2e_stack):
        """Each test starts from empty tables, an empty ready set, and the
        default worker count (restored even after a failed test)."""
        psql("TRUNCATE job_logs, job_attempts, jobs RESTART IDENTITY CASCADE")
        compose("exec", "-T", "redis-test", "redis-cli", "DEL", "jobs:ready",
                check=False, capture=True)
        yield
