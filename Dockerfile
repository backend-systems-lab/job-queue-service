# One image serves every service (api, worker, background, migrate, test);
# docker-compose supplies each container's command in exec form.
FROM python:3.12-slim

WORKDIR /app

# Dependencies first: this layer is rebuilt only when the pins change.
# Dev dependencies are included on purpose — the same image runs the test
# service (documented trade-off; a slim runtime split is a future enhancement).
COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY alembic.ini pytest.ini ./
COPY migrations/ migrations/
COPY src/ src/
COPY tests/ tests/

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

# Non-root execution; appuser owns /app so pytest/alembic can write their
# caches and version files.
RUN useradd --create-home appuser && chown -R appuser:appuser /app
USER appuser
