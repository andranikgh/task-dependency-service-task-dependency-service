# syntax=docker/dockerfile:1
# Multi-stage: dependencies are built into a virtualenv in the builder stage;
# the runtime stage gets only that venv and the app code, and runs unprivileged.

ARG PYTHON_IMAGE=python:3.12.16-slim-trixie

FROM ${PYTHON_IMAGE} AS builder
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
WORKDIR /build
RUN python -m venv /venv
COPY pyproject.toml constraints.txt ./
COPY app ./app
# Runtime dependencies only, pinned to the tested versions.
RUN /venv/bin/pip install -c constraints.txt .

FROM ${PYTHON_IMAGE} AS runtime
ENV PATH=/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
RUN groupadd --system app && useradd --system --gid app --no-create-home app
COPY --from=builder /venv /venv
WORKDIR /srv
COPY --chown=app:app app ./app
COPY --chown=app:app scripts ./scripts
USER app
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"]
# The worker image is the same: `command: ["python", "-m", "app.worker"]`.
# On SIGTERM: in-flight requests get 5 s, then the lifespan commits the
# in-flight ingest batch (INGEST_SHUTDOWN_TIMEOUT_S, 8 s): 13 s in total,
# inside compose's 15 s stop_grace_period.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "5"]
