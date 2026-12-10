FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv
FROM docker.io/library/python:3.14.10-slim-trixie@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS python

# Targeted Debian security updates for the pinned Python base.
RUN apt-get -o APT::Update::Error-Mode=any update \
    && apt-get install -y --only-upgrade --no-install-recommends --no-remove \
        openssl=3.5.10-1~deb13u1 \
        libssl3t64=3.5.10-1~deb13u1 \
        openssl-provider-legacy=3.5.10-1~deb13u1 \
        libzstd1=1.5.7+dfsg-1+deb13u1 \
        libc6=2.41-12+deb13u6 \
        libc-bin=2.41-12+deb13u6 \
    && rm -rf /var/lib/apt/lists/*

FROM python AS build
ARG OPERATIONS_SQS=0
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy
WORKDIR /app
COPY pyproject.toml uv.lock README.md .python-version ./
RUN set --; if [ "$OPERATIONS_SQS" = 1 ]; then set -- --extra sqs; fi; \
    uv sync --locked --no-dev --no-install-project --no-python-downloads --python /usr/local/bin/python3 "$@"
COPY src/ ./src/
RUN set --; if [ "$OPERATIONS_SQS" = 1 ]; then set -- --extra sqs; fi; \
    uv sync --locked --no-dev --no-editable --no-python-downloads --python /usr/local/bin/python3 "$@"

FROM python AS runtime
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
RUN python -m pip uninstall --yes pip && rm -rf /usr/local/lib/python3.14/ensurepip
COPY --from=build /opt/venv /opt/venv
COPY alembic.ini ./
COPY migrations/ ./migrations/
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "cloud_native_operations_platform.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", "--timeout-graceful-shutdown", "10"]
