FROM python:3.12-alpine3.21 AS builder

ARG PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_INDEX_URL=${PIP_INDEX_URL}

RUN apk upgrade --no-cache \
    && apk add --no-cache build-base libffi-dev

WORKDIR /build

COPY pyproject.toml ./
COPY app ./app
COPY skills ./skills
COPY alembic.ini ./
COPY alembic ./alembic

RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --upgrade pip setuptools wheel \
    && /opt/venv/bin/pip install . \
    && /opt/venv/bin/python -m pip uninstall -y pip setuptools wheel


FROM python:3.12-alpine3.21 AS runtime

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apk upgrade --no-cache \
    && rm -rf \
        /usr/local/lib/python3.12/ensurepip \
        /usr/local/lib/python3.12/site-packages/pip* \
        /usr/local/lib/python3.12/site-packages/setuptools* \
        /usr/local/lib/python3.12/site-packages/wheel* \
    && addgroup -g 1000 appgroup \
    && adduser -D -u 1000 -G appgroup appuser

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY --chown=1000:1000 pyproject.toml alembic.ini ./
COPY --chown=1000:1000 app ./app
COPY --chown=1000:1000 skills ./skills
COPY --chown=1000:1000 alembic ./alembic

USER 1000:1000

EXPOSE 8016

HEALTHCHECK --interval=5s --timeout=3s --retries=12 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8016/api/v1/health/live')" || exit 1

CMD ["sh", "-c", "set -e; if [ \"${RUN_DB_MIGRATIONS_ON_STARTUP:-true}\" = \"true\" ]; then alembic upgrade head; fi; exec uvicorn app.main:app --host 0.0.0.0 --port 8016"]
