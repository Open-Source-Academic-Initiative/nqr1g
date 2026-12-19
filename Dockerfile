# Builder stage (Debian slim + Python)
FROM python:3.12-slim-bookworm AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /build

COPY requirements.txt .
RUN python -m venv "${VIRTUAL_ENV}" && \
    pip install --no-cache-dir --only-binary=:all: -r requirements.txt && pip check

# Runtime stage (minimal Debian slim for execution)
FROM python:3.12-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

ARG APP_REVISION=local
ENV APP_REVISION=${APP_REVISION}

WORKDIR /app

# Copy only runtime environment and required application files.
COPY --from=builder /opt/venv /opt/venv
COPY --chown=1000:1000 nqr1g.py deploy/iniciar.sh /app/
COPY --chown=1000:1000 opensai_app /app/opensai_app
COPY --chown=1000:1000 static /app/static
COPY --chown=1000:1000 templates /app/templates

USER 1000:1000

EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:5000/healthz', timeout=3)" || exit 1

ENTRYPOINT ["/bin/sh", "/app/iniciar.sh"]
CMD ["gunicorn", \
     "--bind", "0.0.0.0:5000", \
     "nqr1g:app", \
     "--workers", "4", \
     "--worker-class", "asgi", "--asgi-lifespan", "on", "--no-control-socket", \
     "--timeout", "121"]
