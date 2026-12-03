FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LOGOPS_DATA_DIR=/data \
    LOGOPS_SEED_DB=/opt/logops/seed/logs.db

WORKDIR /opt/logops
COPY pyproject.toml README.md ./
COPY logops ./logops
COPY scripts ./scripts
COPY sample ./seed

RUN pip install --no-cache-dir "flask>=3.0" "waitress>=3.0"

RUN addgroup --system logops \
 && adduser --system --ingroup logops --home /opt/logops logops \
 && mkdir -p /data \
 && chown -R logops:logops /data /opt/logops

USER logops
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=4 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status==200 else 1)"

CMD ["python", "scripts/entrypoint.py"]
