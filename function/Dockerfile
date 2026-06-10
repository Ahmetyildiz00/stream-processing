# OpenFaaS-compatible function image built on of-watchdog (HTTP mode).
#
# of-watchdog listens on :8080 and forwards each request to an upstream HTTP
# process (here: gunicorn serving server.py on :5000). This is the exact same
# pattern the OpenFaaS python3-http template uses, so the handler is portable
# to a real OpenFaaS cluster unchanged.

# --- of-watchdog binary -------------------------------------------------------
FROM ghcr.io/openfaas/of-watchdog:0.10.4 AS watchdog

# --- runtime ------------------------------------------------------------------
FROM python:3.11-slim

# of-watchdog binary
COPY --from=watchdog /fwatchdog /usr/bin/fwatchdog
RUN chmod +x /usr/bin/fwatchdog

# wget for the healthcheck (slim image lacks it by default is false; ensure it).
RUN apt-get update \
    && apt-get install -y --no-install-recommends wget \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Prometheus multiprocess dir — gunicorn workers write metric samples here and
# the master aggregates them at /metrics. Created fresh on each container start.
ENV PROMETHEUS_MULTIPROC_DIR="/tmp/prom_multiproc"
RUN mkdir -p /tmp/prom_multiproc

# of-watchdog HTTP mode configuration.
ENV mode="http" \
    upstream_url="http://127.0.0.1:5000" \
    fprocess="gunicorn -c gunicorn_conf.py server:app" \
    http_buffer_req_body="true" \
    healthcheck_interval="5s"

EXPOSE 8080 8000

# fwatchdog launches fprocess (gunicorn) and proxies :8080 -> :5000.
CMD ["fwatchdog"]
