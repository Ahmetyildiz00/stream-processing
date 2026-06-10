"""
Upstream HTTP server that of-watchdog (HTTP mode) forwards requests to.

of-watchdog listens on :8080 and proxies each request to this Flask app on
:5000 (fprocess = python server). We keep the same handler contract as the
OpenFaaS python3-http template via handler.process().

Endpoints:
  POST /            -> invoke the pipeline with the request body
  GET  /_/health    -> liveness for the container healthcheck
"""
from __future__ import annotations

import json

from flask import Flask, Response, request

from observability import log, start_metrics_server
from handler import process

app = Flask(__name__)


@app.get("/_/health")
def health() -> Response:
    return Response("OK", status=200, mimetype="text/plain")


@app.post("/")
@app.post("/<path:_any>")
def invoke(_any: str = "") -> Response:
    body = request.get_data()  # raw bytes
    status, payload = process(body)
    return Response(
        json.dumps(payload),
        status=status,
        mimetype="application/json",
    )


# Start the Prometheus metrics server as soon as the module is imported by the
# WSGI worker (gunicorn / flask). Idempotent across workers in the same process.
start_metrics_server()
log.info("function upstream server ready")


if __name__ == "__main__":
    # Local/dev fallback (of-watchdog normally launches gunicorn via the Dockerfile).
    app.run(host="0.0.0.0", port=5000)
