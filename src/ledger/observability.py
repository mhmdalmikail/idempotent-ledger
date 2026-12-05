"""Structured JSON logging, request IDs and Prometheus metrics."""

import json
import logging
import sys
import time
import uuid
from contextvars import ContextVar

from prometheus_client import Counter, Gauge, Histogram
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

# --- Metrics -----------------------------------------------------------------
HTTP_LATENCY = Histogram(
    "http_request_duration_seconds", "HTTP request latency", ["method", "route", "status"]
)
TRANSFERS = Counter("ledger_transfers_total", "Transfer attempts by outcome", ["outcome"])
IDEMPOTENT_REPLAYS = Counter(
    "ledger_idempotent_replays_total", "Requests answered from a stored idempotent response"
)
OUTBOX_PUBLISHED = Counter("outbox_events_published_total", "Outbox events delivered")
OUTBOX_FAILURES = Counter("outbox_delivery_failures_total", "Failed outbox delivery attempts")
OUTBOX_DEAD = Counter("outbox_events_dead_lettered_total", "Events that exhausted retries")
OUTBOX_PENDING = Gauge("outbox_pending_events", "Events waiting to be delivered")
OUTBOX_LAG = Gauge("outbox_oldest_pending_age_seconds", "Age of the oldest undelivered event")


# --- Logging -----------------------------------------------------------------
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if rid := request_id_var.get():
            entry["request_id"] = rid
        entry.update(getattr(record, "fields", {}))
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)


def log(logger: logging.Logger, level: int, msg: str, **fields) -> None:
    logger.log(level, msg, extra={"fields": fields})


# --- Middleware --------------------------------------------------------------
class RequestContextMiddleware(BaseHTTPMiddleware):
    """Assigns a request ID, records latency, and writes one access-log line per request."""

    logger = logging.getLogger("ledger.http")

    async def dispatch(self, request: Request, call_next):
        rid = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        token = request_id_var.set(rid)
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = rid
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = request.scope.get("route")
            route_path = getattr(route, "path", "unmatched")  # template, not raw path: bounded cardinality
            HTTP_LATENCY.labels(request.method, route_path, str(status)).observe(elapsed)
            log(self.logger, logging.INFO, "request", method=request.method, route=route_path,
                status=status, duration_ms=round(elapsed * 1000, 2))
            request_id_var.reset(token)
