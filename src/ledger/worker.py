"""Outbox relay: delivers events written by the API, with retries and a dead-letter state.

Delivery is at-least-once (an event can be re-sent if the worker crashes after sending but
before marking it published), so every delivery carries the event id for consumers to dedupe on.
Run several workers safely: FOR UPDATE SKIP LOCKED gives each one a disjoint batch.
"""

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable
from datetime import timedelta

import asyncpg
import httpx
from prometheus_client import start_http_server

from .config import get_settings
from .db import apply_schema, create_pool
from .observability import (
    OUTBOX_DEAD,
    OUTBOX_FAILURES,
    OUTBOX_LAG,
    OUTBOX_PENDING,
    OUTBOX_PUBLISHED,
    configure_logging,
    log,
)

logger = logging.getLogger("ledger.worker")

Sink = Callable[[dict], Awaitable[None]]


async def log_sink(event: dict) -> None:
    log(logger, logging.INFO, "event delivered", event_id=event["id"], event_type=event["type"])


def webhook_sink(url: str, client: httpx.AsyncClient) -> Sink:
    async def deliver(event: dict) -> None:
        resp = await client.post(url, json=event, headers={"Idempotency-Key": f"event-{event['id']}"})
        resp.raise_for_status()
    return deliver


def backoff(attempts: int) -> timedelta:
    return timedelta(seconds=min(2 ** attempts, 300))


async def process_batch(pool: asyncpg.Pool, sink: Sink, batch_size: int = 50, max_attempts: int = 8) -> int:
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                "SELECT id, event_type, payload, attempts, created_at FROM outbox_events "
                "WHERE published_at IS NULL AND NOT dead_lettered AND next_attempt_at <= now() "
                "ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED",
                batch_size,
            )
            for row in rows:
                event = {"id": row["id"], "type": row["event_type"], "data": row["payload"],
                         "created_at": row["created_at"].isoformat()}
                attempts = row["attempts"] + 1
                try:
                    await sink(event)
                except Exception as exc:  # any delivery failure is retried
                    OUTBOX_FAILURES.inc()
                    dead = attempts >= max_attempts
                    await conn.execute(
                        "UPDATE outbox_events SET attempts = $2, last_error = $3, dead_lettered = $4, "
                        "next_attempt_at = now() + $5::interval WHERE id = $1",
                        row["id"], attempts, repr(exc)[:500], dead, backoff(attempts),
                    )
                    if dead:
                        OUTBOX_DEAD.inc()
                    log(logger, logging.WARNING, "delivery failed", event_id=row["id"],
                        attempts=attempts, dead_lettered=dead, error=repr(exc)[:200])
                else:
                    OUTBOX_PUBLISHED.inc()
                    await conn.execute(
                        "UPDATE outbox_events SET attempts = $2, published_at = now() WHERE id = $1",
                        row["id"], attempts,
                    )
    return len(rows)


async def refresh_gauges(pool: asyncpg.Pool) -> None:
    row = await pool.fetchrow(
        "SELECT count(*) AS pending, "
        "COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS lag "
        "FROM outbox_events WHERE published_at IS NULL AND NOT dead_lettered"
    )
    OUTBOX_PENDING.set(row["pending"])
    OUTBOX_LAG.set(float(row["lag"]))


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    start_http_server(settings.worker_metrics_port)
    pool = await create_pool(settings.database_url, 1, 4)
    await apply_schema(pool)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    async with httpx.AsyncClient(timeout=5.0) as client:
        sink = webhook_sink(settings.webhook_url, client) if settings.webhook_url else log_sink
        log(logger, logging.INFO, "worker started", sink="webhook" if settings.webhook_url else "log")
        while not stop.is_set():
            try:
                processed = await process_batch(pool, sink, settings.outbox_batch_size,
                                                settings.outbox_max_attempts)
                await refresh_gauges(pool)
            except Exception:
                logger.exception("worker loop error")
                processed = 0
            if processed == 0:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=settings.outbox_poll_interval)
                except TimeoutError:
                    pass
    await pool.close()
    log(logger, logging.INFO, "worker stopped")


if __name__ == "__main__":
    asyncio.run(run())
