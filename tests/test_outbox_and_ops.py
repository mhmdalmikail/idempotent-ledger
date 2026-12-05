import uuid

from ledger.worker import process_batch
from tests.test_idempotency import transfer_body


async def _one_transfer(client, make_account):
    alice = await make_account("alice", funded=1_000)
    bob = await make_account("bob")
    await client.post("/transfers", headers={"Idempotency-Key": str(uuid.uuid4())},
                      json=transfer_body(alice, bob, 100))


async def test_worker_delivers_each_event_once(client, pool, make_account):
    await _one_transfer(client, make_account)  # funding + transfer = 2 events
    delivered = []

    async def sink(event):
        delivered.append(event)

    assert await process_batch(pool, sink) == 2
    assert await process_batch(pool, sink) == 0, "published events are not re-sent"
    assert {e["type"] for e in delivered} == {"transfer.completed"}
    assert await pool.fetchval("SELECT count(*) FROM outbox_events WHERE published_at IS NULL") == 0


async def test_failed_delivery_is_retried_then_dead_lettered(client, pool, make_account):
    await _one_transfer(client, make_account)

    async def broken_sink(event):
        raise ConnectionError("webhook down")

    await process_batch(pool, broken_sink, max_attempts=2)
    row = await pool.fetchrow("SELECT attempts, dead_lettered, next_attempt_at > now() AS backed_off "
                              "FROM outbox_events ORDER BY id LIMIT 1")
    assert row["attempts"] == 1 and not row["dead_lettered"] and row["backed_off"]

    await pool.execute("UPDATE outbox_events SET next_attempt_at = now()")  # skip the backoff wait
    await process_batch(pool, broken_sink, max_attempts=2)
    assert await pool.fetchval("SELECT count(*) FROM outbox_events WHERE dead_lettered") == 2


async def test_health_ready_metrics_and_request_id(client, make_account):
    assert (await client.get("/health")).json() == {"status": "ok"}
    assert (await client.get("/ready")).status_code == 200

    await _one_transfer(client, make_account)
    resp = await client.get("/metrics", headers={"X-Request-ID": "trace-me"})
    assert resp.headers["X-Request-ID"] == "trace-me"
    assert 'ledger_transfers_total{outcome="created"}' in resp.text
    assert 'route="/transfers"' in resp.text
