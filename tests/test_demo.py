import uuid

import httpx

from ledger.main import create_app
from tests.test_idempotency import transfer_body


async def demo_client(pool):
    app = create_app(demo_mode=True)
    app.state.pool = pool
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def test_demo_state_shows_keys_events_and_balanced_entries(pool, make_account):
    alice = await make_account("alice", funded=5_000)
    bob = await make_account("bob")
    async with await demo_client(pool) as c:
        await c.post("/transfers", headers={"Idempotency-Key": "demo-key-1"}, json=transfer_body(alice, bob, 1_000))
        await c.post("/transfers", headers={"Idempotency-Key": "demo-key-2"}, json=transfer_body(alice, bob, 99_999))
        state = (await c.get("/demo/state")).json()

    assert state["demo"] is True
    assert state["entries_sum_cents"] == 0
    keys = {k["key"]: k for k in state["idempotency_keys"]}
    assert keys["demo-key-1"]["status_code"] == 201 and keys["demo-key-1"]["transfer_id"]
    assert keys["demo-key-2"]["status_code"] == 422 and keys["demo-key-2"]["transfer_id"] is None
    assert state["outbox"][0]["transfer_id"] == keys["demo-key-1"]["transfer_id"]
    assert state["outbox"][0]["amount_cents"] == 1_000 and state["outbox"][0]["published"] is False


async def test_demo_page_is_served(pool):
    async with await demo_client(pool) as c:
        resp = await c.get("/")
    assert resp.status_code == 200 and "<!DOCTYPE html>" in resp.text


async def test_demo_routes_are_off_by_default(client):
    assert (await client.get("/demo/state")).status_code == 404
    assert (await client.get("/")).status_code == 404
    assert (await client.get(f"/accounts/{uuid.uuid4()}")).status_code == 404  # API itself unaffected
