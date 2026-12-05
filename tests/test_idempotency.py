"""The core guarantee: a request processes exactly once, no matter how many times it arrives."""

import asyncio
import uuid


def transfer_body(src: str, dst: str, amount: int = 1_000, currency: str = "USD") -> dict:
    return {"from_account_id": src, "to_account_id": dst, "amount_cents": amount, "currency": currency}


async def balance(client, account_id: str) -> int:
    return (await client.get(f"/accounts/{account_id}")).json()["balance_cents"]


async def test_100_concurrent_duplicates_charge_exactly_once(client, pool, make_account):
    """Simulates a client retry storm: 100 copies of one request hit the API at the same moment."""
    alice = await make_account("alice", funded=10_000)
    bob = await make_account("bob")
    key = str(uuid.uuid4())

    responses = await asyncio.gather(*[
        client.post("/transfers", headers={"Idempotency-Key": key}, json=transfer_body(alice, bob, 2_500))
        for _ in range(100)
    ])

    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1, "every caller sees the same transfer"
    assert sum(r.headers.get("Idempotent-Replayed") == "true" for r in responses) == 99
    assert await balance(client, alice) == 7_500
    assert await balance(client, bob) == 2_500
    assert await pool.fetchval("SELECT count(*) FROM transfers WHERE idempotency_key = $1", key) == 1
    assert await pool.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'from_account_id' = $1",
                               alice) == 1


async def test_sequential_retry_replays_stored_response(client, make_account):
    alice = await make_account("alice", funded=5_000)
    bob = await make_account("bob")
    headers = {"Idempotency-Key": "retry-after-timeout"}

    first = await client.post("/transfers", headers=headers, json=transfer_body(alice, bob))
    retry = await client.post("/transfers", headers=headers, json=transfer_body(alice, bob))

    assert first.status_code == retry.status_code == 201
    assert first.json() == retry.json()
    assert "Idempotent-Replayed" not in first.headers
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert await balance(client, alice) == 4_000


async def test_key_reused_with_different_body_is_rejected(client, make_account):
    alice = await make_account("alice", funded=5_000)
    bob = await make_account("bob")
    headers = {"Idempotency-Key": "same-key"}

    await client.post("/transfers", headers=headers, json=transfer_body(alice, bob, 1_000))
    resp = await client.post("/transfers", headers=headers, json=transfer_body(alice, bob, 4_000))

    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "idempotency_key_reused"
    assert await balance(client, alice) == 4_000


async def test_rejections_are_also_replayed(client, make_account):
    """A retry of a failed request must not succeed later by accident (e.g. after a deposit lands)."""
    alice = await make_account("alice", funded=500)
    bob = await make_account("bob")
    headers = {"Idempotency-Key": "too-big"}

    first = await client.post("/transfers", headers=headers, json=transfer_body(alice, bob, 1_000))
    # Alice now gets enough money; the retry must still return the original rejection.
    await client.post("/transfers", headers={"Idempotency-Key": "top-up"}, json=transfer_body(
        "00000000-0000-0000-0000-000000000001", alice, 5_000))
    retry = await client.post("/transfers", headers=headers, json=transfer_body(alice, bob, 1_000))

    assert first.status_code == retry.status_code == 422
    assert retry.json()["error"]["code"] == "insufficient_funds"
    assert retry.headers["Idempotent-Replayed"] == "true"


async def test_missing_idempotency_key_is_rejected(client, make_account):
    alice = await make_account("alice", funded=500)
    bob = await make_account("bob")
    resp = await client.post("/transfers", json=transfer_body(alice, bob, 100))
    assert resp.status_code == 400
    assert resp.json()["error"]["code"] == "idempotency_key_required"
