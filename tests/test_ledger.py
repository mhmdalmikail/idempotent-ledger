"""Concurrency safety and accounting invariants."""

import asyncio
import random
import uuid

from tests.test_idempotency import balance, transfer_body


async def test_concurrent_spends_never_overdraw(client, pool, make_account):
    """50 different transfers of 10.00 race to spend a 100.00 balance: exactly 10 may succeed."""
    alice = await make_account("alice", funded=10_000)
    bob = await make_account("bob")

    responses = await asyncio.gather(*[
        client.post("/transfers", headers={"Idempotency-Key": str(uuid.uuid4())},
                    json=transfer_body(alice, bob, 1_000))
        for _ in range(50)
    ])

    codes = [r.status_code for r in responses]
    assert codes.count(201) == 10
    assert codes.count(422) == 40
    assert await balance(client, alice) == 0
    assert await balance(client, bob) == 10_000


async def test_opposing_transfers_do_not_deadlock(client, make_account):
    """A->B and B->A at the same time is the classic deadlock; ordered locking prevents it."""
    a = await make_account("a", funded=100_000)
    b = await make_account("b", funded=100_000)

    responses = await asyncio.gather(*[
        client.post("/transfers", headers={"Idempotency-Key": str(uuid.uuid4())},
                    json=transfer_body(*((a, b) if i % 2 else (b, a)), 100))
        for i in range(60)
    ])

    assert all(r.status_code == 201 for r in responses)
    assert await balance(client, a) + await balance(client, b) == 200_000


async def test_double_entry_invariants_hold_under_random_load(client, pool, make_account):
    accounts = [await make_account(f"u{i}", funded=5_000) for i in range(5)]

    async def random_transfer():
        src, dst = random.sample(accounts, 2)
        return await client.post("/transfers", headers={"Idempotency-Key": str(uuid.uuid4())},
                                 json=transfer_body(src, dst, random.randint(1, 3_000)))

    await asyncio.gather(*[random_transfer() for _ in range(200)])

    assert await pool.fetchval("SELECT COALESCE(SUM(amount_cents), 0) FROM ledger_entries") == 0
    mismatches = await pool.fetchval("""
        SELECT count(*) FROM accounts a
        LEFT JOIN (SELECT account_id, SUM(amount_cents) s FROM ledger_entries GROUP BY account_id) e
          ON e.account_id = a.id
        WHERE a.balance_cents <> COALESCE(e.s, 0)""")
    assert mismatches == 0, "every balance equals the sum of its ledger entries"
    assert await pool.fetchval("SELECT count(*) FROM accounts WHERE NOT allow_negative AND balance_cents < 0") == 0


async def test_validation_errors(client, make_account):
    usd = await make_account("usd", funded=1_000)
    eur = await make_account("eur", currency="EUR")
    key = lambda: {"Idempotency-Key": str(uuid.uuid4())}  # noqa: E731

    mismatch = await client.post("/transfers", headers=key(), json=transfer_body(usd, eur, 100))
    assert mismatch.json()["error"]["code"] == "currency_mismatch"

    missing = await client.post("/transfers", headers=key(), json=transfer_body(usd, str(uuid.uuid4()), 100))
    assert missing.status_code == 404

    same = await client.post("/transfers", headers=key(), json=transfer_body(usd, usd, 100))
    assert same.status_code == 422

    negative = await client.post("/transfers", headers=key(), json=transfer_body(usd, eur, -5))
    assert negative.status_code == 422


async def test_entries_are_cursor_paginated(client, make_account):
    alice = await make_account("alice", funded=1_000)
    bob = await make_account("bob")
    for _ in range(3):
        await client.post("/transfers", headers={"Idempotency-Key": str(uuid.uuid4())},
                          json=transfer_body(alice, bob, 100))

    page1 = (await client.get(f"/accounts/{alice}/entries", params={"limit": 2})).json()
    page2 = (await client.get(f"/accounts/{alice}/entries",
                              params={"limit": 2, "after_id": page1[-1]["id"]})).json()
    assert len(page1) == 2 and len(page2) == 2
    assert page1[-1]["id"] < page2[0]["id"]
    assert sum(e["amount_cents"] for e in page1 + page2) == 1_000 - 300


async def test_memo_is_stored_replayed_and_listed(client, make_account):
    alice = await make_account("alice", funded=1_000)
    bob = await make_account("bob")
    body = {**transfer_body(alice, bob, 250), "memo": "Lunch at Sami's"}
    first = await client.post("/transfers", headers={"Idempotency-Key": "memo-1"}, json=body)
    retry = await client.post("/transfers", headers={"Idempotency-Key": "memo-1"}, json=body)
    assert first.json()["memo"] == retry.json()["memo"] == "Lunch at Sami's"

    entries = (await client.get(f"/accounts/{bob}/entries")).json()
    assert entries[-1]["memo"] == "Lunch at Sami's"

    too_long = await client.post("/transfers", headers={"Idempotency-Key": "memo-2"},
                                 json={**body, "memo": "x" * 141})
    assert too_long.status_code == 422
