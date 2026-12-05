import os
import uuid

import httpx
import pytest

from ledger.db import apply_schema, create_pool
from ledger.main import create_app
from ledger.service import EXTERNAL_ACCOUNT_ID

TEST_DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://ledger:ledger@localhost:5432/ledger_test")


@pytest.fixture
async def pool():
    pool = await create_pool(TEST_DSN, min_size=2, max_size=20)
    await apply_schema(pool)
    await pool.execute(
        "TRUNCATE ledger_entries, outbox_events, idempotency_keys, transfers, accounts RESTART IDENTITY CASCADE"
    )
    await apply_schema(pool)  # re-seed the external account
    yield pool
    await pool.close()


@pytest.fixture
async def client(pool):
    app = create_app()
    app.state.pool = pool  # ASGITransport skips lifespan, so inject the test pool directly
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture
def make_account(client):
    async def _make(name: str = "acct", currency: str = "USD", funded: int = 0) -> str:
        resp = await client.post("/accounts", json={"name": name, "currency": currency})
        assert resp.status_code == 201
        account_id = resp.json()["id"]
        if funded:
            dep = await client.post(
                "/transfers",
                headers={"Idempotency-Key": f"fund-{uuid.uuid4()}"},
                json={"from_account_id": str(EXTERNAL_ACCOUNT_ID), "to_account_id": account_id,
                      "amount_cents": funded, "currency": currency},
            )
            assert dep.status_code == 201, dep.text
        return account_id
    return _make
