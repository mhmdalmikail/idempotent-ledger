"""Ledger business logic. All money movement goes through `create_transfer`."""

import hashlib
import json
import logging
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from .observability import IDEMPOTENT_REPLAYS, TRANSFERS, log
from .schemas import TransferCreate

logger = logging.getLogger("ledger.service")

EXTERNAL_ACCOUNT_ID = UUID("00000000-0000-0000-0000-000000000001")


@dataclass
class Result:
    status_code: int
    body: dict
    replayed: bool = False


def _error(code: str, message: str) -> dict:
    return {"error": {"code": code, "message": message}}


def request_fingerprint(req: TransferCreate) -> str:
    canonical = json.dumps(req.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_transfer(pool: asyncpg.Pool, idempotency_key: str, req: TransferCreate) -> Result:
    """Move money exactly once per idempotency key.

    How duplicates are prevented, all inside ONE database transaction:
      1. INSERT the key into idempotency_keys. If a concurrent request with the same key is
         still in flight, Postgres makes this INSERT wait on the unique index until that
         transaction commits or rolls back. No application-level locks or "in progress" states.
      2. If the key already existed, return the stored response (or reject a different payload).
      3. Otherwise lock both accounts in a fixed order (prevents deadlocks), validate, write the
         transfer + double-entry rows + outbox event, and store the response against the key.
    A crash anywhere rolls everything back, including the key, so the client can safely retry.
    """
    fingerprint = request_fingerprint(req)
    async with pool.acquire() as conn:
        async with conn.transaction():
            claimed = await conn.fetchval(
                "INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2) "
                "ON CONFLICT (key) DO NOTHING RETURNING key",
                idempotency_key, fingerprint,
            )
            if claimed is None:
                return await _replay(conn, idempotency_key, fingerprint)

            result = await _execute_transfer(conn, idempotency_key, req)
            await conn.execute(
                "UPDATE idempotency_keys SET status_code = $2, response_body = $3 WHERE key = $1",
                idempotency_key, result.status_code, result.body,
            )
    TRANSFERS.labels(outcome="created" if result.status_code == 201 else "rejected").inc()
    log(logger, logging.INFO, "transfer processed", idempotency_key=idempotency_key,
        status=result.status_code, transfer_id=result.body.get("id"))
    return result


async def _replay(conn: asyncpg.Connection, key: str, fingerprint: str) -> Result:
    row = await conn.fetchrow(
        "SELECT request_hash, status_code, response_body FROM idempotency_keys WHERE key = $1", key
    )
    if row["request_hash"] != fingerprint:
        TRANSFERS.labels(outcome="key_reuse_mismatch").inc()
        return Result(422, _error("idempotency_key_reused",
                                  "This Idempotency-Key was already used with a different request body."))
    IDEMPOTENT_REPLAYS.inc()
    log(logger, logging.INFO, "idempotent replay", idempotency_key=key)
    return Result(row["status_code"], row["response_body"], replayed=True)


async def _execute_transfer(conn: asyncpg.Connection, key: str, req: TransferCreate) -> Result:
    # ORDER BY id gives every transaction the same lock order -> no deadlocks between A->B and B->A.
    rows = await conn.fetch(
        "SELECT id, currency, balance_cents, allow_negative FROM accounts "
        "WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE",
        [req.from_account_id, req.to_account_id],
    )
    accounts = {r["id"]: r for r in rows}
    if len(accounts) != 2:
        return Result(404, _error("account_not_found", "One or both accounts do not exist."))

    src, dst = accounts[req.from_account_id], accounts[req.to_account_id]
    if not (src["currency"] == dst["currency"] == req.currency):
        return Result(422, _error("currency_mismatch", "Both accounts must use the transfer currency."))
    if not src["allow_negative"] and src["balance_cents"] < req.amount_cents:
        return Result(422, _error("insufficient_funds", "Source account balance is too low."))

    transfer = await conn.fetchrow(
        "INSERT INTO transfers (from_account_id, to_account_id, amount_cents, currency, idempotency_key, memo) "
        "VALUES ($1, $2, $3, $4, $5, $6) RETURNING id, created_at",
        req.from_account_id, req.to_account_id, req.amount_cents, req.currency, key, req.memo,
    )
    await conn.executemany(
        "INSERT INTO ledger_entries (transfer_id, account_id, amount_cents) VALUES ($1, $2, $3)",
        [(transfer["id"], req.from_account_id, -req.amount_cents),
         (transfer["id"], req.to_account_id, req.amount_cents)],
    )
    await conn.executemany(
        "UPDATE accounts SET balance_cents = balance_cents + $2 WHERE id = $1",
        [(req.from_account_id, -req.amount_cents), (req.to_account_id, req.amount_cents)],
    )
    body = {
        "id": str(transfer["id"]),
        "from_account_id": str(req.from_account_id),
        "to_account_id": str(req.to_account_id),
        "amount_cents": req.amount_cents,
        "currency": req.currency,
        "memo": req.memo,
        "created_at": transfer["created_at"].isoformat(),
    }
    await conn.execute(
        "INSERT INTO outbox_events (event_type, payload) VALUES ('transfer.completed', $1)", body
    )
    return Result(201, body)
