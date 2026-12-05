from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import service
from .config import get_settings
from .db import apply_schema, create_pool
from .observability import RequestContextMiddleware, configure_logging
from .schemas import AccountCreate, AccountOut, EntryOut, TransferCreate


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


PoolDep = Annotated[asyncpg.Pool, Depends(get_pool)]


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.pool = await create_pool(settings.database_url, settings.db_pool_min, settings.db_pool_max)
    await apply_schema(app.state.pool)
    yield
    await app.state.pool.close()


def create_app() -> FastAPI:
    app = FastAPI(title="Idempotent Ledger", version="1.0.0", lifespan=lifespan)
    app.add_middleware(RequestContextMiddleware)

    @app.get("/health", tags=["ops"])
    async def health():
        return {"status": "ok"}

    @app.get("/ready", tags=["ops"])
    async def ready(pool: PoolDep):
        try:
            await pool.fetchval("SELECT 1")
        except Exception:
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return {"status": "ready"}

    @app.get("/metrics", tags=["ops"])
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/accounts", response_model=AccountOut, status_code=201, tags=["accounts"])
    async def create_account(payload: AccountCreate, pool: PoolDep):
        row = await pool.fetchrow(
            "INSERT INTO accounts (name, currency) VALUES ($1, $2) "
            "RETURNING id, name, currency, balance_cents, created_at",
            payload.name, payload.currency,
        )
        return dict(row)

    @app.get("/accounts/{account_id}", response_model=AccountOut, tags=["accounts"])
    async def get_account(account_id: UUID, pool: PoolDep):
        row = await pool.fetchrow(
            "SELECT id, name, currency, balance_cents, created_at FROM accounts WHERE id = $1", account_id
        )
        if row is None:
            raise HTTPException(404, "Account not found")
        return dict(row)

    @app.get("/accounts/{account_id}/entries", response_model=list[EntryOut], tags=["accounts"])
    async def list_entries(
        account_id: UUID,
        pool: PoolDep,
        after_id: int = Query(0, ge=0, description="Cursor: id of the last entry you received"),
        limit: int = Query(50, ge=1, le=500),
    ):
        rows = await pool.fetch(
            "SELECT id, transfer_id, amount_cents, created_at FROM ledger_entries "
            "WHERE account_id = $1 AND id > $2 ORDER BY id LIMIT $3",
            account_id, after_id, limit,
        )
        return [dict(r) for r in rows]

    @app.post("/transfers", status_code=201, tags=["transfers"])
    async def create_transfer(
        payload: TransferCreate,
        pool: PoolDep,
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ):
        """Move money between accounts. Requires an `Idempotency-Key` header.

        Deposits are transfers from the system account `00000000-0000-0000-0000-000000000001`.
        """
        if not idempotency_key or len(idempotency_key) > 255:
            return JSONResponse(
                service._error("idempotency_key_required", "Send an Idempotency-Key header (1-255 chars)."),
                status_code=400,
            )
        result = await service.create_transfer(pool, idempotency_key, payload)
        headers = {"Idempotent-Replayed": "true"} if result.replayed else {}
        return JSONResponse(result.body, status_code=result.status_code, headers=headers)

    return app


app = create_app()
