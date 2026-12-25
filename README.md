# Idempotent Ledger

![CI](https://github.com/mhmdalmikail/idempotent-ledger/actions/workflows/ci.yml/badge.svg)

A double-entry payment ledger API that **processes every request exactly once**, even when network
timeouts make clients retry, and even when 100 copies of the same request arrive at the same moment.
Events are delivered reliably through a transactional outbox, and the whole system is observable via
structured logs, Prometheus metrics, and health checks.

Built with **Python · FastAPI · PostgreSQL · asyncpg · Prometheus · Docker · GitHub Actions**.

![The interactive demo running against the real API: a lost response is retried safely with the same key, while a naive client that retries with a new key charges Alice twice](docs/demo-transfers.png)

*The [interactive demo](#try-it-in-your-browser), live against the API and PostgreSQL. Retrying a lost
response with the same key is replayed; a naive client that retries with a new key charges Alice twice.*

## Try it in your browser

```bash
docker compose up --build
```

Open **http://localhost:8000** for an interactive demo running against the real API and PostgreSQL:

- **Send transfers** with an `Idempotency-Key`. Press Send twice and the second is replayed, not charged.
- **Lose the response on purpose.** The ledger moves the money, the reply is dropped, and the client retries
  with the same key and gets the original transfer back. Switch to a "naive client" that retries with a
  new key and watch the customer get charged twice.
- **Fire 100 identical requests** at once (charged once), or with keys off (charged 4 times).
- **Race 50 transfers** for a balance that covers 10: exactly 10 succeed.
- **Look inside:** ledger entries, stored idempotency keys and outbox events being delivered by the worker,
  with live checks that entries sum to zero and every balance matches its entries.

![Stress tests against the real API: 100 identical requests without idempotency keys charge Alice 4 times; 50 racing transfers with row locks let exactly 10 through](docs/demo-stress.png)

Opened without the API (e.g. as a plain file), the page runs the same rules as an in-browser simulation,
where you can also switch row locks off and watch money appear from nowhere.

The demo is enabled by `DEMO_MODE=true` (set in `docker-compose.yml`). It adds `/` and a read-only
`/demo/state` endpoint, which shows other clients' recent keys, so keep it off in production.

## The guarantee, proven by tests

| Scenario | Test | Result |
|---|---|---|
| 100 identical requests fired concurrently | `test_100_concurrent_duplicates_charge_exactly_once` | 1 transfer, 1 event, 99 replays |
| 50 different transfers race to spend a balance that covers 10 | `test_concurrent_spends_never_overdraw` | exactly 10 succeed, balance = 0 |
| A→B and B→A transfers at the same time | `test_opposing_transfers_do_not_deadlock` | no deadlocks |
| 200 random concurrent transfers | `test_double_entry_invariants_hold_under_random_load` | entries sum to 0, every balance matches its entries |
| Key reused with a different body | `test_key_reused_with_different_body_is_rejected` | `422`, no money moves |
| Failed request retried after the account is funded | `test_rejections_are_also_replayed` | original rejection replayed |
| Webhook down | `test_failed_delivery_is_retried_then_dead_lettered` | exponential backoff, then dead-letter |

The tests run against a real PostgreSQL instance, never mocks, because the guarantees live in the database.
Removing the `FOR UPDATE` row lock makes the concurrency tests fail, so they test what they claim to.

## Architecture

```mermaid
flowchart LR
    C[Client] -- "POST /transfers<br/>Idempotency-Key" --> API[FastAPI service]
    subgraph PG[PostgreSQL: one transaction]
        K[(idempotency_keys)]
        A[(accounts)]
        T[(transfers + ledger_entries)]
        O[(outbox_events)]
    end
    API --> K & A & T & O
    W[Outbox worker] -- "FOR UPDATE SKIP LOCKED" --> O
    W -- "at-least-once" --> H[Webhook / consumers]
    P[Prometheus] -. scrapes .-> API & W
```

## How exactly-once works

Each `POST /transfers` runs in **a single database transaction**:

1. **Claim the key.** `INSERT INTO idempotency_keys … ON CONFLICT DO NOTHING`. If another request with the
   same key is still in flight, Postgres makes this insert *wait* on the unique index until the first
   transaction finishes. That gives us request serialization with no application locks, no Redis, and
   no "in-progress" state to clean up after crashes.
2. **Key already exists?** Compare a SHA-256 fingerprint of the body. Same body: return the stored
   response with `Idempotent-Replayed: true`. Different body: `422`.
3. **New key:** lock both accounts with `SELECT … ORDER BY id FOR UPDATE` (a consistent lock order means
   no deadlocks), check funds, write the transfer, a debit entry and a credit entry, update balances,
   insert an outbox event, and save the response against the key.
4. **Commit.** If anything fails or the process crashes, *everything* rolls back, including the key,
   so a retry starts cleanly.

A `CHECK (balance_cents >= 0)` constraint is a last line of defence: even a bug in the service code
cannot overdraw an account.

## Design decisions & trade-offs

- **Database as the source of truth for idempotency** instead of Redis. One fewer moving part, and the key
  commits atomically with the money movement. Trade-off: a slow transfer holds a connection; acceptable
  at ledger-scale write volumes.
- **Rejections are stored too.** If "insufficient funds" were not stored, a retry after a deposit could
  unexpectedly succeed minutes later. Stripe's API treats business errors the same way.
- **Double-entry bookkeeping.** Balances are a cached projection; `ledger_entries` is the audit trail,
  and a test asserts they always agree.
- **Transactional outbox** instead of publishing to a broker inside the request. Publishing after commit can
  lose events on a crash; publishing before commit can announce transfers that rolled back. The outbox
  makes the event part of the same transaction.
- **At-least-once delivery.** A worker can crash after sending but before marking an event published, so
  every event carries a stable `id` (and an `Idempotency-Key` header) for consumers to dedupe on.
- **Integer cents**, never floats.
- **Not included (yet):** authentication, key expiry, multi-currency FX. In production, idempotency keys
  would be scoped per API client and expired after about 24h.

## Run it

```bash
docker compose up --build
```

| Service | URL |
|---|---|
| Interactive demo | http://localhost:8000 |
| API + interactive docs | http://localhost:8000/docs |
| Worker metrics | http://localhost:9101/metrics |
| Prometheus | http://localhost:9090 |

Try a duplicate request:

```bash
ACCOUNT=$(curl -s -X POST localhost:8000/accounts -H 'content-type: application/json' \
  -d '{"name":"alice","currency":"USD"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')

# Deposits are transfers from the system "external" account. Run this twice:
curl -i -X POST localhost:8000/transfers \
  -H 'content-type: application/json' -H 'Idempotency-Key: deposit-001' \
  -d "{\"from_account_id\":\"00000000-0000-0000-0000-000000000001\",\"to_account_id\":\"$ACCOUNT\",\"amount_cents\":5000,\"currency\":\"USD\"}"

curl localhost:8000/accounts/$ACCOUNT   # balance_cents is 5000, not 10000
```

The second call returns the same transfer with `Idempotent-Replayed: true`.

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/accounts` | `{name, currency}` |
| `GET` | `/accounts/{id}` | current balance |
| `GET` | `/accounts/{id}/entries?after_id=&limit=` | cursor-paginated ledger entries |
| `POST` | `/transfers` | **requires `Idempotency-Key`**; `{from_account_id, to_account_id, amount_cents, currency, memo?}` (memo ≤ 140 chars) |
| `GET` | `/health` · `/ready` · `/metrics` | liveness, DB readiness, Prometheus |

Errors share one shape: `{"error": {"code": "insufficient_funds", "message": "…"}}`.

## Observability

- **Structured JSON logs** with a request ID on every line (pass `X-Request-ID` to trace a request end to end).
- **Metrics:** request latency histogram by route, `ledger_transfers_total{outcome}`,
  `ledger_idempotent_replays_total`, outbox published, failed and dead-lettered counts,
  `outbox_pending_events`, and `outbox_oldest_pending_age_seconds` (consumer lag: the number to alert on).
- **Health:** `/health` for liveness, `/ready` checks the database for load-balancer readiness.

Useful PromQL:

```promql
histogram_quantile(0.99, sum by (le, route) (rate(http_request_duration_seconds_bucket[5m])))
rate(ledger_idempotent_replays_total[5m])    # how often clients are retrying
outbox_oldest_pending_age_seconds > 60       # alert: events are stuck
```

## Development

```bash
pip install -e ".[dev]"
docker compose up -d postgres
docker compose exec postgres createdb -U ledger ledger_test
TEST_DATABASE_URL=postgresql://ledger:ledger@localhost:5432/ledger_test pytest -v
ruff check .
```

## Project layout

```
src/ledger/
  main.py           # FastAPI app, routes (thin)
  service.py        # transfer + idempotency logic
  worker.py         # outbox relay with retries / dead-letter
  observability.py  # JSON logging, request IDs, Prometheus metrics
  schema.sql        # tables, constraints, indexes
  static/index.html # interactive demo (live against the API, or simulated)
tests/              # concurrency, invariants, outbox, ops endpoints
```

## Roadmap

- OpenTelemetry tracing across API → DB → worker
- Grafana dashboard provisioned in Docker Compose
- Idempotency-key expiry job and per-client key scoping
- Load-test script (k6) with published latency numbers

## License

MIT
