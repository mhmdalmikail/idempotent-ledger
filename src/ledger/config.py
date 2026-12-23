import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    db_pool_min: int
    db_pool_max: int
    webhook_url: str | None
    outbox_max_attempts: int
    outbox_poll_interval: float
    outbox_batch_size: int
    worker_metrics_port: int
    log_level: str
    demo_mode: bool


def get_settings() -> Settings:
    env = os.environ.get
    return Settings(
        database_url=env("DATABASE_URL", "postgresql://ledger:ledger@localhost:5432/ledger"),
        db_pool_min=int(env("DB_POOL_MIN", "2")),
        db_pool_max=int(env("DB_POOL_MAX", "20")),
        webhook_url=env("WEBHOOK_URL") or None,
        outbox_max_attempts=int(env("OUTBOX_MAX_ATTEMPTS", "8")),
        outbox_poll_interval=float(env("OUTBOX_POLL_INTERVAL", "1.0")),
        outbox_batch_size=int(env("OUTBOX_BATCH_SIZE", "50")),
        worker_metrics_port=int(env("WORKER_METRICS_PORT", "9101")),
        log_level=env("LOG_LEVEL", "INFO"),
        demo_mode=env("DEMO_MODE", "").lower() in ("1", "true", "yes"),
    )
