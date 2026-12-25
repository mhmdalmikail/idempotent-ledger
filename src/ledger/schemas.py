from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

Currency = Field(pattern=r"^[A-Z]{3}$", examples=["USD"])


class AccountCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    currency: str = Currency


class AccountOut(BaseModel):
    id: UUID
    name: str
    currency: str
    balance_cents: int
    created_at: datetime


class TransferCreate(BaseModel):
    from_account_id: UUID
    to_account_id: UUID
    amount_cents: int = Field(gt=0, le=10**12)
    currency: str = Currency
    memo: str | None = Field(default=None, max_length=140, description="Optional note shown with the transfer")

    @model_validator(mode="after")
    def distinct_accounts(self):
        if self.from_account_id == self.to_account_id:
            raise ValueError("from_account_id and to_account_id must differ")
        return self


class EntryOut(BaseModel):
    id: int
    transfer_id: UUID
    amount_cents: int
    created_at: datetime
    memo: str | None = None
