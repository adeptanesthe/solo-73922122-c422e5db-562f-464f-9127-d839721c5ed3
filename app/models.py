"""Request models.

Money crosses the wire as integer cents so that no float ever touches the
books.  Quantities are integral share counts.  Responses are plain JSON
objects documented in the README; requests are validated strictly here.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, model_validator


class SessionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    session: str = Field(min_length=1, max_length=64)
    constituent_code: str = Field(min_length=1, max_length=32)


class SubscriptionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_no: str = Field(min_length=1, max_length=64)
    substitute_qty: int = Field(ge=0)
    prepaid_cents: int = Field(ge=0)


class TradeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    stream_no: int = Field(ge=1)
    qty: int = Field(ge=0)
    price_cents: int = Field(ge=0)


class CorrectionIn(BaseModel):
    """Correct the quantity, the price, or both of one reported trade."""

    model_config = ConfigDict(extra="forbid")

    qty: int | None = Field(default=None, ge=0)
    price_cents: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def at_least_one(self) -> "CorrectionIn":
        if self.qty is None and self.price_cents is None:
            raise ValueError("supply qty and/or price_cents")
        return self
