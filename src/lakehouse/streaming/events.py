"""The event published by the synthetic source. This model is the contract a consumer can rely on."""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class PurchaseEvent(BaseModel):
    """One purchase.

    Attributes:
        event_id: Unique per logical event; a redelivered duplicate repeats it.
        run_id: Producer run that created the event.
        sequence: Position within the run, starting at 0 with no gaps, so a consumer can detect loss.
        event_time: When the purchase happened (may be well before it is sent, for late events).
        user_id: Buyer; also the Kafka key, so one user's events stay ordered.
        product_id: Product bought.
        quantity: Units bought.
        amount_cents: Total price in cents (integers avoid rounding errors).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    run_id: str
    sequence: int = Field(ge=0)
    event_time: AwareDatetime
    user_id: int = Field(ge=1)
    product_id: int = Field(ge=1)
    quantity: int = Field(ge=1)
    amount_cents: int = Field(ge=1)
