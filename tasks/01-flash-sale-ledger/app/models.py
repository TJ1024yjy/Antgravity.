from typing import Annotated

from pydantic import BaseModel, Field, StrictStr, field_validator

MAX_SQLITE_INT = 1 << 62


class CreateUserRequest(BaseModel):
    id: Annotated[str, Field(strict=True, min_length=1)]
    name: StrictStr
    balance_cents: Annotated[int, Field(strict=True, ge=0, le=MAX_SQLITE_INT)]


class CreateProductRequest(BaseModel):
    id: Annotated[str, Field(strict=True, min_length=1)]
    name: StrictStr
    price_cents: Annotated[int, Field(strict=True, ge=0, le=MAX_SQLITE_INT)]
    stock: Annotated[int, Field(strict=True, ge=0, le=MAX_SQLITE_INT)]


class CreateOrderRequest(BaseModel):
    product_id: StrictStr
    quantity: Annotated[int, Field(strict=True, ge=1)]
    note: StrictStr | None = ""

    @field_validator("note", mode="after")
    @classmethod
    def _normalize_note(cls, v: str | None) -> str:
        return "" if v is None else v


class OrderResponse(BaseModel):
    id: str
    user_id: str
    product_id: str
    product_name: str
    quantity: int
    total_cents: int
    status: str
    note: str
    created_at: str
    updated_at: str


class OrderListResponse(BaseModel):
    items: list[OrderResponse]
    total: int
    limit: int
    offset: int


class OrderSearchResponse(BaseModel):
    items: list[OrderResponse]


class UserSummaryResponse(BaseModel):
    user_id: str
    balance_cents: int
    paid_orders_count: int
    shipped_orders_count: int
    canceled_orders_count: int
    net_spent_cents: int
