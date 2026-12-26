from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class CreateUserRequest(BaseModel):
    id: str
    name: str
    balance_cents: int


class CreateProductRequest(BaseModel):
    id: str
    name: str
    price_cents: int
    stock: int


class CreateOrderRequest(BaseModel):
    # 严格模式避免 JSON 字符串、浮点数或 bool 被静默当成合法数量。
    model_config = ConfigDict(strict=True)

    product_id: str
    quantity: int = Field(ge=1)
    note: str = ""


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
