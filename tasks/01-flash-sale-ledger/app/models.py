from pydantic import BaseModel, Field, StrictInt


class CreateUserRequest(BaseModel):
    id: str
    name: str
    balance_cents: int = Field(ge=0)


class CreateProductRequest(BaseModel):
    id: str
    name: str
    price_cents: int = Field(ge=0)
    stock: int = Field(ge=0)


class CreateOrderRequest(BaseModel):
    product_id: str
    quantity: StrictInt = Field(ge=1)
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
