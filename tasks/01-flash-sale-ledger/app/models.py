from pydantic import BaseModel, Field, StrictInt

MAX_SQLITE_INT = (1 << 63) - 1


class CreateUserRequest(BaseModel):
    id: str = Field(min_length=1)
    name: str
    balance_cents: int = Field(ge=0, le=MAX_SQLITE_INT)


class CreateProductRequest(BaseModel):
    id: str = Field(min_length=1)
    name: str
    price_cents: int = Field(ge=0, le=MAX_SQLITE_INT)
    stock: int = Field(ge=0, le=MAX_SQLITE_INT)


class CreateOrderRequest(BaseModel):
    product_id: str = Field(min_length=1)
    quantity: StrictInt = Field(ge=1, le=MAX_SQLITE_INT)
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
