from pydantic import BaseModel, field_validator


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
    product_id: str
    quantity: int
    note: str = ""

    @field_validator("quantity")
    @classmethod
    def validate_quantity(cls, value: int) -> int:
        if isinstance(value, bool) or value < 1:
            raise ValueError("quantity must be a positive integer >= 1")
        return value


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
