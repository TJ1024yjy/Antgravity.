from pydantic import BaseModel, Field, field_validator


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
    quantity: int = Field(ge=1)
    note: str = ""

    @field_validator("quantity", mode="before")
    @classmethod
    def _quantity_must_be_integer(cls, v):
        if isinstance(v, bool):
            raise ValueError("quantity must be a positive integer")
        if isinstance(v, float):
            if not v.is_integer():
                raise ValueError("quantity must be a positive integer")
            return int(v)
        return v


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
