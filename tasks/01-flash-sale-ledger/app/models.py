from pydantic import BaseModel, Field, StrictInt, field_validator


class CreateUserRequest(BaseModel):
    id: str = Field(min_length=1)
    name: str
    balance_cents: StrictInt = Field(ge=0)

    @field_validator("id")
    @classmethod
    def _validate_id_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("id must not be blank")
        return value


class CreateProductRequest(BaseModel):
    id: str = Field(min_length=1)
    name: str
    price_cents: StrictInt = Field(ge=0)
    stock: StrictInt = Field(ge=0)

    @field_validator("id")
    @classmethod
    def _validate_id_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("id must not be blank")
        return value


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
