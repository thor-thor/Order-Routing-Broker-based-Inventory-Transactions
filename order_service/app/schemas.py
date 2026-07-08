from datetime import datetime
from typing import List
from pydantic import BaseModel, ConfigDict, Field

class OrderItemCreate(BaseModel):
    product_id: str
    quantity: int = Field(gt=0, description="Quantity must be greater than zero")
    unit_price: float = Field(ge=0.0, description="Unit price must be non-negative")

class OrderCreate(BaseModel):
    customer_id: str
    items: List[OrderItemCreate]

class OrderItemResponse(BaseModel):
    product_id: str
    quantity: int
    unit_price: float

    model_config = ConfigDict(from_attributes=True)

class OrderResponse(BaseModel):
    id: str
    customer_id: str
    total_amount: float
    status: str
    created_at: datetime
    updated_at: datetime
    items: List[OrderItemResponse]

    model_config = ConfigDict(from_attributes=True)
