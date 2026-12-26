"""Pydantic v2 schemas for request validation and rich OpenAPI documentation."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

Role = Literal["customer", "restaurant", "rider", "admin"]
OrderStatus = Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=160)
    password: str = Field(..., min_length=6, max_length=128)
    name: str = Field(..., min_length=1, max_length=120)
    role: Role = "customer"
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    capacity: int = Field(default=2, ge=1, le=10)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=160)
    password: str = Field(..., min_length=1, max_length=128)


class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    quantity: int = Field(default=1, ge=1, le=50)
    price: float = Field(..., gt=0, le=100_000)


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=120)
    items: list[OrderItem] = Field(
        default_factory=lambda: [OrderItem(name="Signature Meal", quantity=1, price=249.0)],
        min_length=1,
        max_length=50,
    )
    dropoff_location: LatLng | None = None
    dropoff_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    dropoff_lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    dropoff_address: str | None = Field(default=None, max_length=300)
    notes: str | None = Field(default=None, max_length=500)


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=300)


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_mps: float | None = Field(default=None, ge=0.0, le=60.0)
    timestamp: float | None = None


class RiderAvailabilityRequest(BaseModel):
    is_available: bool


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: LatLng
    rider_capacity: int = Field(default=2, ge=1, le=10)


class SupportAskRequest(BaseModel):
    order_id: str | None = Field(default=None, max_length=120)
    question: str = Field(..., min_length=2, max_length=1000)


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str | None
    order_status: str | None
    delay_classification: str | None
    delay_explanation: str | None
    eta_seconds: int | None
    grounded: bool = True
    provider: str
    tool_calls: list[dict[str, Any]]
    data_snapshot: dict[str, Any]
