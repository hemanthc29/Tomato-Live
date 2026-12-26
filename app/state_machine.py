"""Order state machine, legal transitions, role authorization, and payment gating."""

from __future__ import annotations

from app.errors import AppError

ORDER_STATUSES = ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")

LEGAL_TRANSITIONS: dict[str, frozenset[str]] = {
    "PLACED": frozenset({"ACCEPTED", "CANCELLED"}),
    "ACCEPTED": frozenset({"READY", "CANCELLED"}),
    "READY": frozenset({"PICKED_UP", "CANCELLED"}),
    "PICKED_UP": frozenset({"DELIVERED"}),
    "DELIVERED": frozenset(),
    "CANCELLED": frozenset(),
}

ALLOWED_ROLES_FOR_TARGET: dict[str, frozenset[str]] = {
    "ACCEPTED": frozenset({"restaurant", "admin"}),
    "READY": frozenset({"restaurant", "admin"}),
    "PICKED_UP": frozenset({"rider", "admin"}),
    "DELIVERED": frozenset({"rider", "admin"}),
    "CANCELLED": frozenset({"customer", "restaurant", "admin"}),
}


def validate_transition(
    current_status: str,
    target_status: str,
    actor_role: str,
    actor_id: str,
    order_customer_id: str,
    order_restaurant_id: str,
    assigned_rider_id: str | None,
    payment_status: str,
) -> None:
    """Raise structured AppError if the transition violates state, role, ownership, or payment rules."""
    if target_status not in ORDER_STATUSES:
        raise AppError("INVALID_STATUS", f"Unknown order status '{target_status}'.", status_code=400)

    if target_status == current_status:
        raise AppError(
            "INVALID_TRANSITION",
            f"Order is already in status '{current_status}'.",
            status_code=409,
        )

    allowed_targets = LEGAL_TRANSITIONS.get(current_status, frozenset())
    if target_status not in allowed_targets:
        raise AppError(
            "INVALID_TRANSITION",
            f"Illegal order transition: {current_status} -> {target_status}.",
            status_code=409,
            details={"from": current_status, "to": target_status, "allowed": sorted(allowed_targets)},
        )

    allowed_roles = ALLOWED_ROLES_FOR_TARGET.get(target_status, frozenset())
    if actor_role not in allowed_roles:
        raise AppError(
            "FORBIDDEN",
            f"Role '{actor_role}' cannot transition orders to '{target_status}'.",
            status_code=403,
        )

    # Ownership guards
    if actor_role == "customer" and actor_id != order_customer_id:
        raise AppError("FORBIDDEN", "Customers may only cancel their own orders.", status_code=403)

    if actor_role == "restaurant" and actor_id != order_restaurant_id:
        raise AppError("FORBIDDEN", "Restaurants may only update their own orders.", status_code=403)

    if actor_role == "rider":
        if not assigned_rider_id or actor_id != assigned_rider_id:
            raise AppError("FORBIDDEN", "Only the assigned rider can update pickup or delivery status.", status_code=403)

    # Cancellation rules by role and stage
    if target_status == "CANCELLED" and current_status == "READY" and actor_role == "customer":
        raise AppError(
            "INVALID_TRANSITION",
            "Customers cannot cancel an order once the food is READY.",
            status_code=409,
        )

    # M6: Payment must succeed before an order can be accepted
    if target_status == "ACCEPTED" and payment_status != "SUCCEEDED":
        raise AppError(
            "PAYMENT_REQUIRED",
            f"Order cannot be accepted until payment succeeds (current payment_status='{payment_status}').",
            status_code=409,
            details={"payment_status": payment_status},
        )

    # Rider must be assigned before pickup
    if target_status == "PICKED_UP" and not assigned_rider_id:
        raise AppError(
            "RIDER_NOT_ASSIGNED",
            "Order cannot be marked PICKED_UP before a rider is assigned.",
            status_code=409,
        )
