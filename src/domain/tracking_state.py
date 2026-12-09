"""Order tracking rollups (pure: no Django, no I/O). docs/plans/order-tracking.md, "Status vocabulary".

Two axes, never mixed. FULFILMENT answers "has the distributor sent it?" (submitted, confirmed, partially_shipped,
shipped, cancelled). DELIVERY answers "where are the shipped boxes?" (awaiting_shipment, in_transit,
out_for_delivery, delivered, exception, delivery_not_tracked) and applies to orders with fulfilment Confirmed or later.
Plus one flag: has_backorder.

Everything here is a function of the latest facts passed in, so a filled backorder brings a line back from
"backordered" to "confirmed" and clears the flag. The stored line status enum is only a fallback for lines that have
no fulfilment quantities (Rough Country, untracked plans).
"""
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Optional, Sequence, Union

from src.enums import PurchaseOrderLineItemStatus, PurchaseOrderStatus

Number = Union[int, float, Decimal]

# Fulfilment (order chip, Status column, line label).
FULFILMENT_SUBMITTED = "submitted"
FULFILMENT_CONFIRMED = "confirmed"
FULFILMENT_PARTIALLY_SHIPPED = "partially_shipped"
FULFILMENT_SHIPPED = "shipped"
FULFILMENT_CANCELLED = "cancelled"
LINE_BACKORDERED = "backordered"  # lines only

# Delivery (order scope). "Shipped · delivery not tracked": a box nobody will ever report delivered (OQ-10).
STATE_AWAITING_SHIPMENT = "awaiting_shipment"
STATE_IN_TRANSIT = "in_transit"
STATE_OUT_FOR_DELIVERY = "out_for_delivery"
STATE_DELIVERED = "delivered"
STATE_EXCEPTION = "exception"
STATE_DELIVERY_NOT_TRACKED = "delivery_not_tracked"

# One box. The order-scope words are never reused with another meaning: the delivered box is "Package delivered".
PACKAGE_LABEL_CREATED = "label_created"
PACKAGE_IN_TRANSIT = STATE_IN_TRANSIT
PACKAGE_OUT_FOR_DELIVERY = STATE_OUT_FOR_DELIVERY
PACKAGE_DELIVERED = STATE_DELIVERED
PACKAGE_EXCEPTION = STATE_EXCEPTION
PACKAGE_NO_CARRIER_UPDATES = "no_carrier_updates"  # carrier not tracked (USPS, OnTrac, truck) or number not found
PACKAGE_DELIVERY_NOT_TRACKED = STATE_DELIVERY_NOT_TRACKED

DELIVERY_STATES = (
    STATE_AWAITING_SHIPMENT,
    STATE_IN_TRANSIT,
    STATE_OUT_FOR_DELIVERY,
    STATE_DELIVERED,
    STATE_EXCEPTION,
    STATE_DELIVERY_NOT_TRACKED,
)
PACKAGE_STATES = (
    PACKAGE_LABEL_CREATED,
    PACKAGE_IN_TRANSIT,
    PACKAGE_OUT_FOR_DELIVERY,
    PACKAGE_DELIVERED,
    PACKAGE_EXCEPTION,
    PACKAGE_NO_CARRIER_UPDATES,
    PACKAGE_DELIVERY_NOT_TRACKED,
)

# A box with no delivered signal this many days after its ship date (or once polling for it stopped) is no longer
# "In transit": it becomes "Shipped · delivery not tracked", never "Delivered".
DELIVERY_NOT_TRACKED_AFTER_DAYS = 14

# Display words (the FE owns the final copy in orderStatusLabels.ts; these serve reports and logs).
FULFILMENT_LABELS = {
    FULFILMENT_SUBMITTED: "Submitted",
    FULFILMENT_CONFIRMED: "Confirmed",
    FULFILMENT_PARTIALLY_SHIPPED: "Partially shipped",
    FULFILMENT_SHIPPED: "Shipped",
    FULFILMENT_CANCELLED: "Cancelled",
    LINE_BACKORDERED: "Backordered",
}
DELIVERY_LABELS = {
    STATE_AWAITING_SHIPMENT: "Awaiting shipment",
    STATE_IN_TRANSIT: "In transit",
    STATE_OUT_FOR_DELIVERY: "Out for delivery",
    STATE_DELIVERED: "Delivered",
    STATE_EXCEPTION: "Delivery exception",
    STATE_DELIVERY_NOT_TRACKED: "Shipped · delivery not tracked",
}
PACKAGE_LABELS = {
    PACKAGE_LABEL_CREATED: "Label created",
    PACKAGE_IN_TRANSIT: "In transit",
    PACKAGE_OUT_FOR_DELIVERY: "Out for delivery",
    PACKAGE_DELIVERED: "Package delivered",
    PACKAGE_EXCEPTION: "Delivery exception",
    PACKAGE_NO_CARRIER_UPDATES: "No carrier updates",
    PACKAGE_DELIVERY_NOT_TRACKED: "Shipped · delivery not tracked",
}

# PO status -> fulfilment label. Draft, Quoted, Submitting, Failed, Discarded keep their pre-order labels (None here).
_PO_STATUS_TO_FULFILMENT = {
    PurchaseOrderStatus.SUBMITTED: FULFILMENT_SUBMITTED,
    PurchaseOrderStatus.CONFIRMED: FULFILMENT_CONFIRMED,
    PurchaseOrderStatus.PARTIALLY_FULFILLED: FULFILMENT_PARTIALLY_SHIPPED,
    PurchaseOrderStatus.FULFILLED: FULFILMENT_SHIPPED,
    PurchaseOrderStatus.CANCELLED: FULFILMENT_CANCELLED,
}

_FALLBACK_CANCELLED = {PurchaseOrderLineItemStatus.CANCELLED, PurchaseOrderLineItemStatus.REJECTED}
_FALLBACK_LINE_LABEL = {
    PurchaseOrderLineItemStatus.PENDING: FULFILMENT_SUBMITTED,
    PurchaseOrderLineItemStatus.CONFIRMED: FULFILMENT_CONFIRMED,
    PurchaseOrderLineItemStatus.BACKORDERED: LINE_BACKORDERED,
    PurchaseOrderLineItemStatus.PARTIALLY_SHIPPED: FULFILMENT_PARTIALLY_SHIPPED,
    PurchaseOrderLineItemStatus.SHIPPED: FULFILMENT_SHIPPED,
}

_LIVE_BOX_STATES = (PACKAGE_LABEL_CREATED, PACKAGE_IN_TRANSIT, PACKAGE_NO_CARRIER_UPDATES)


def _num(value: Optional[Number]) -> Number:
    return 0 if value is None else value


@dataclass(frozen=True)
class LineFacts:
    """One PO line from the latest fulfilment lines. `has_quantities` False means the distributor gave no
    fulfilment data for it (Rough Country, untracked plans): the stored `status` enum is then the fallback."""

    ordered: Number = 0
    shipped: Number = 0
    backordered: Number = 0
    cancelled: Number = 0
    estimated_ship_date: Optional[date] = None
    status: Optional[PurchaseOrderLineItemStatus] = None
    has_quantities: bool = True


@dataclass(frozen=True)
class PackageFacts:
    """One box with its one-box state (see `package_state`), the carrier/distributor ETA and delivered time."""

    state: str
    eta: Optional[date] = None
    delivered_at: Optional[datetime] = None


@dataclass(frozen=True)
class TrackingRollup:
    state: Optional[str]
    fulfilment: Optional[str]
    has_backorder: bool
    eta: Optional[date]
    delivered_at: Optional[datetime]
    summary: dict = field(default_factory=dict)


def fulfilment_label(po_status: Optional[PurchaseOrderStatus]) -> Optional[str]:
    """Order fulfilment label for a PO status; None for the pre-order statuses (their labels are unchanged)."""
    return _PO_STATUS_TO_FULFILMENT.get(po_status) if po_status is not None else None


def open_quantity(line: LineFacts) -> Number:
    """Units still to ship: ordered, less cancelled, less shipped (never negative)."""
    return max(0, _num(line.ordered) - _num(line.cancelled) - _num(line.shipped))


def is_line_cancelled(line: LineFacts) -> bool:
    if line.has_quantities:
        return _num(line.ordered) > 0 and _num(line.cancelled) >= _num(line.ordered)
    return line.status in _FALLBACK_CANCELLED


def line_label(line: LineFacts) -> Optional[str]:
    """confirmed | backordered | partially_shipped | shipped | cancelled, from the latest quantities."""
    if not line.has_quantities:
        if line.status in _FALLBACK_CANCELLED:
            return FULFILMENT_CANCELLED
        return _FALLBACK_LINE_LABEL.get(line.status) if line.status is not None else None
    if is_line_cancelled(line):
        return FULFILMENT_CANCELLED
    target = _num(line.ordered) - _num(line.cancelled)
    shipped = _num(line.shipped)
    if target > 0 and shipped >= target:
        return FULFILMENT_SHIPPED
    # Backordered wins over partially shipped: it is the actionable fact (the shipped quantity is shown beside it).
    if _num(line.backordered) > 0:
        return LINE_BACKORDERED
    if shipped > 0:
        return FULFILMENT_PARTIALLY_SHIPPED
    return FULFILMENT_CONFIRMED


def _line_has_open_quantity(line: LineFacts) -> bool:
    if line.has_quantities:
        return open_quantity(line) > 0
    return line.status not in _FALLBACK_CANCELLED and line.status != PurchaseOrderLineItemStatus.SHIPPED


def _line_is_backordered(line: LineFacts) -> bool:
    if is_line_cancelled(line):
        return False
    if line.has_quantities:
        return _num(line.backordered) > 0
    return line.status == PurchaseOrderLineItemStatus.BACKORDERED


def package_state(
    *,
    signal: Optional[str],
    delivered: bool,
    carrier_tracked: bool,
    ship_date: Optional[date],
    polling_stopped: bool,
    today: date,
    live_carrier: bool = False,
) -> str:
    """The one-box state.

    signal: the latest live carrier or distributor status (label_created | in_transit | out_for_delivery |
    exception) or None. delivered: a carrier or the distributor reported delivery. carrier_tracked: a carrier we poll
    knows this box (UPS/FedEx); False for USPS, OnTrac, trucks and numbers the carrier does not know.
    live_carrier: the signal comes from a carrier we still poll; a live carrier status wins over the age rule below
    (polling itself ends at 30 days). Without a delivered signal, a box older than DELIVERY_NOT_TRACKED_AFTER_DAYS
    since its ship date, or one whose polling stopped, is "delivery not tracked" (never "delivered").
    A reported exception stays an exception.
    """
    if delivered:
        return PACKAGE_DELIVERED
    if signal == PACKAGE_EXCEPTION:
        return PACKAGE_EXCEPTION
    stale = polling_stopped or (
        not (live_carrier and signal is not None)
        and ship_date is not None
        and today - ship_date >= timedelta(days=DELIVERY_NOT_TRACKED_AFTER_DAYS)
    )
    if stale:
        return PACKAGE_DELIVERY_NOT_TRACKED
    if signal in (PACKAGE_LABEL_CREATED, PACKAGE_IN_TRANSIT, PACKAGE_OUT_FOR_DELIVERY):
        return signal
    return PACKAGE_IN_TRANSIT if carrier_tracked else PACKAGE_NO_CARRIER_UPDATES


def tracking_rollup(
    fulfilment: Optional[str],
    lines: Sequence[LineFacts],
    packages: Sequence[PackageFacts],
    *,
    shipped_on: Optional[date] = None,
    polling_stopped: bool = False,
    today: Optional[date] = None,
) -> TrackingRollup:
    """Delivery rollup of one order. Precedence: cancelled order, not yet confirmed, or every line cancelled -> None;
    any exception -> exception; any out for delivery -> out_for_delivery; any box still on its way -> in_transit; any
    shipped box nobody reports on -> delivery_not_tracked; fully shipped with no box at all (shipped by invoice, nothing
    will ever report delivery) -> in_transit until the OQ-10 window ends, then delivery_not_tracked (the window: no
    delivered signal DELIVERY_NOT_TRACKED_AFTER_DAYS after `shipped_on`, or `polling_stopped`; the box rule of
    `package_state`); open quantity remaining -> awaiting_shipment;
    fulfilment shipped and every box delivered -> delivered; else awaiting_shipment. So a partly delivered order with
    a backorder is awaiting_shipment plus has_backorder, never delivered.

    eta: the soonest ETA among undelivered boxes. delivered_at: the last box's delivered time, only when state is
    delivered.
    """
    boxes = [p.state for p in packages]
    live_lines = [line for line in lines if not is_line_cancelled(line)]
    has_backorder = fulfilment != FULFILMENT_CANCELLED and any(_line_is_backordered(line) for line in lines)
    summary = {
        "packages": len(boxes),
        "packages_in_transit": sum(
            1 for s in boxes if s in _LIVE_BOX_STATES + (PACKAGE_OUT_FOR_DELIVERY, PACKAGE_EXCEPTION)
        ),
        "packages_delivered": sum(1 for s in boxes if s == PACKAGE_DELIVERED),
        "packages_not_tracked": sum(1 for s in boxes if s == PACKAGE_DELIVERY_NOT_TRACKED),
        "lines_backordered": sum(1 for line in lines if _line_is_backordered(line)),
        "lines_cancelled": sum(1 for line in lines if is_line_cancelled(line)),
    }
    pending_etas = [p.eta for p in packages if p.state != PACKAGE_DELIVERED and p.eta is not None]
    eta = min(pending_etas) if pending_etas else None

    state: Optional[str]
    if fulfilment in (None, FULFILMENT_SUBMITTED, FULFILMENT_CANCELLED) or (lines and not live_lines):
        state = None
    elif PACKAGE_EXCEPTION in boxes:
        state = STATE_EXCEPTION
    elif PACKAGE_OUT_FOR_DELIVERY in boxes:
        state = STATE_OUT_FOR_DELIVERY
    elif any(s in _LIVE_BOX_STATES for s in boxes):
        state = STATE_IN_TRANSIT
    elif PACKAGE_DELIVERY_NOT_TRACKED in boxes:
        state = STATE_DELIVERY_NOT_TRACKED
    elif fulfilment == FULFILMENT_SHIPPED and not boxes:
        window_over = shipped_on is not None and (today or date.today()) - shipped_on >= timedelta(
            days=DELIVERY_NOT_TRACKED_AFTER_DAYS
        )
        state = STATE_DELIVERY_NOT_TRACKED if polling_stopped or window_over else STATE_IN_TRANSIT
    elif any(_line_has_open_quantity(line) for line in live_lines):
        state = STATE_AWAITING_SHIPMENT
    elif fulfilment == FULFILMENT_SHIPPED and boxes and all(s == PACKAGE_DELIVERED for s in boxes):
        state = STATE_DELIVERED
    else:
        state = STATE_AWAITING_SHIPMENT

    delivered_at = None
    if state == STATE_DELIVERED:
        times = [p.delivered_at for p in packages if p.delivered_at is not None]
        delivered_at = max(times) if times else None
    if state is None:
        eta = None
    return TrackingRollup(
        state=state,
        fulfilment=fulfilment,
        has_backorder=has_backorder,
        eta=eta,
        delivered_at=delivered_at,
        summary=summary,
    )
