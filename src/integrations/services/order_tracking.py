"""
Order tracking writer (docs/plans/order-tracking.md, "Design" and "Status rollup").

A handler fetches a distributor order ONCE per check and hands the result (``DistributorOrderStatus`` objects, plus
invoices where the distributor has them) to ``apply_distributor_status``. This module is the only place that turns
that data into writes:
  - fulfilment lines per distributor order (``pdo.fulfillment_lines``; the latest full set replaces the stored one,
    decreases included) matched to the PO's lines by part key;
  - packages (``OrderPackage``) with a normalized carrier, and events (``OrderEvent``) with reported-or-first-seen
    time and an idempotent dedup key;
  - PO status, line status and distributor-order status, moved FORWARD ONLY. The PO moves by one conditional UPDATE
    (rank-based, never leaves CANCELLED/FAILED/DISCARDED/DRAFT/QUOTED, honours ``status_corrected_at``) inside
    ``transaction.atomic()`` with the PO row locked; callers make their HTTP calls before calling in, so no lock is
    ever held across a network call;
  - the denormalized rollup on the PO (``tracking_state``, ``has_backorder``, ...) from src.domain.tracking_state;
  - the resolution decision (stop asking the distributor).

Line evidence decides "Shipped" (PurchaseOrderStatus.FULFILLED): see _target_status. Order-level signals (closed,
delivered, an invoice existing, Keystone's order status) never decide for per-line distributors.
"""
import dataclasses
import datetime
import decimal
import logging
import re
import typing

from django.conf import settings
from django.db import transaction
from django.db.models import DateTimeField, F, Value
from django.db.models.functions import Coalesce
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.domain import carriers
from src.domain import tracking_state as ts
from src.integrations.orders import base as order_base

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[ORDER-TRACKING]"

# Stop asking the distributor this long after submission (OQ-6); afterwards only the Refresh button asks.
TRACKING_MAX_AGE_DAYS = 60
# Distributors that report delivery themselves resolve on delivered, or this long after FULFILLED.
_DELIVERY_SIGNAL_WINDOW = datetime.timedelta(days=14)

_K = src_enums.BrandProviderKind

# Distributors whose status vocabulary was checked against real samples (human-approved). Every other distributor
# (ATD, AllPro, Motor State, NTW, and Wheel Pros until its real samples exist) is "unconfirmed": events, packages
# and fulfilment lines are recorded, but the PO status is capped at PARTIALLY_FULFILLED, the distributor-order status
# at PARTIALLY_SHIPPED, line status enums are not written and tracking_state is capped at in_transit. Adding a
# distributor here is a reviewed one-line change.
_CONFIRMED_STATUS_MAPPINGS = frozenset(
    {
        _K.TURN_14.value,
        _K.KEYSTONE.value,
        _K.MEYER.value,
        _K.PREMIER_PERFORMANCE.value,
        _K.ROUGH_COUNTRY.value,
    }
)
# No per-line detail from the distributor: shipped is decided on the whole order.
_WHOLE_ORDER_KINDS = frozenset({_K.MEYER.value, _K.WHEELPROS.value, _K.NTW.value})
# No invoice API, so "fully invoiced" never applies.
_NO_INVOICE_KINDS = frozenset({_K.WHEELPROS.value})
# These report delivery themselves: resolved on delivered, or 14 days after FULFILLED. The rest (Turn 14, Premier,
# AllPro, Motor State, Rough Country) give no delivery signal and resolve at FULFILLED + invoiced.
_SELF_REPORTED_DELIVERY_KINDS = frozenset(
    {_K.KEYSTONE.value, _K.MEYER.value, _K.WHEELPROS.value, _K.ATD.value, _K.NTW.value}
)

# A failing one-time order lookup is tried this many times, or once when Turn 14 refuses the request itself
# (a 4xx other than timeout / rate limit), and is then marked done so it stops taking lookup slots.
LOOKUP_MAX_ATTEMPTS = 3
LOOKUP_ATTEMPTS_KEY = "_lookup_attempts"


def record_lookup_failure(raw: typing.Any, error: BaseException) -> typing.Tuple[typing.Dict, bool]:
    """(raw_response with the attempt counter bumped, True when the lookup must not be retried)."""
    raw = dict(raw) if isinstance(raw, dict) else {}
    attempts = int(raw.get(LOOKUP_ATTEMPTS_KEY) or 0) + 1
    raw[LOOKUP_ATTEMPTS_KEY] = attempts
    try:
        code = int(getattr(error, "code", None))  # the adapter re-raises Turn 14 errors with the code as a string
    except (TypeError, ValueError):
        code = 0
    refused = 400 <= code < 500 and code not in (408, 429)
    return raw, refused or attempts >= LOOKUP_MAX_ATTEMPTS


_PO = src_enums.PurchaseOrderStatus
_PO_RANK = {_PO.SUBMITTED: 1, _PO.CONFIRMED: 2, _PO.PARTIALLY_FULFILLED: 3, _PO.FULFILLED: 4}

_LINE = src_enums.PurchaseOrderLineItemStatus
_LINE_RANK = {_LINE.PENDING: 1, _LINE.CONFIRMED: 2, _LINE.BACKORDERED: 3, _LINE.PARTIALLY_SHIPPED: 4, _LINE.SHIPPED: 5}
_LABEL_TO_LINE_STATUS = {
    ts.FULFILMENT_CONFIRMED: _LINE.CONFIRMED,
    ts.LINE_BACKORDERED: _LINE.BACKORDERED,
    ts.FULFILMENT_PARTIALLY_SHIPPED: _LINE.PARTIALLY_SHIPPED,
    ts.FULFILMENT_SHIPPED: _LINE.SHIPPED,
    ts.FULFILMENT_CANCELLED: _LINE.CANCELLED,
}
_LINE_TERMINAL = {_LINE.CANCELLED, _LINE.REJECTED}

_PDO = src_enums.PurchaseOrderDistributorOrderStatus
_PDO_RANK = {_PDO.SUBMITTED: 1, _PDO.CONFIRMED: 2, _PDO.PARTIALLY_SHIPPED: 3, _PDO.SHIPPED: 4}

_EVENT_LABELS = {
    src_enums.OrderEventKind.ORDERED: "Ordered",
    src_enums.OrderEventKind.CONFIRMED: "Confirmed",
    src_enums.OrderEventKind.BACKORDERED: "Backordered",
    src_enums.OrderEventKind.PICKED: "Picked",
    src_enums.OrderEventKind.INVOICED: "Invoiced",
    src_enums.OrderEventKind.CANCELLED: "Cancelled",
    src_enums.OrderEventKind.STATUS_CORRECTED: "Status corrected",
    src_enums.OrderEventKind.LABEL_CREATED: "Label created",
    src_enums.OrderEventKind.PACKAGE_SHIPPED: "Package shipped",
    src_enums.OrderEventKind.IN_TRANSIT: "In transit",
    src_enums.OrderEventKind.OUT_FOR_DELIVERY: "Out for delivery",
    src_enums.OrderEventKind.PACKAGE_DELIVERED: "Package delivered",
    src_enums.OrderEventKind.EXCEPTION: "Delivery exception",
}

_BASELINE_KEY = "baseline_facts"
_BASELINE_MAX = 300


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _norm_key(value: typing.Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


def _int(value: typing.Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        pass
    try:
        # Meyer and Premier send quantities as decimal strings ("2.00000000").
        return int(float(value))
    except (TypeError, ValueError, OverflowError):
        return 0


def _naive_utc(value: typing.Optional[datetime.datetime]) -> typing.Optional[datetime.datetime]:
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


def _parse_date(value: typing.Any) -> typing.Optional[datetime.date]:
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str) and value:
        try:
            return datetime.date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def seen_events_cutoff() -> typing.Optional[datetime.datetime]:
    """ORDER_TRACKING_SEEN_EVENTS_FROM as a naive UTC datetime; None (unset or unparseable) means no "seen" events
    are written at all (fail safe)."""
    raw = getattr(settings, "ORDER_TRACKING_SEEN_EVENTS_FROM", None)
    if not raw:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
    except ValueError:
        logger.warning(
            "{} ORDER_TRACKING_SEEN_EVENTS_FROM={!r} is not an ISO datetime; ignoring.".format(_LOG_PREFIX, raw)
        )
        return None
    return _naive_utc(parsed)


def _distributor_part_numbers(provider_part: src_models.ProviderPart) -> typing.List[str]:
    """The distributor's own part number as the distributor itself reports it (normalized), when it is not the external
    id as is: the ``sku`` entry of product_details, else the text after the first underscore of the external id."""
    found: typing.List[str] = []
    for entry in provider_part.product_details or []:
        if isinstance(entry, dict) and entry.get("key") == "sku" and entry.get("value"):
            found.append(_norm_key(entry["value"]))
    _, sep, tail = (provider_part.provider_external_id or "").partition("_")
    if sep and tail:
        found.append(_norm_key(tail))
    return [f for f in dict.fromkeys(found) if f]


class _LineMatcher:
    """Matches a distributor's part key (or part number) to one of the PO's line items. Primary: the key equals
    ``provider_part.provider_external_id`` (normalized: case and punctuation ignored). Fallback: the key or part
    number equals the distributor's own part number (the sku in ``product_details``, else what follows the brand id in
    a ``<brand id>_<part number>`` external id: Premier, Wheel Pros, AllPro, Motor State) or the master part's part
    number or SKU, only when that is unambiguous within the PO."""

    def __init__(self, line_items: typing.Sequence[src_models.PurchaseOrderLineItem]) -> None:
        self._by_external: typing.Dict[str, src_models.PurchaseOrderLineItem] = {}
        self._by_part: typing.Dict[str, typing.List[src_models.PurchaseOrderLineItem]] = {}
        for li in line_items:
            external = _norm_key(li.provider_part.provider_external_id)
            if external:
                self._by_external.setdefault(external, li)
            for alias in _distributor_part_numbers(li.provider_part):
                if li not in self._by_part.setdefault(alias, []):
                    self._by_part[alias].append(li)
            master = li.provider_part.master_part
            for value in (getattr(master, "part_number", None), getattr(master, "sku", None)):
                part = _norm_key(value)
                if part and li not in self._by_part.setdefault(part, []):
                    self._by_part[part].append(li)

    def match(
        self, part_key: typing.Optional[str], part_number: typing.Optional[str] = None
    ) -> typing.Optional[src_models.PurchaseOrderLineItem]:
        candidates = [_norm_key(part_key), _norm_key(part_number)]
        for candidate in candidates:
            if candidate and candidate in self._by_external:
                return self._by_external[candidate]
        for candidate in candidates:
            found = self._by_part.get(candidate) if candidate else None
            if found and len(found) == 1:
                return found[0]
        return None


# ---------------------------------------------------------------------------
# Result
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class ApplyResult:
    po_status_before: str
    po_status: str
    status_advanced: bool = False
    fulfilment: typing.Optional[str] = None
    tracking_state: typing.Optional[str] = None
    has_backorder: bool = False
    fully_invoiced: bool = False
    unmatched_distributor_lines: int = 0
    unmatched_po_lines: int = 0
    events_created: int = 0
    packages: int = 0
    resolved: bool = False
    capped: bool = False
    line_labels: typing.Dict[int, typing.Optional[str]] = dataclasses.field(default_factory=dict)


# ---------------------------------------------------------------------------
# Lines and facts
# ---------------------------------------------------------------------------


def _serialize_line(line: order_base.FulfillmentLine, matched: bool) -> typing.Dict:
    return {
        "part_key": line.part_key,
        "part_number": line.part_number,
        "quantity": _int(line.quantity),
        "quantity_shipped": _int(line.quantity_shipped),
        "quantity_backordered": _int(line.quantity_backordered),
        "quantity_cancelled": _int(line.quantity_cancelled),
        "estimated_ship_date": line.estimated_ship_date.isoformat() if line.estimated_ship_date else None,
        "status": line.status,
        "matched": matched,
    }


def _aggregate_lines(
    pdos: typing.Sequence[src_models.PurchaseOrderDistributorOrder], matcher: _LineMatcher
) -> typing.Dict[int, typing.Dict]:
    """Sum the stored fulfilment lines of every distributor order per PO line (Turn 14 warehouse splits and several
    distributor orders of one PO add up)."""
    agg: typing.Dict[int, typing.Dict] = {}
    for pdo in pdos:
        for raw in pdo.fulfillment_lines or []:
            li = matcher.match(raw.get("part_key"), raw.get("part_number"))
            if li is None:
                continue
            entry = agg.setdefault(li.id, {"shipped": 0, "backordered": 0, "cancelled": 0, "est": None})
            entry["shipped"] += _int(raw.get("quantity_shipped"))
            entry["backordered"] += _int(raw.get("quantity_backordered"))
            entry["cancelled"] += _int(raw.get("quantity_cancelled"))
            est = _parse_date(raw.get("estimated_ship_date"))
            if est and (entry["est"] is None or est < entry["est"]):
                entry["est"] = est
    return agg


def _line_facts(
    line_items: typing.Sequence[src_models.PurchaseOrderLineItem], agg: typing.Dict[int, typing.Dict]
) -> typing.Dict[int, ts.LineFacts]:
    facts: typing.Dict[int, ts.LineFacts] = {}
    for li in line_items:
        status = _LINE(li.status) if li.status in {s.value for s in _LINE} else None
        entry = agg.get(li.id)
        if entry is not None and status not in _LINE_TERMINAL:
            facts[li.id] = ts.LineFacts(
                ordered=li.quantity,
                shipped=entry["shipped"],
                backordered=entry["backordered"],
                cancelled=entry["cancelled"],
                estimated_ship_date=entry["est"],
                status=status,
                has_quantities=True,
            )
        else:
            facts[li.id] = ts.LineFacts(ordered=li.quantity, status=status, has_quantities=False)
    return facts


# ---------------------------------------------------------------------------
# Invoices: fully_invoiced by quantity
# ---------------------------------------------------------------------------


def persist_invoices(po: src_models.PurchaseOrder, invoices: typing.Sequence[order_base.DistributorInvoice]) -> None:
    """Store invoices by (purchase order, invoice number); the latest fetch of an invoice replaces its row."""
    for invoice in invoices:
        src_models.PurchaseOrderInvoice.objects.update_or_create(
            purchase_order=po,
            invoice_number=invoice.invoice_number,
            defaults={
                "invoice_date": invoice.invoice_date,
                "distributor_order_number": invoice.distributor_order_number,
                "website_order_number": invoice.website_order_number,
                "total_price": invoice.total_price,
                "freight": invoice.freight,
                "discount_amount": invoice.discount_amount,
                "paid_amount": invoice.paid_amount,
                "amount_due": invoice.amount_due,
                "tracking": [
                    {"ship_method": t.ship_method, "tracking_number": t.tracking_number} for t in invoice.tracking
                ],
                "line_items": [
                    {
                        "part_number": li.part_number,
                        "description": li.description,
                        "quantity": li.quantity,
                        "unit_price": li.unit_price,
                        "total_price": li.total_price,
                        "warehouse_code": li.warehouse_code,
                    }
                    for li in invoice.line_items
                ],
                "comments": invoice.comments,
                "raw_response": invoice.raw_response,
            },
        )


def _invoice_line_lists(
    po: src_models.PurchaseOrder, invoices: typing.Optional[typing.Sequence[order_base.DistributorInvoice]]
) -> typing.List[typing.List[typing.Dict]]:
    """Line lists of every invoice of the PO: the stored rows, with the invoices just fetched overriding the stored
    row of the same number."""
    by_number: typing.Dict[str, typing.List[typing.Dict]] = {}
    for row in po.invoices.all():
        by_number[row.invoice_number] = [
            # ``item_id`` is on the raw Turn 14 lines that sync stores: that is the key a PO line is matched by.
            {"part_key": li.get("item_id"), "part_number": li.get("part_number"), "quantity": li.get("quantity")}
            for li in (row.line_items or [])
        ]
    for invoice in invoices or []:
        by_number[invoice.invoice_number] = [
            {"part_number": li.part_number, "quantity": li.quantity} for li in invoice.line_items
        ]
    return list(by_number.values())


def compute_fully_invoiced(
    line_items: typing.Sequence[src_models.PurchaseOrderLineItem],
    facts: typing.Dict[int, ts.LineFacts],
    invoice_line_lists: typing.Sequence[typing.Sequence[typing.Dict]],
    matcher: typing.Optional[_LineMatcher] = None,
) -> bool:
    """One definition everywhere: for every non-cancelled PO line, the sum of matched invoice-line quantities across
    all invoices >= its ordered non-cancelled quantity. An invoice without line quantities is not evidence."""
    matcher = matcher or _LineMatcher(line_items)
    invoiced: typing.Dict[int, int] = {}
    for lines in invoice_line_lists:
        for row in lines:
            qty = _int(row.get("quantity"))
            if qty <= 0:
                continue
            li = matcher.match(row.get("part_key"), row.get("part_number"))
            if li is not None:
                invoiced[li.id] = invoiced.get(li.id, 0) + qty
    live = [li for li in line_items if not ts.is_line_cancelled(facts[li.id])]
    if not live:
        return False
    for li in live:
        fact = facts[li.id]
        target = _int(fact.ordered) - _int(fact.cancelled)
        if target <= 0 or invoiced.get(li.id, 0) < target:
            return False
    return True


# ---------------------------------------------------------------------------
# Status targets
# ---------------------------------------------------------------------------


def _target_status(
    *,
    whole_order: bool,
    found: bool,
    facts: typing.Dict[int, ts.LineFacts],
    pdos: typing.Sequence[src_models.PurchaseOrderDistributorOrder],
    has_packages: bool,
    has_invoices: bool,
    fully_invoiced: bool,
) -> typing.Optional[_PO]:
    """The status the evidence supports, before the unconfirmed-mapping cap. None = no evidence at all."""
    if whole_order:
        live_pdos = [p for p in pdos if p.status != _PDO.CANCELLED.value]
        delivered_all = bool(live_pdos) and all(p.delivery_status == "delivered" for p in live_pdos)
        signal = (
            has_packages
            or has_invoices
            or any(p.tracking_numbers or p.ship_date or p.delivery_status in ("in_transit", "delivered") for p in pdos)
        )
        if fully_invoiced or delivered_all:
            return _PO.FULFILLED
        if signal:
            return _PO.PARTIALLY_FULFILLED
        return _PO.CONFIRMED if found else None
    live = [f for f in facts.values() if not ts.is_line_cancelled(f)]
    shipped_any = any(f.has_quantities and _int(f.shipped) > 0 for f in live)
    all_shipped = bool(live) and all(
        f.has_quantities
        and _int(f.ordered) - _int(f.cancelled) > 0
        and _int(f.shipped) >= _int(f.ordered) - _int(f.cancelled)
        for f in live
    )
    if shipped_any and all_shipped:
        return _PO.FULFILLED
    if shipped_any:
        return _PO.PARTIALLY_FULFILLED
    return _PO.CONFIRMED if found else None


def _advance_po_status(po_id: int, target: _PO, now: datetime.datetime) -> bool:
    """One conditional UPDATE: only from a lower rank, never when a human corrected the status, never out of
    CANCELLED/FAILED/DISCARDED/DRAFT/QUOTED (they have no rank). Concurrent writers end at the higher rank."""
    lower = [status.value for status, rank in _PO_RANK.items() if rank < _PO_RANK[target]]
    fields: typing.Dict[str, typing.Any] = {"status": target.value, "status_name": target.name, "updated_at": now}
    if target == _PO.FULFILLED:
        fields["fulfilled_at"] = Coalesce(F("fulfilled_at"), Value(now, output_field=DateTimeField()))
    updated = src_models.PurchaseOrder.objects.filter(
        pk=po_id, status__in=lower, status_corrected_at__isnull=True
    ).update(**fields)
    return updated > 0


# ---------------------------------------------------------------------------
# Packages
# ---------------------------------------------------------------------------


def upsert_packages(
    po: typing.Optional[src_models.PurchaseOrder],
    pdo: typing.Optional[src_models.PurchaseOrderDistributorOrder],
    packages: typing.Sequence[order_base.PackageInfo],
    distributor_name: str,
    external: typing.Optional[src_models.ExternalPurchaseOrder] = None,
) -> typing.Dict[str, src_models.OrderPackage]:
    """Create or update one OrderPackage per box, keyed by tracking number (else ``truck:<distributor order>``).
    Only non-empty new values overwrite stored ones, so a thinner later report never erases data. For an external
    order pass ``external`` (and no ``po`` or ``pdo``)."""
    result: typing.Dict[str, src_models.OrderPackage] = {}
    owner_kw = {"external_purchase_order": external} if external is not None else {"purchase_order": po}
    owner = external if external is not None else po
    order_number = pdo.distributor_order_number if pdo is not None else external.distributor_order_number
    for info in packages:
        number = (info.tracking_number or "").strip() or None
        if number:
            key = number
        elif info.is_distributor_truck:
            key = "truck:{}".format(order_number)
        else:
            continue  # nothing to key a box on
        raw = (info.carrier_raw or "").strip() or None
        if info.is_distributor_truck and not (raw and "truck" in raw.lower()):
            raw = "{} truck".format(distributor_name)
        carrier = carriers.normalize_carrier(raw, number)
        delivered = info.delivered_at if info.delivered_at is None else _naive_utc(info.delivered_at)
        values = {
            "tracking_number": number,
            "carrier_code": carrier.code,
            "carrier_raw": raw[:128] if raw else None,
            "service": (info.service or None) and info.service[:64],
            "ship_date": info.ship_date,
            "distributor_status": info.delivery_status,
            "distributor_delivered_at": delivered,
        }
        if pdo is not None:
            values["distributor_order"] = pdo
        package, created = src_models.OrderPackage.objects.get_or_create(
            package_key=key,
            defaults={"company_id": owner.company_id, "items": info.items or [], **values},
            **owner_kw,
        )
        # A distributor that now says "in transit" takes back an earlier delivered date it reported (Meyer: its
        # "Delivered" was the ship date).
        clear = {"distributor_delivered_at"} if info.delivery_status == "in_transit" else set()
        if not created:
            changed = []
            for field, value in values.items():
                if (value is not None or field in clear) and getattr(package, field) != value:
                    setattr(package, field, value)
                    changed.append(field)
            if info.items and package.items != info.items:
                package.items = info.items
                changed.append("items")
            if changed:
                package.save(update_fields=changed + ["updated_at"])
        result[key] = package
    return result


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------


def _event_times(
    event: order_base.StatusEvent, now: datetime.datetime
) -> typing.Tuple[datetime.datetime, datetime.datetime]:
    """(occurred_at, sort_at) for a reported event. utc: the instant; local: as reported (no zone is known; documented
    approximation); date: that date's 23:59."""
    occurred = _naive_utc(event.occurred_at) or now
    if event.time_basis == "date":
        return (
            datetime.datetime.combine(occurred.date(), datetime.time(0, 0)),
            datetime.datetime.combine(occurred.date(), datetime.time(23, 59)),
        )
    return occurred, occurred


def _record_events(
    po: typing.Optional[src_models.PurchaseOrder],
    pdo: typing.Optional[src_models.PurchaseOrderDistributorOrder],
    events: typing.Sequence[order_base.StatusEvent],
    source_name: str,
    packages: typing.Dict[str, src_models.OrderPackage],
    now: datetime.datetime,
    cutoff: typing.Optional[datetime.datetime],
    previously_processed: bool,
    baseline: typing.Set[str],
    external: typing.Optional[src_models.ExternalPurchaseOrder] = None,
) -> int:
    """Write the events idempotently; returns how many rows were created.

    Reported times are always written. A "seen" event (no time reported; the time is when we first saw the fact) is
    written only when the order was submitted after the deploy cutoff, or the fact was absent from the order's
    previously processed state. Facts already present before the feature never get a seen time: the first
    processing of an older order records them in ``baseline`` instead. With no cutoff configured, no seen events."""
    owner_kw = {"external_purchase_order": external} if external is not None else {"purchase_order": po}
    owner = external if external is not None else po
    order_number = pdo.distributor_order_number if pdo is not None else external.distributor_order_number
    submitted_at = external.discovered_at if external is not None else po.submitted_at
    candidates: typing.List[typing.Tuple[str, str, order_base.StatusEvent]] = []  # (dedup_key, seen_key, event)
    for event in events:
        token = event.dedup_token or order_number
        stem = "{}:{}:{}".format(event.kind.name, src_enums.OrderEventSource.DISTRIBUTOR.value, token)
        seen_key = stem + ":seen"
        if event.occurred_at is None:
            candidates.append((seen_key, seen_key, event))
        else:
            occurred, _ = _event_times(event, now)
            candidates.append((stem + ":" + occurred.strftime("%Y-%m-%dT%H:%M:%S"), seen_key, event))

    if not candidates:
        return 0
    keys = [c[0] for c in candidates] + [c[1] for c in candidates]
    existing = {e.dedup_key: e for e in src_models.OrderEvent.objects.filter(dedup_key__in=keys, **owner_kw)}

    seen_allowed_always = bool(cutoff and submitted_at and submitted_at > cutoff)
    new_rows: typing.List[src_models.OrderEvent] = []
    created_keys: typing.Set[str] = set()
    for dedup_key, seen_key, event in candidates:
        if dedup_key in existing or dedup_key in created_keys:
            continue
        package = packages.get(event.tracking_number or "") if event.tracking_number else None
        if event.occurred_at is None:
            allowed = seen_allowed_always or (cutoff is not None and previously_processed and dedup_key not in baseline)
            if not allowed:
                baseline.add(dedup_key)
                continue
            occurred = sort_at = now
            seen = True
        else:
            occurred, sort_at = _event_times(event, now)
            seen = False
            earlier = existing.get(seen_key)
            if earlier is not None:  # a time arrived for a fact first recorded as seen: upgrade that row
                earlier.occurred_at, earlier.sort_at, earlier.time_basis = occurred, sort_at, event.time_basis
                earlier.seen, earlier.dedup_key = False, dedup_key
                earlier.save(update_fields=["occurred_at", "sort_at", "time_basis", "seen", "dedup_key"])
                created_keys.add(dedup_key)
                continue
        created_keys.add(dedup_key)
        new_rows.append(
            src_models.OrderEvent(
                company_id=owner.company_id,
                distributor_order=pdo,
                package=package,
                kind=event.kind.value,
                kind_name=event.kind.name,
                source=src_enums.OrderEventSource.DISTRIBUTOR.value,
                source_name=source_name[:128] if source_name else None,
                label=(event.label or _EVENT_LABELS[event.kind])[:64],
                detail=event.detail,
                occurred_at=occurred,
                time_basis=event.time_basis if not seen else "utc",
                sort_at=sort_at,
                seen=seen,
                seen_at=now if seen else None,
                dedup_key=dedup_key,
                **owner_kw,
            )
        )
    if new_rows:
        src_models.OrderEvent.objects.bulk_create(new_rows, ignore_conflicts=True)
    return len(new_rows)


# ---------------------------------------------------------------------------
# The writer
# ---------------------------------------------------------------------------


def _synthesize_whole_order_lines(
    line_items: typing.Sequence[src_models.PurchaseOrderLineItem],
    facts: typing.Dict[int, ts.LineFacts],
    pdos: typing.Sequence[src_models.PurchaseOrderDistributorOrder],
) -> typing.Set[int]:
    """Whole-order distributors have no line detail. When the order is FULFILLED, every non-cancelled line is shipped:
    record shipped = ordered, backordered 0 on the distributor order the line belongs to, so labels and rollup agree.
    Returns the ids of the pdos changed."""
    touched: typing.Set[int] = set()
    pdo_by_id = {p.id: p for p in pdos}
    for li in line_items:
        if ts.is_line_cancelled(facts[li.id]):
            continue
        pdo = pdo_by_id.get(li.distributor_order_id) or (pdos[0] if pdos else None)
        if pdo is None:
            continue
        key = li.provider_part.provider_external_id
        lines = [row for row in (pdo.fulfillment_lines or []) if _norm_key(row.get("part_key")) != _norm_key(key)]
        lines.append(
            {
                "part_key": key,
                "part_number": getattr(li.provider_part.master_part, "part_number", None),
                "quantity": li.quantity,
                "quantity_shipped": li.quantity,
                "quantity_backordered": 0,
                "quantity_cancelled": 0,
                "estimated_ship_date": None,
                "status": "shipped",
                "matched": True,
                "synthesized": True,
            }
        )
        pdo.fulfillment_lines = lines
        touched.add(pdo.id)
    return touched


def _pdo_target(
    pdo: src_models.PurchaseOrderDistributorOrder,
    *,
    whole_order: bool,
    po_status: int,
    matcher: _LineMatcher,
    capped: bool,
) -> _PDO:
    if pdo.delivery_status == "cancelled":
        return _PDO.CANCELLED
    rows = [r for r in (pdo.fulfillment_lines or []) if matcher.match(r.get("part_key"), r.get("part_number"))]
    if rows:
        live = [r for r in rows if _int(r.get("quantity_cancelled")) < max(_int(r.get("quantity")), 1)]
        if not live:
            return _PDO.CANCELLED
        shipped = [r for r in live if _int(r.get("quantity_shipped")) > 0]
        if (
            shipped
            and len(shipped) == len(live)
            and all(
                _int(r.get("quantity_shipped")) >= _int(r.get("quantity")) - _int(r.get("quantity_cancelled"))
                for r in live
            )
        ):
            target = _PDO.SHIPPED
        elif shipped:
            target = _PDO.PARTIALLY_SHIPPED
        else:
            target = _PDO.CONFIRMED
    elif whole_order:
        if pdo.delivery_status == "delivered" or po_status == _PO.FULFILLED.value:
            target = _PDO.SHIPPED
        elif pdo.tracking_numbers or pdo.ship_date or pdo.delivery_status == "in_transit":
            target = _PDO.PARTIALLY_SHIPPED
        else:
            target = _PDO.CONFIRMED
    else:
        target = _PDO.CONFIRMED
    if capped and _PDO_RANK.get(target, 0) > _PDO_RANK[_PDO.PARTIALLY_SHIPPED]:
        target = _PDO.PARTIALLY_SHIPPED
    return target


def apply_distributor_status(
    po: src_models.PurchaseOrder,
    statuses: typing.Sequence[order_base.DistributorOrderStatus],
    invoices: typing.Optional[typing.Sequence[order_base.DistributorInvoice]] = None,
    now: typing.Optional[datetime.datetime] = None,
    provider_kind: typing.Optional[int] = None,
    record_seen: bool = True,
) -> ApplyResult:
    """Apply what a distributor reported for one PO's distributor orders. ``statuses`` holds one
    DistributorOrderStatus per distributor order fetched this check; ``invoices`` the invoices fetched with them (None
    = not fetched, stored invoices still count for fully_invoiced). Idempotent: applying the same data twice changes
    nothing the second time. Call it after the HTTP calls: it opens its own transaction and locks the PO row.
    ``record_seen`` False (the backfill) writes reported times only: no "seen" event is ever created."""
    now = now or timezone.now()
    cutoff = seen_events_cutoff() if record_seen else None
    with transaction.atomic():
        locked = (
            src_models.PurchaseOrder.objects.select_for_update()
            .select_related("company_provider__provider")
            .get(pk=po.pk)
        )
        return _apply_locked(locked, statuses, invoices, now, cutoff, provider_kind)


def _apply_locked(
    po: src_models.PurchaseOrder,
    statuses: typing.Sequence[order_base.DistributorOrderStatus],
    invoices: typing.Optional[typing.Sequence[order_base.DistributorInvoice]],
    now: datetime.datetime,
    cutoff: typing.Optional[datetime.datetime],
    provider_kind: typing.Optional[int],
) -> ApplyResult:
    kind = provider_kind if provider_kind is not None else po.company_provider.provider.kind
    capped = kind not in _CONFIRMED_STATUS_MAPPINGS
    whole_order = kind in _WHOLE_ORDER_KINDS
    distributor_name = po.company_provider.provider.name
    status_before = po.status
    result = ApplyResult(po_status_before=_PO(status_before).name, po_status=_PO(status_before).name, capped=capped)

    pdos = list(po.distributor_orders.all())
    pdo_by_number = {p.distributor_order_number: p for p in pdos}
    line_items = list(po.line_items.select_related("provider_part__master_part"))
    matcher = _LineMatcher(line_items)
    previously_processed = po.tracking_updated_at is not None
    summary_before = po.tracking_summary if isinstance(po.tracking_summary, dict) else {}
    baseline: typing.Set[str] = set(summary_before.get(_BASELINE_KEY) or [])

    found = False
    changed_pdos: typing.Dict[int, typing.Set[str]] = {}
    for status in statuses:
        pdo = pdo_by_number.get(status.distributor_order_number)
        if pdo is None and len(pdos) == 1 and len(statuses) == 1:
            pdo = pdos[0]
        if pdo is None:
            logger.warning(
                "{} No distributor order {!r} on purchase_order_id={}; skipping.".format(
                    _LOG_PREFIX, status.distributor_order_number, po.id
                )
            )
            continue
        found = True
        fields = changed_pdos.setdefault(pdo.id, set())
        if status.lines:
            lines = []
            for line in status.lines:
                matched = matcher.match(line.part_key, line.part_number) is not None
                result.unmatched_distributor_lines += 0 if matched else 1
                lines.append(_serialize_line(line, matched))
            pdo.fulfillment_lines = lines
            fields.add("fulfillment_lines")
        for attr, value in (
            ("ship_date", status.ship_date),
            ("estimated_delivery_date", status.estimated_delivery_date),
            ("estimated_ship_date", status.estimated_ship_date),
            ("delivery_status", status.delivery_status),
            ("carrier", status.carrier),
        ):
            if value is not None and getattr(pdo, attr) != value:
                setattr(pdo, attr, value)
                fields.add(attr)
        if status.tracking_numbers:
            merged = list(pdo.tracking_numbers or [])
            merged += [n for n in status.tracking_numbers if n not in merged]
            if merged != (pdo.tracking_numbers or []):
                pdo.tracking_numbers = merged
                fields.add("tracking_numbers")
        if status.closed is not None:
            raw = (
                src_enums.DistributorOrderRawStatus.CLOSED
                if status.closed
                else src_enums.DistributorOrderRawStatus.OPEN
            )
            if pdo.distributor_order_status != raw.value:
                pdo.distributor_order_status, pdo.distributor_order_status_name = raw.value, raw.name
                fields.update({"distributor_order_status", "distributor_order_status_name"})
        if status.fully_invoiced is True and pdo.invoiced_at is None:
            pdo.invoiced_at = now
            fields.add("invoiced_at")
        package_rows = upsert_packages(po, pdo, status.packages, distributor_name)
        result.events_created += _record_events(
            po, pdo, status.events, distributor_name, package_rows, now, cutoff, previously_processed, baseline
        )
        if status.packages and all(p.delivered_at or p.delivery_status == "delivered" for p in status.packages):
            latest = [p.delivered_at for p in status.packages if p.delivered_at]
            if latest and _naive_utc(max(latest)) != pdo.delivered_at:
                pdo.delivered_at = _naive_utc(max(latest))
                fields.add("delivered_at")

    # --- evidence ---------------------------------------------------------------------------------------------
    agg = _aggregate_lines(pdos, matcher)
    facts = _line_facts(line_items, agg)
    if invoices:
        persist_invoices(po, invoices)
    invoice_lines = _invoice_line_lists(po, None)
    fully_invoiced = (
        kind not in _NO_INVOICE_KINDS
        and bool(invoice_lines)
        and compute_fully_invoiced(line_items, facts, invoice_lines, matcher)
    )
    result.fully_invoiced = fully_invoiced
    package_count = po.packages.count()
    has_invoices = bool(invoice_lines)
    target = _target_status(
        whole_order=whole_order,
        found=found or po.status != _PO.SUBMITTED.value,
        facts=facts,
        pdos=pdos,
        has_packages=package_count > 0,
        has_invoices=has_invoices,
        fully_invoiced=fully_invoiced,
    )
    if found and po.status == _PO.SUBMITTED.value and target is None:
        target = _PO.CONFIRMED
    uncapped_target = target
    if capped and target is not None and _PO_RANK[target] > _PO_RANK[_PO.PARTIALLY_FULFILLED]:
        target = _PO.PARTIALLY_FULFILLED

    if whole_order and target == _PO.FULFILLED and not capped:
        for pdo_id in _synthesize_whole_order_lines(line_items, facts, pdos):
            changed_pdos.setdefault(pdo_id, set()).add("fulfillment_lines")
        agg = _aggregate_lines(pdos, matcher)
        facts = _line_facts(line_items, agg)

    result.unmatched_po_lines = (
        sum(1 for li in line_items if not facts[li.id].has_quantities and not ts.is_line_cancelled(facts[li.id]))
        if not whole_order
        else 0
    )
    # An unmatched PO line blocks FULFILLED: the per-line rule above already requires has_quantities for every live
    # line, so `target` cannot be FULFILLED while any live line is unmatched.

    # --- writes: PO status (rank-based conditional update) -------------------------------------------------------
    if target is not None and po.status in {s.value for s in _PO_RANK}:
        result.status_advanced = _advance_po_status(po.id, target, now)
    po.refresh_from_db(fields=["status", "status_name", "fulfilled_at", "status_corrected_at", "tracking_resolved_at"])
    result.po_status = _PO(po.status).name

    # --- writes: lines ---------------------------------------------------------------------------------------------
    result.line_labels = {li.id: ts.line_label(facts[li.id]) for li in line_items}
    if not capped:
        for li in line_items:
            fact = facts[li.id]
            update: typing.Dict[str, typing.Any] = {}
            if fact.has_quantities and _int(li.quantity_backordered) != _int(fact.backordered):
                update["quantity_backordered"] = _int(fact.backordered)
            label = result.line_labels[li.id] if fact.has_quantities else None
            wanted = _LABEL_TO_LINE_STATUS.get(label) if label else None
            current = li.status
            if wanted is not None and current not in {s.value for s in _LINE_TERMINAL}:
                forward = wanted == _LINE.CANCELLED or _LINE_RANK.get(wanted, 0) > _LINE_RANK.get(_LINE(current), 0)
                if forward and current != wanted.value:
                    update["status"], update["status_name"] = wanted.value, wanted.name
            if update:
                src_models.PurchaseOrderLineItem.objects.filter(pk=li.pk).update(updated_at=now, **update)

    # --- writes: distributor orders --------------------------------------------------------------------------------
    for pdo in pdos:
        wanted_pdo = _pdo_target(pdo, whole_order=whole_order, po_status=po.status, matcher=matcher, capped=capped)
        if (
            pdo.status != _PDO.CANCELLED.value
            and (wanted_pdo == _PDO.CANCELLED or _PDO_RANK.get(wanted_pdo, 0) > _PDO_RANK.get(_PDO(pdo.status), 0))
            and pdo.status != wanted_pdo.value
        ):
            pdo.status, pdo.status_name = wanted_pdo.value, wanted_pdo.name
            changed_pdos.setdefault(pdo.id, set()).update({"status", "status_name"})
    for pdo in pdos:
        fields = changed_pdos.get(pdo.id)
        if fields:
            pdo.save(update_fields=sorted(fields) + ["updated_at"])

    # --- rollup and resolution ---------------------------------------------------------------------------------------
    packages = list(po.packages.select_related("distributor_order"))
    result.packages = len(packages)
    all_boxes_delivered = bool(packages) and all(_package_delivered(p) for p in packages)
    live_pdos = [p for p in pdos if p.status != _PDO.CANCELLED.value]
    all_pdos_delivered = bool(live_pdos) and all(p.delivery_status == "delivered" for p in live_pdos)
    delivered_signal = all_boxes_delivered or all_pdos_delivered

    live_facts = [f for f in facts.values() if not ts.is_line_cancelled(f)]
    all_lines_cancelled = bool(line_items) and not live_facts
    cancelled = (
        po.status == _PO.CANCELLED.value
        or all_lines_cancelled
        or (bool(pdos) and all(p.status == _PDO.CANCELLED.value for p in pdos))
    )
    fulfilled_equivalent = po.status == _PO.FULFILLED.value or (capped and uncapped_target == _PO.FULFILLED)
    invoice_condition = kind in _NO_INVOICE_KINDS or fully_invoiced
    resolved = cancelled
    if not resolved and fulfilled_equivalent and invoice_condition:
        if kind in _SELF_REPORTED_DELIVERY_KINDS:
            window_over = po.fulfilled_at is not None and now >= po.fulfilled_at + _DELIVERY_SIGNAL_WINDOW
            resolved = delivered_signal or window_over
        else:
            resolved = True
    result.resolved = resolved

    today = now.date()
    package_facts = [
        _package_facts(
            pkg,
            today=today,
            resolved=resolved,
            distributor_eta=pkg.distributor_order.estimated_delivery_date if pkg.distributor_order_id else None,
        )
        for pkg in packages
    ]
    fulfilment = ts.fulfilment_label(_PO(po.status))
    # An unconfirmed mapping caps the stored status, but the rollup still sees the evidence; its state is then capped
    # at in_transit below.
    rollup_fulfilment = ts.FULFILMENT_SHIPPED if capped and uncapped_target == _PO.FULFILLED else fulfilment
    rollup = ts.tracking_rollup(
        rollup_fulfilment,
        list(facts.values()),
        package_facts,
        shipped_on=po.fulfilled_at.date() if po.fulfilled_at else None,
        polling_stopped=resolved,
        today=today,
    )
    state = rollup.state
    if capped and state in (ts.STATE_DELIVERED, ts.STATE_DELIVERY_NOT_TRACKED):
        state = ts.STATE_IN_TRANSIT
    eta = rollup.eta
    if eta is None and state in (ts.STATE_AWAITING_SHIPMENT, ts.STATE_IN_TRANSIT):
        etas = [
            p.estimated_delivery_date
            for p in live_pdos
            if p.estimated_delivery_date and p.delivery_status != "delivered"
        ]
        eta = min(etas) if etas else None
    summary = dict(rollup.summary)
    if baseline:
        summary[_BASELINE_KEY] = sorted(baseline)[:_BASELINE_MAX]
    update_fields: typing.Dict[str, typing.Any] = {
        "tracking_state": state,
        "has_backorder": rollup.has_backorder,
        "tracking_eta": eta,
        "tracking_delivered_at": rollup.delivered_at if state == ts.STATE_DELIVERED else None,
        "tracking_summary": summary,
        "tracking_updated_at": now,
    }
    if resolved and po.tracking_resolved_at is None:
        update_fields["tracking_resolved_at"] = now
    src_models.PurchaseOrder.objects.filter(pk=po.pk).update(**update_fields)
    result.fulfilment = fulfilment
    result.tracking_state = state
    result.has_backorder = rollup.has_backorder
    logger.info(
        "{} purchase_order_id={} status {}->{} state={} unmatched dist/po lines={}/{} events+={} resolved={}".format(
            _LOG_PREFIX,
            po.id,
            result.po_status_before,
            result.po_status,
            state,
            result.unmatched_distributor_lines,
            result.unmatched_po_lines,
            result.events_created,
            resolved,
        )
    )
    return result


_CARRIER_LIVE_STATUSES = ("label_created", "in_transit", "out_for_delivery", "exception")
# carrier_stopped_reason values after which the carrier no longer tracks the box (the rest: delivered, not_in_plan)
_CARRIER_ENDED_REASONS = ("expired", "not_found", "invalid")


def carrier_watches(pkg: src_models.OrderPackage) -> bool:
    """The carrier tracks this box for us: carrier tracking is on, its carrier is one we poll, its number is valid and
    polling did not end without an answer (not found, expired, invalid) or for the plan. Only the carrier then says
    it is delivered: distributors report "delivered" too early (Meyer's DeliveryETA reads "Delivered" once FedEx has
    the label, order C002210100, before the pickup)."""
    # Imported here: the registry reads settings at call time; carrier_tracking imports this module.
    from src.integrations.carrier_tracking import registry as carrier_registry
    from src.integrations.services import carrier_tracking

    return (
        bool(settings.CARRIER_TRACKING_ENABLED)
        and pkg.carrier_code in carrier_registry.tracked_carrier_codes()
        and carrier_tracking.valid_number(pkg.tracking_number)
        and not (
            pkg.carrier_stopped_at is not None
            and pkg.carrier_stopped_reason in _CARRIER_ENDED_REASONS + ("not_in_plan",)
        )
    )


def distributor_delivered(pkg: src_models.OrderPackage) -> bool:
    """The distributor reports the box delivered."""
    return pkg.distributor_delivered_at is not None or pkg.distributor_status == "delivered"


def _package_delivered(pkg: src_models.OrderPackage) -> bool:
    """A delivered signal from the carrier, or from the distributor for a box no carrier tracks for us (OQ-10)."""
    if pkg.carrier_delivered_at is not None or pkg.carrier_status == "delivered":
        return True
    return distributor_delivered(pkg) and not carrier_watches(pkg)


def _package_facts(
    pkg: src_models.OrderPackage,
    *,
    today: datetime.date,
    resolved: bool,
    distributor_eta: typing.Optional[datetime.date],
) -> ts.PackageFacts:
    """The rollup facts of one box from everything stored about it: the carrier's latest status while we still poll
    it (UPS/FedEx, not stopped), else the distributor's in-transit word. A box whose carrier polling stopped without
    a delivered signal (not found three times, or older than 30 days) is no longer carrier-tracked; with the
    distributor also done (``resolved``) it is "delivery not tracked" (OQ-10)."""
    # Imported here: the registry reads settings at call time (Shippo adds USPS and OnTrac).
    from src.integrations.carrier_tracking import registry as carrier_registry

    polled_code = pkg.carrier_code in carrier_registry.tracked_carrier_codes()
    # While carrier tracking is off, the carrier fields are not read (Phase 1 box state; AC-14): only a stored
    # "delivered" still counts, so switching the flag never un-delivers a box.
    use_carrier = polled_code and bool(settings.CARRIER_TRACKING_ENABLED)
    # A box stopped as not_in_plan (company without order tracking) or delivered was never polled out: not a stop.
    carrier_stopped = (
        use_carrier and pkg.carrier_stopped_at is not None and pkg.carrier_stopped_reason in _CARRIER_ENDED_REASONS
    )
    carrier_known = polled_code and not carrier_stopped
    live = use_carrier and not carrier_stopped and pkg.carrier_status in _CARRIER_LIVE_STATUSES
    signal = pkg.carrier_status if live else None
    if signal is None and pkg.distributor_status == "in_transit":
        signal = "in_transit"
    delivered = _package_delivered(pkg)
    state = ts.package_state(
        signal=signal,
        delivered=delivered,
        carrier_tracked=carrier_known,
        # No ship date reported (a Meyer truck): the day we first stored the box, so it still ages into
        # "delivery not tracked".
        ship_date=pkg.ship_date or (pkg.created_at.date() if pkg.created_at else None),
        polling_stopped=resolved and (not polled_code or carrier_stopped),
        today=today,
        live_carrier=live,
    )
    eta = pkg.carrier_eta if pkg.carrier_eta and not delivered and live else distributor_eta
    delivered_at = pkg.carrier_delivered_at or (pkg.distributor_delivered_at if delivered else None)
    return ts.PackageFacts(state=state, eta=eta, delivered_at=delivered_at)


# ---------------------------------------------------------------------------
# External orders (placed outside the app): evidence -> fulfillment_state, packages, events, rollup
# ---------------------------------------------------------------------------

EXTERNAL_TRACKED_KINDS = frozenset({_K.TURN_14.value, _K.KEYSTONE.value, _K.MEYER.value, _K.PREMIER_PERFORMANCE.value})


def _meyer_order_entry(row: src_models.ExternalPurchaseOrder, raw: typing.Dict) -> typing.Dict:
    """The SalesOrderDetail-shaped dict ``meyer.build_tracked_status`` reads: the stored detail when the order was
    enriched, else rebuilt from the listing header; the stored status adds Delivered and Invoiced."""
    detail = raw.get("sales_order_detail")
    if isinstance(detail, dict):
        order = dict(detail)
    else:
        header = ((raw.get("rows") or [{}])[0]) if isinstance(raw.get("rows"), list) else {}
        order = {
            "ShipMethod": header.get("ShipMethod") or row.ship_method,
            "CreateDate": header.get("CreateDate"),
            "Tracking": [t.get("tracking_number") for t in row.tracking or []],
        }
    order["OrderNumber"] = row.distributor_order_number
    status = (row.distributor_status or "").strip().lower()
    if status in ("invoiced", "delivered"):
        order["Invoiced"] = "Yes"
    if status == "delivered":
        order["DeliveryETA"] = "Delivered"
    return order


def _meyer_invoices_cover_order(raw: typing.Dict) -> bool:
    """Meyer's listing rows of an invoiced order carry the invoiced lines (ItemNumber, Quantity); SalesOrderDetail
    Items carry the ordered ones. Covered: every ordered item is invoiced at least as many times as ordered. Without
    the detail, the invoiced lines are the order."""
    invoiced: typing.Dict[str, decimal.Decimal] = {}
    for line in raw.get("rows") if isinstance(raw.get("rows"), list) else []:
        item = (line.get("ItemNumber") or "").strip()
        if item:
            invoiced[item] = invoiced.get(item, decimal.Decimal(0)) + decimal.Decimal(str(line.get("Quantity") or 0))
    if not invoiced:
        return False
    detail = raw.get("sales_order_detail")
    ordered: typing.Dict[str, decimal.Decimal] = {}
    for item in (detail.get("Items") if isinstance(detail, dict) else None) or []:
        number = (item.get("ItemNumber") or "").strip()
        if number:
            ordered[number] = ordered.get(number, decimal.Decimal(0)) + decimal.Decimal(str(item.get("Quantity") or 0))
    return all(invoiced.get(number, decimal.Decimal(0)) >= quantity for number, quantity in ordered.items())


def external_status_from_row(
    row: src_models.ExternalPurchaseOrder, kind: int
) -> typing.Optional[order_base.DistributorOrderStatus]:
    """The same ``DistributorOrderStatus`` the app-placed path builds, from what the external row stored
    (``raw_response``, ``tracking``). None when the stored data has no evidence; no distributor call is made."""
    from src.integrations.orders import keystone as keystone_orders
    from src.integrations.orders import meyer as meyer_orders
    from src.integrations.orders import premier as premier_orders
    from src.integrations.orders import turn_14 as turn_14_orders

    raw = row.raw_response if isinstance(row.raw_response, dict) else {}
    number = row.distributor_order_number
    if kind == _K.TURN_14.value:
        entry = raw if "attributes" in raw else None
        if entry is not None and turn_14_orders.invoices_cover_entry(entry, raw.get("invoices") or []):
            # The stored open entry was last refreshed before the rest shipped: the invoices now cover every line.
            entry = {**entry, "attributes": {**entry["attributes"], "status": "Closed"}}
        return turn_14_orders.build_distributor_order_status(number, entry, raw.get("invoices") or [])
    if kind == _K.KEYSTONE.value:
        rows = raw.get("rows") if isinstance(raw.get("rows"), list) else []
        return keystone_orders.build_tracked_status(rows[0].get("EKORD#"), rows) if rows else None
    if kind == _K.MEYER.value:
        if not raw:
            return None
        status = meyer_orders.build_tracked_status(
            _meyer_order_entry(row, raw),
            raw.get("sales_tracking") if isinstance(raw.get("sales_tracking"), list) else [],
        )
        status.fully_invoiced = _meyer_invoices_cover_order(raw)
        return status
    if kind == _K.PREMIER_PERFORMANCE.value:
        if raw.get("invoices"):
            # Built from invoices: the invoiced lines are the order (an invoice is raised at shipment).
            invoices = [premier_orders.PremierOrderAdapter._parse_invoice(i) for i in raw["invoices"]]
            shipped: typing.Dict[str, int] = {}
            for invoice in invoices:
                for item in invoice.line_items:
                    if item.part_number:
                        shipped[item.part_number] = shipped.get(item.part_number, 0) + _int(item.quantity)
            lines = [
                order_base.FulfillmentLine(part_key=k, part_number=k, quantity=q, quantity_shipped=q)
                for k, q in shipped.items()
                if q > 0
            ]
            packages = [
                order_base.PackageInfo(
                    tracking_number=t.get("tracking_number"), carrier_raw=t.get("carrier"), delivery_status="in_transit"
                )
                for t in row.tracking or []
            ]
            return order_base.DistributorOrderStatus(
                distributor_order_number=number,
                status_code=row.distributor_status or "Invoice",
                tracking_numbers=[p.tracking_number for p in packages],
                raw_response=None,
                lines=lines,
                packages=packages,
                events=order_base.invoice_events(invoices),
                closed=True,
                fully_invoiced=bool(lines) or None,
            )
        entries = raw.get("tracking")
        if isinstance(entries, dict):  # an enriched row stores the tracking row itself under "tracking"
            entries = entries.get("tracking")
        full_order = raw.get("order") if isinstance(raw.get("order"), dict) else None
        status = premier_orders.build_tracked_status(
            number, entries if isinstance(entries, list) else [], full_order, None
        )
        status.fully_invoiced = None
        return status
    return None


def external_fulfillment_state(
    kind: int, status: order_base.DistributorOrderStatus, row: src_models.ExternalPurchaseOrder
) -> typing.Optional[str]:
    """confirmed | partially_shipped | shipped | cancelled | None (unknown evidence), per the external mapping table
    (plan, Status vocabulary). Per-line distributors (Turn 14, Keystone, Premier) decide on line quantities; Meyer
    (no line detail) on its invoice: Meyer invoices an order the day it ships (its "Delivered" means the same)."""
    raw_status = (row.distributor_status or "").strip().lower()
    if raw_status in ("cancelled", "canceled"):
        return ts.FULFILMENT_CANCELLED
    if kind == _K.MEYER.value:
        if raw_status in ("delivered", "invoiced") or status.fully_invoiced or status.closed:
            return ts.FULFILMENT_SHIPPED
        if status.tracking_numbers or status.closed:
            return ts.FULFILMENT_PARTIALLY_SHIPPED
        return ts.FULFILMENT_CONFIRMED if raw_status in ("open", "invoiced", "") and row.raw_response else None
    lines = list(status.lines or [])
    if kind == _K.PREMIER_PERFORMANCE.value and not lines and not status.tracking_numbers:
        return None
    if kind == _K.PREMIER_PERFORMANCE.value and not (row.raw_response or {}).get("invoices"):
        if not isinstance(row.raw_response.get("order"), dict) or not row.raw_response["order"].get("salesOrderLines"):
            # Shipments without the sales order: the ordered quantities are unknown.
            return ts.FULFILMENT_PARTIALLY_SHIPPED if status.tracking_numbers else None
    if not lines:
        return None
    live = [line for line in lines if _int(line.quantity) - _int(line.quantity_cancelled) > 0]
    if not live:
        return ts.FULFILMENT_CANCELLED
    shipped = [_int(line.quantity_shipped) for line in live]
    if all(s >= _int(line.quantity) - _int(line.quantity_cancelled) for s, line in zip(shipped, live)) and any(shipped):
        return ts.FULFILMENT_SHIPPED
    return ts.FULFILMENT_PARTIALLY_SHIPPED if any(shipped) else ts.FULFILMENT_CONFIRMED


def apply_external_evidence(
    row: src_models.ExternalPurchaseOrder, kind: int, now: datetime.datetime, record_seen: bool = True
) -> typing.Optional[str]:
    """Derive and store the fulfilment, packages, events and rollup of one external order from its stored evidence
    (tracked plans only; the caller checks the plan). Idempotent: events and packages are keyed. Returns the
    ``fulfillment_state`` written (None when the evidence is unknown; the other columns are then left as they are)."""
    status = external_status_from_row(row, kind)
    if status is None:
        return None
    state = external_fulfillment_state(kind, status, row)
    distributor_name = row.company_provider.provider.name
    summary_before = row.tracking_summary if isinstance(row.tracking_summary, dict) else {}
    baseline: typing.Set[str] = set(summary_before.get(_BASELINE_KEY) or [])
    with transaction.atomic():
        packages = upsert_packages(None, None, status.packages, distributor_name, external=row)
        _record_events(
            None,
            None,
            status.events,
            distributor_name,
            packages,
            now,
            seen_events_cutoff() if record_seen else None,
            row.tracking_updated_at is not None,
            baseline,
            external=row,
        )
        today = now.date()
        # Every stored box, not only the ones this report named: a box can also come from the supplier's email.
        package_facts = [
            _package_facts(pkg, today=today, resolved=False, distributor_eta=status.estimated_delivery_date)
            for pkg in row.packages.all()
        ]
        line_facts = [
            ts.LineFacts(
                ordered=_int(line.quantity),
                shipped=_int(line.quantity_shipped),
                backordered=_int(line.quantity_backordered),
                cancelled=_int(line.quantity_cancelled),
                estimated_ship_date=line.estimated_ship_date,
                has_quantities=True,
            )
            for line in status.lines or []
        ]
        invoiced = [
            e.occurred_at for e in status.events or [] if e.kind == src_enums.OrderEventKind.INVOICED and e.occurred_at
        ]
        rollup = ts.tracking_rollup(
            state,
            line_facts,
            package_facts,
            shipped_on=max(invoiced).date() if invoiced else row.discovered_at.date() if row.discovered_at else None,
            polling_stopped=state == ts.FULFILMENT_SHIPPED and kind in (_K.TURN_14.value, _K.PREMIER_PERFORMANCE.value),
            today=today,
        )
        summary = dict(rollup.summary)
        if baseline:
            summary[_BASELINE_KEY] = sorted(baseline)[:_BASELINE_MAX]
        # No delivery signal exists for Turn 14 and Premier, and an order is complete once shipped; the others stop
        # being re-checked when delivered (or after the age window, applied by the caller's selection).
        resolved = state == ts.FULFILMENT_CANCELLED or (
            state == ts.FULFILMENT_SHIPPED
            and (
                kind in (_K.TURN_14.value, _K.PREMIER_PERFORMANCE.value)
                or rollup.state in (ts.STATE_DELIVERED, ts.STATE_DELIVERY_NOT_TRACKED)
            )
        )
        update = {
            "fulfillment_state": state,
            "tracking_state": rollup.state,
            "has_backorder": rollup.has_backorder,
            "tracking_eta": rollup.eta,
            "tracking_delivered_at": rollup.delivered_at if rollup.state == ts.STATE_DELIVERED else None,
            "tracking_summary": summary,
            "tracking_updated_at": now,
        }
        if resolved and row.tracking_resolved_at is None:
            update["tracking_resolved_at"] = now
        src_models.ExternalPurchaseOrder.objects.filter(pk=row.pk).update(**update)
        for name, value in update.items():
            setattr(row, name, value)
    return state


# ---------------------------------------------------------------------------
# Email orders (found only in the company's mailbox; src.api.services.order_emails)
# ---------------------------------------------------------------------------

_EMAIL_CONFIRMED_KINDS = frozenset(
    {
        src_enums.OrderEventKind.ORDERED.value,
        src_enums.OrderEventKind.CONFIRMED.value,
        src_enums.OrderEventKind.BACKORDERED.value,
        src_enums.OrderEventKind.INVOICED.value,
    }
)
_EMAIL_SHIPPED_KINDS = frozenset(
    {
        src_enums.OrderEventKind.PACKAGE_SHIPPED.value,
        src_enums.OrderEventKind.OUT_FOR_DELIVERY.value,
        src_enums.OrderEventKind.PACKAGE_DELIVERED.value,
    }
)


def apply_email_evidence(row: src_models.ExternalPurchaseOrder, now: datetime.datetime) -> typing.Optional[str]:
    """The fulfilment and rollup of an email order from its stored events and boxes (the events and boxes are written
    by order_emails). Cancelled when a cancellation was read; shipped once a box or a shipping, out-for-delivery or
    delivered email exists; else confirmed. Backordered while the latest backorder is newer than the latest shipment.
    A delivered email without a tracking number makes the order delivered. Returns ``fulfillment_state``."""
    events = list(row.events.order_by("sort_at", "id"))
    packages = list(row.packages.all())
    kinds = [e.kind for e in events]
    if src_enums.OrderEventKind.CANCELLED.value in kinds:
        state = ts.FULFILMENT_CANCELLED
    elif packages or any(k in _EMAIL_SHIPPED_KINDS for k in kinds):
        state = ts.FULFILMENT_SHIPPED
    elif any(k in _EMAIL_CONFIRMED_KINDS for k in kinds):
        state = ts.FULFILMENT_CONFIRMED
    else:
        state = None
    if state is None:
        return None
    last_backorder = max(
        (e.sort_at for e in events if e.kind == src_enums.OrderEventKind.BACKORDERED.value), default=None
    )
    shipped = [e.sort_at for e in events if e.kind in _EMAIL_SHIPPED_KINDS]
    has_backorder = state != ts.FULFILMENT_CANCELLED and bool(
        last_backorder and (not shipped or last_backorder > max(shipped))
    )
    today = now.date()
    package_facts = [
        _package_facts(pkg, today=today, resolved=False, distributor_eta=row.estimated_delivery_date)
        for pkg in packages
    ]
    shipped_on = min(shipped).date() if shipped else None
    rollup = ts.tracking_rollup(state, [], package_facts, shipped_on=shipped_on, today=today)
    rollup_state, delivered_at = rollup.state, rollup.delivered_at
    delivered_events = [e for e in events if e.kind == src_enums.OrderEventKind.PACKAGE_DELIVERED.value]
    if (
        state == ts.FULFILMENT_SHIPPED
        and not packages
        and delivered_events
        and rollup_state in (ts.STATE_IN_TRANSIT, ts.STATE_DELIVERY_NOT_TRACKED)
    ):
        rollup_state, delivered_at = ts.STATE_DELIVERED, delivered_events[-1].occurred_at
    if has_backorder and state != ts.FULFILMENT_CANCELLED and rollup_state in (ts.STATE_DELIVERED, None):
        rollup_state = ts.STATE_AWAITING_SHIPMENT
    summary = dict(rollup.summary)
    update = {
        "fulfillment_state": state,
        "tracking_state": rollup_state,
        "has_backorder": has_backorder,
        "tracking_eta": rollup.eta or (row.estimated_delivery_date if rollup_state != ts.STATE_DELIVERED else None),
        "tracking_delivered_at": delivered_at if rollup_state == ts.STATE_DELIVERED else None,
        "tracking_summary": summary,
        "tracking_updated_at": now,
    }
    resolved = state == ts.FULFILMENT_CANCELLED or rollup_state in (ts.STATE_DELIVERED, ts.STATE_DELIVERY_NOT_TRACKED)
    update["tracking_resolved_at"] = (row.tracking_resolved_at or now) if resolved else None
    src_models.ExternalPurchaseOrder.objects.filter(pk=row.pk).update(**update)
    for name, value in update.items():
        setattr(row, name, value)
    return state
