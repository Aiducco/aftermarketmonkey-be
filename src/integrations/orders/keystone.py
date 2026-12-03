"""
KeystoneOrderAdapter — DistributorOrderAdapter implementation for Keystone Automotive's SOAP
Electronic Order Web Service. Wraps
``src.integrations.clients.keystone.order_client.KeystoneOrderApiClient``.

SAFETY: submit_order() places a REAL order against Keystone. It must only ever be invoked from
an explicit, user-approved submission — never from exploratory/dev code, automated tests, or
ad-hoc scripts. See ``src/integrations/orders/turn_14.py`` for the reference adapter this
mirrors.

Not yet handled: Keystone kits (``GetKitComponents``) — two separate, confirmed-live gaps, not
one:
  1. Quote time: GetShippingOptionsMultiplePartsPerWarehouse rejects a kit VCPN outright --
     PartsData returns PartMessage "'[vcpn]' is a kit.  Kits are not supported by this method"
     and no PartsQuantityPerWarehouse/Warehouse_* rows at all for it. Already handled correctly
     by get_shipping_quote's generic PartsData-error path below (no special-casing needed): it
     synthesizes a quantity_available=0 line carrying that raw message as a flag, same as any
     other per-part error (blocked/insufficient qty/case-qty).
  2. Submit time: a kit VCPN submitted through ShipOrderDropShipMultipleParts is silently
     exploded server-side into its component line items, which this adapter does not attempt to
     reconcile against our own line items.
Out of scope until kit SKUs are actually sold through this path.
"""
import datetime
import decimal
import logging
import typing

from django.core.cache import cache

from src import enums as src_enums
from src import models as src_models
from src.integrations import credentials as credentials_helper
from src.integrations.clients.keystone import exceptions as keystone_client_exceptions
from src.integrations.clients.keystone.order_client import (
    VCPN_REGEX,
    KeystoneOrderApiClient,
)
from src.integrations.orders import base
from src.integrations.orders import exceptions as order_exceptions

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[KEYSTONE-ORDER-ADAPTER]"

# Keystone's own "List of Common Shipping Service Levels" reference table — their docs
# explicitly say it "is not exhaustive" and to confirm actual availability via a shipping quote;
# there's no independent "list all methods" endpoint (unlike Turn14's GET /shipping).
_COMMON_SHIPPING_METHODS = [
    base.ShippingMethod(code="U01", name="UPS Ground Commercial", carrier_name="UPS"),
    base.ShippingMethod(code="U11", name="UPS Ground", carrier_name="UPS"),
    base.ShippingMethod(code="F11", name="FedEx 2 Day Economy", carrier_name="FedEx"),
    base.ShippingMethod(code="F06", name="FedEx Standard Overnight", carrier_name="FedEx"),
    base.ShippingMethod(code="LTL", name="LTL Truck", carrier_name="Freight"),
    base.ShippingMethod(code="K06", name="Keystone Truck Run", carrier_name="Keystone"),
    base.ShippingMethod(code="P02", name="Purolator Ground", carrier_name="Purolator"),
    base.ShippingMethod(code="UPM", name="USPS Priority Mail", carrier_name="USPS"),
]

# GetOrderHistory rows whose EKORD# holds one of these means "no matching order", not a real PO.
_ORDER_HISTORY_ERROR_VALUES = {"NoData", "BadDate", "BadInDt"}

# EKSTAT's documented progression (RCV ORD -> ORDER -> PICK -> PACKAGE/XDOCK -> OUT4DLV ->
# INVOICE -> CANCEL) mapped to DistributorOrderStatus.delivery_status's normalized vocabulary.
# Left unmapped (None) for the earlier stages (RCV ORD/ORDER/PICK) — Keystone's own status_code
# already carries the raw stage for those; INVOICE means billed, not confirmed delivered, so it
# stays unmapped too rather than guessed as "delivered".
_EKSTAT_DELIVERY_STATUS = {
    "PACKAGE": "in_transit",
    "XDOCK": "in_transit",
    "OUT4DLV": "in_transit",
    "CANCEL": "cancelled",
}
# EKSTAT values from which EKDATE (that row's transaction date) is a reasonable ship_date proxy
# — Keystone gives no dedicated ship-date field, only the date of each status transition.
_EKSTAT_SHIPPED_STAGES = {"PACKAGE", "XDOCK", "OUT4DLV", "INVOICE"}

# EKSTAT's full documented vocabulary, split into open (still progressing through fulfillment)
# vs. terminal (INVOICE/CANCEL are the only two stages that end an order for either customer
# type) — used by translate_order_status to normalize onto src.enums.DistributorOrderRawStatus,
# the same OPEN/CLOSED vocabulary Turn14's own literal status string is normalized onto.
_EKSTAT_OPEN_STAGES = {"RCV ORD", "ORDER", "PICK", "PACKAGE", "XDOCK", "OUT4DLV"}
_EKSTAT_TERMINAL_STAGES = {"INVOICE", "CANCEL"}

# Keystone's own "List of Active Warehouses" reference table — the same warehouse-number
# strings GetShippingOptionsMultiplePartsPerWarehouse's "Warehouse" column and its dynamically
# named "Warehouse_<name>_<number>" rate tables use (see get_shipping_quote below). "City, ST"
# to match the convention Turn14's warehouse_name already uses.
_WAREHOUSE_NAMES = {
    "1": "Exeter, PA",
    "14": "Kansas City, KS",
    "25": "Eastvale, CA",
    "30": "Atlanta, GA",
    "45": "Spokane, WA",
    "50": "Flower Mound, TX",
    "55": "Dallas, TX",
    "60": "Brownstown, MI",
    "70": "Ocoee, FL",
}

# Same "List of Active Warehouses" table's "Name" column -- the region label GetOrderHistory's
# EKSWHS doesn't itself carry, used only by decode_and_merge_order_history's human-readable
# "warehouse" field (e.g. "70 - Florida (Ocoee, FL)"), not by anything that keys off warehouse
# codes elsewhere in this file (those all use _WAREHOUSE_NAMES's plain "City, ST" directly).
_WAREHOUSE_REGION_NAMES = {
    "1": "East",
    "14": "Midwest",
    "25": "California",
    "30": "Southeast",
    "45": "Pacific Northwest",
    "50": "Texas",
    "55": "TexasDFW",
    "60": "Great Lakes",
    "70": "Florida",
}

# EKSVIA's documented examples (GetOrderHistory's own field description) -- not exhaustive per
# the docs, but the only ship-method codes Keystone actually documents.
_SHIP_VIA_NAMES = {
    "2": "Fedex",
    "3": "UPS",
    "6": "Keystone Truck Run",
}

# EKSTAT's full documented vocabulary (both KAO Drop Ship and KAO Jobber customer types --
# distinct stage names never collide across the two, so one combined mapping is safe) --
# see _EKSTAT_OPEN_STAGES/_EKSTAT_TERMINAL_STAGES above for the same vocabulary's OPEN/CLOSED
# classification.
_EKSTAT_DESCRIPTIONS = {
    "RCV ORD": "Order received by the order processor",
    "ORDER": "Processing has begun",
    "PICK": "Item/quantity picked at the warehouse; pick sheet printed",
    "PACKAGE": "Label for 3rd party carrier printed and placed on the box containing all items",
    "XDOCK": "Product has arrived at the cross dock",
    "OUT4DLV": "Product has been physically placed in a KAO cube van, en route for delivery",
    "INVOICE": "Invoice has been generated",
    "CANCEL": "Order has been cancelled",
    # Undocumented by the SDK, whose status lists stop at INVOICE/CANCEL -- but real:
    # measured on 8 live rows across Trident's two accounts, Aug-Nov 2026. Description
    # only; deliberately NOT added to _EKSTAT_OPEN_STAGES/_EKSTAT_TERMINAL_STAGES or
    # _EKSTAT_DELIVERY_STATUS, since those drive the order-status logic for orders we
    # placed and changing them is a separate decision from naming the stage.
    "DELIVRD": "Delivered",
}

# Keystone's sentinel for "no estimate available" (seen on LTL quotes) — .NET's DateTime.MinValue
# serialized as a date, not a real delivery date.
_UNKNOWN_DATE_YEAR = 1

# CheckPriceBulk is rate-limited far more strictly than every other Keystone method (their docs:
# "should be used no more than once per hour" and warn of account suspension for overuse) — cache
# each VCPN's price for exactly that long, keyed per connection since price can vary by account.
# See KeystoneOrderAdapter._get_prices, the only caller of check_price_bulk.
_PRICE_CACHE_KEY = "keystone_price:{}:{}"  # (company_provider_id, vcpn)
_PRICE_CACHE_TTL_SECONDS = 3600
# Keystone's own documented cap on how many VCPNs one CheckPriceBulk call accepts.
_PRICE_BULK_CHUNK_SIZE = 12


def _days_in_transit(order_date: typing.Optional[str], thru_delivery: typing.Optional[str]) -> typing.Optional[int]:
    """Keystone gives an OrderDate (order-placement cutoff) and a ThruDelivery (upper bound of
    the estimated delivery window) per ship option, not a transit-day count directly — derive
    one the same way Turn14's days_in_transit is used (days from placing the order to
    delivery). Returns None when either date is missing or is Keystone's "unknown" sentinel
    (0001-01-01, seen on LTL quotes with no estimate)."""
    order = _parse_keystone_date(order_date)
    thru = _parse_keystone_date(thru_delivery)
    if not order or not thru or order.year == _UNKNOWN_DATE_YEAR or thru.year == _UNKNOWN_DATE_YEAR:
        return None
    delta = (thru - order).days
    return delta if delta >= 0 else None


def _parse_int(value: typing.Optional[str]) -> int:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return 0


def _parse_decimal(value: typing.Optional[str]) -> typing.Optional[decimal.Decimal]:
    if value in (None, ""):
        return None
    try:
        return decimal.Decimal(str(value).strip())
    except decimal.InvalidOperation:
        return None


def _parse_keystone_date(value: typing.Optional[str]) -> typing.Optional[datetime.date]:
    if not value:
        return None
    try:
        return datetime.date.fromisoformat(value[:10])
    except ValueError:
        return None


def _parse_keystone_delivery_date(value: typing.Optional[str]) -> typing.Optional[datetime.date]:
    """Same as _parse_keystone_date, but treats Keystone's "unknown estimate" sentinel
    (0001-01-01, seen on LTL quotes) as no date at all, rather than leaking a garbage year-1
    date through to the FE."""
    parsed = _parse_keystone_date(value)
    return None if parsed and parsed.year == _UNKNOWN_DATE_YEAR else parsed


def _is_real_ship_option(row: typing.Dict[str, typing.Any]) -> bool:
    """
    Keystone's warehouse rate tables occasionally include a placeholder row alongside the real
    options — e.g. ``{"ShipVia": "3", "Description": "", "ServiceLevel": "U01",
    "TotalFreightCharge": "0"}`` with no ``ThruDelivery``/``FromDelivery``/``OrderDate`` at all
    (confirmed against a live quote). Distinguish this from a legitimate LTL quote, which also
    has no *usable* delivery estimate but represents that with the "unknown date" sentinel
    (``0001-01-01``, handled by ``_parse_keystone_delivery_date``) while still including a real
    ``ThruDelivery`` key — the placeholder is missing the key entirely, not just its value.
    """
    return "ThruDelivery" in row


def _billable_quantity(ship_flag: str, quantity_available: int, quantity_backordered: int) -> int:
    """
    The quantity this warehouse-split should actually be priced/charged for. "Not orderable"
    (ShipFlag X) is a hard cancellation — Keystone will never ship or bill for that quantity —
    unlike a genuine backorder (ShipFlag B), which the distributor still charges for once it
    ships. Without this distinction, ``quantity_available or quantity_backordered`` (the naive
    "whichever is nonzero" pick) would price a cancelled quantity exactly like a backordered
    one, silently inflating po.subtotal/total for units that will never actually be billed.
    """
    if ship_flag == "X":
        return 0
    return quantity_available or quantity_backordered


def _filter_options(
    options: typing.List[base.ShipOption], ship_method: typing.Optional[str]
) -> typing.List[base.ShipOption]:
    if not ship_method:
        return options
    filtered = [o for o in options if o.service_level_code == ship_method]
    return filtered or options


def translate_order_status(ekstat: typing.Optional[str]) -> typing.Optional["src_enums.DistributorOrderRawStatus"]:
    """
    Keystone has no single OPEN/CLOSED field of its own — GetOrderHistory's EKSTAT is a
    multi-stage progression instead (see _EKSTAT_OPEN_STAGES/_EKSTAT_TERMINAL_STAGES). This
    collapses that progression onto the same OPEN/CLOSED vocabulary Turn14's own literal status
    string is normalized onto (src.enums.DistributorOrderRawStatus): INVOICE/CANCEL (the only
    two terminal stages, for either KAO Drop Ship or KAO Jobber customers) map to CLOSED, every
    earlier stage maps to OPEN. Unknown/empty values return None rather than guessing.
    """
    if not ekstat:
        return None
    normalized = ekstat.strip().upper()
    if normalized in _EKSTAT_TERMINAL_STAGES:
        return src_enums.DistributorOrderRawStatus.CLOSED
    if normalized in _EKSTAT_OPEN_STAGES:
        return src_enums.DistributorOrderRawStatus.OPEN
    return None


def _none_if_zero(value: typing.Optional[str]) -> typing.Optional[str]:
    """EKKEY#/EKINV# come back as "0" until Keystone actually assigns a real internal order/
    invoice number -- "0" isn't a real id, so it's presented as absent rather than the literal
    string "0"."""
    return None if value in (None, "", "0") else value


# -- Shared with the discovery side ---------------------------------------------------------
# decode_warehouse/decode_ship_method/decode_status are public because
# src.integrations.orders.history_readers.keystone needs the SAME decoding for orders we did
# NOT place. A Keystone order has to read identically whichever way it reached us, and a second
# copy of these tables is how the two screens start disagreeing about what "PACKAGE" means.


def decode_warehouse(code: typing.Optional[str]) -> typing.Optional[str]:
    if not code:
        return None
    region = _WAREHOUSE_REGION_NAMES.get(code)
    city_state = _WAREHOUSE_NAMES.get(code)
    if region and city_state:
        return "{} - {} ({})".format(code, region, city_state)
    return "{} - {}".format(code, city_state) if city_state else code


def decode_ship_method(code: typing.Optional[str]) -> typing.Optional[str]:
    if not code:
        return None
    name = _SHIP_VIA_NAMES.get(code)
    return "{} - {}".format(code, name) if name else code


def decode_status(code: typing.Optional[str]) -> typing.Optional[str]:
    if not code:
        return None
    description = _EKSTAT_DESCRIPTIONS.get(code)
    return "{} - {}".format(code, description) if description else code


def _decode_order_history_timestamp(date: typing.Optional[str], time_: typing.Optional[str]) -> typing.Optional[str]:
    """EKDATE (YYYYMMDD) + EKTIME (HHMMSS, no leading zero before 10 AM per the docs) -> a
    zero-padded "YYYY-MM-DD HH:MM:SS" string -- zero-padding EKTIME first means these strings
    also sort correctly as plain strings, which _merge_order_history_rows relies on."""
    if not date or len(date) != 8:
        return None
    padded_time = (time_ or "").zfill(6)
    return "{}-{}-{} {}:{}:{}".format(
        date[0:4], date[4:6], date[6:8], padded_time[0:2], padded_time[2:4], padded_time[4:6]
    )


def _decode_order_history_row(row: typing.Dict[str, str]) -> typing.Dict[str, typing.Any]:
    """One raw GetOrderHistory row -> the human-readable shape used throughout the PO detail
    API and processed_order (see decode_and_merge_order_history)."""
    vend = row.get("EKVEND", "")
    part = row.get("EKPART", "")
    return {
        "customer_number": row.get("EKCCUS") or None,
        "po_number": row.get("EKORD#") or None,
        "timestamp": _decode_order_history_timestamp(row.get("EKDATE"), row.get("EKTIME")),
        "vcpn": "{}-{}".format(vend, part) if vend or part else None,
        "quantity": _parse_int(row.get("EKXQTY")),
        "extended_price": _parse_decimal(row.get("EKEXTD")),
        "freight_charge": _parse_decimal(row.get("EKFRTD")),
        "warehouse": decode_warehouse(row.get("EKSWHS")),
        "ship_method": decode_ship_method(row.get("EKSVIA")),
        "tracking_number": row.get("EKTRCK") or None,
        "status": decode_status(row.get("EKSTAT")),
        "unit_price": _parse_decimal(row.get("EKPRIC")),
        "internal_order_number": _none_if_zero(row.get("EKKEY#")),
        "invoice_number": _none_if_zero(row.get("EKINV#")),
    }


def _merge_line_item_rows(decoded_rows: typing.List[typing.Dict[str, typing.Any]]) -> typing.Dict[str, typing.Any]:
    """Collapses one line item's full stage-by-stage row history down to a single entry: the
    most recent row as a base (its status/timestamp/etc are what's "current"), with any field
    that row left null backfilled from the most recent earlier row that had a value -- e.g.
    tracking_number is only ever populated on the PACKAGE-stage row, so without this it would
    disappear again once the line item reaches INVOICE."""
    ordered = sorted(decoded_rows, key=lambda r: r.get("timestamp") or "")
    merged = dict(ordered[-1])
    for field, value in merged.items():
        if value is not None:
            continue
        for earlier in reversed(ordered[:-1]):
            if earlier.get(field) is not None:
                merged[field] = earlier[field]
                break

    # freight_charge specifically flickers to a "0.00" placeholder on every intermediate stage
    # (only RCV ORD's initial estimate and INVOICE's final figure ever carry a real amount --
    # confirmed live: 4.00 -> 0.00 -> 0.00 -> 0.00 -> 3.99 for an invoiced PO), so unlike every
    # other field, 0.00 has to be treated the same as null here: a PO cancelled before ever
    # reaching INVOICE would otherwise report CANCEL's 0.00 instead of its real RCV ORD estimate.
    if merged.get("freight_charge") == decimal.Decimal("0"):
        for row in reversed(ordered):
            fee = row.get("freight_charge")
            if fee is not None and fee != decimal.Decimal("0"):
                merged["freight_charge"] = fee
                break
    return merged


def decode_and_merge_order_history(
    rows: typing.List[typing.Dict[str, str]]
) -> typing.List[typing.Dict[str, typing.Any]]:
    """GetOrderHistory returns one raw row per (line item, status transition) pair -- a 2-line
    PO that's reached INVOICE has 10 raw rows. This decodes every row into human-readable form
    (see _decode_order_history_row) and merges each line item's (grouped by vcpn) rows down to
    one entry via _merge_line_item_rows -- the shape stored in
    PurchaseOrderDistributorOrder.processed_order."""
    by_vcpn: typing.Dict[typing.Optional[str], typing.List[typing.Dict[str, typing.Any]]] = {}
    for row in rows:
        decoded = _decode_order_history_row(row)
        by_vcpn.setdefault(decoded.get("vcpn"), []).append(decoded)
    return [_merge_line_item_rows(group) for group in by_vcpn.values()]


def _to_float(value: typing.Any) -> typing.Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _ekstat_code(decoded_status: typing.Optional[str]) -> typing.Optional[str]:
    """processed_order's "status" is already the human-readable "{code} - {description}" string
    built by decode_status -- this pulls the raw EKSTAT code back out of it so it can be run
    back through translate_order_status/_EKSTAT_* lookups."""
    if not decoded_status:
        return None
    return decoded_status.split(" - ", 1)[0].strip()


# EKSTAT's stage progression collapsed onto the same "in_stock"/"backordered"/"shipped"/
# "confirmed" line-item vocabulary Turn14's parser uses (see turn_14.parse_order_raw_response)
# -- Keystone's GetOrderHistory has no distinct "backordered" stage of its own (that's a
# quote-time ShipFlag concept, not part of this progression), so every pre-shipment stage
# collapses to "confirmed" here rather than being guessed at.
_LINE_ITEM_STATUS_BY_EKSTAT = {
    "RCV ORD": "confirmed",
    "ORDER": "confirmed",
    "PICK": "confirmed",
    "PACKAGE": "shipped",
    "XDOCK": "shipped",
    "OUT4DLV": "shipped",
    "INVOICE": "shipped",
    "CANCEL": "cancelled",
}


def parse_processed_order(processed_order: typing.Optional[typing.List[typing.Dict]]) -> typing.Dict:
    """
    Maps PurchaseOrderDistributorOrder.processed_order (see decode_and_merge_order_history --
    Keystone's own per-line-item order history, already decoded/merged) into the purchase-order
    detail API's standardized distributor-order fields. Unlike Turn14, Keystone has no single
    order-level status/total/tracking record -- every field here is derived by joining across
    this order's line items instead (see turn_14.parse_order_raw_response for the Turn14
    equivalent read straight off raw_response).
    """
    empty = {
        "distributor_order_number": None,
        "distributor_status": None,
        "distributor_invoice_ids": [],
        "tracking": [],
        "total": None,
        "freight": None,
        "discount": None,
        "subtotal": None,
        "line_items": [],
    }
    if not processed_order:
        return empty

    line_items = []
    invoice_ids: typing.List[str] = []
    tracking: typing.List[typing.Dict] = []
    freight = None
    raw_statuses = []
    internal_order_number = None
    for row in processed_order:
        code = _ekstat_code(row.get("status"))
        raw_statuses.append(code)
        if internal_order_number is None and row.get("internal_order_number"):
            internal_order_number = row["internal_order_number"]
        line_items.append(
            {
                "part_number": row.get("vcpn"),
                "quantity": row.get("quantity"),
                "unit_price": _to_float(row.get("unit_price")),
                "line_total": _to_float(row.get("extended_price")),
                "warehouse_code": row.get("warehouse"),
                "status": _LINE_ITEM_STATUS_BY_EKSTAT.get(code) if code else None,
            }
        )

        invoice_number = row.get("invoice_number")
        if invoice_number and invoice_number not in invoice_ids:
            invoice_ids.append(invoice_number)

        tracking_number = row.get("tracking_number")
        if tracking_number:
            ship_method = row.get("ship_method") or ""
            method = ship_method.split(" - ", 1)[-1].strip() if " - " in ship_method else (ship_method or None)
            entry = {"tracking_number": tracking_number, "method": method}
            if entry not in tracking:
                tracking.append(entry)

        # freight_charge is an order-level charge repeated identically on every line row
        # (confirmed against a live 2-line order) -- take the first value seen, not a sum
        # across lines, to avoid multiplying it by the number of line items.
        if freight is None:
            row_freight = _to_float(row.get("freight_charge"))
            if row_freight is not None:
                freight = row_freight

    line_totals = [li["line_total"] for li in line_items if li["line_total"] is not None]
    subtotal = round(sum(line_totals), 2) if line_totals else None
    total = round(subtotal + freight, 2) if subtotal is not None and freight is not None else subtotal

    # Order-level status: CLOSED only once every line item has reached a terminal EKSTAT stage
    # (INVOICE/CANCEL) -- if any line item is still earlier in the pipeline, the order as a
    # whole is still OPEN. Same OPEN/CLOSED vocabulary translate_order_status already uses.
    translated = [translate_order_status(code) for code in raw_statuses if code]
    if translated and all(t == src_enums.DistributorOrderRawStatus.CLOSED for t in translated):
        distributor_status = src_enums.DistributorOrderRawStatus.CLOSED.name
    elif translated:
        distributor_status = src_enums.DistributorOrderRawStatus.OPEN.name
    else:
        distributor_status = None

    return {
        # Keystone's submit response has no distinct order id of its own -- pdo.
        # distributor_order_number falls back to our own po_number for that reason (see
        # KeystoneOrderAdapter.submit_order). GetOrderHistory's EKKEY# (internal_order_number)
        # is Keystone's real, distributor-native order id, conventionally shown with a "KAO"
        # prefix -- preferred here over that fallback whenever a refresh has populated it.
        "distributor_order_number": "KAO{}".format(internal_order_number) if internal_order_number else None,
        "distributor_status": distributor_status,
        "distributor_invoice_ids": invoice_ids,
        "tracking": tracking,
        "total": total,
        "freight": freight,
        # Keystone's order history carries no discount figure of its own (unlike Turn14's
        # attributes.discount) -- left None rather than guessed.
        "discount": None,
        "subtotal": subtotal,
        "line_items": line_items,
    }


# -- Order tracking (docs/plans/order-tracking.md, BE-7) ------------------------------------------
# GetOrderHistory returns one row per (line, status transition), each with EKDATE/EKTIME (local to Keystone, no zone
# given). One fetch per check yields the lines, boxes, events and invoices below; nothing here calls the API.

_STAGE_RANK = {
    "RCV ORD": 0,
    "ORDER": 1,
    "PICK": 2,
    "PACKAGE": 3,
    "XDOCK": 4,
    "OUT4DLV": 5,
    "INVOICE": 6,
    "DELIVRD": 7,
    "CANCEL": 8,
}
# A line counts as shipped once its latest row is one of these (the order-level status, which is just the latest row of
# any one line, never decides).
_LINE_SHIPPED_STAGES = {"PACKAGE", "XDOCK", "OUT4DLV", "INVOICE", "DELIVRD"}
# EKSVIA 6 = Keystone Truck Run: no carrier tracking number, the distributor's own truck.
_TRUCK_SHIP_VIA = "6"


def _stage(row: typing.Dict[str, str]) -> str:
    return (row.get("EKSTAT") or "").strip().upper()


def _row_sort_key(row: typing.Dict[str, str]) -> typing.Tuple[str, str, int]:
    return (row.get("EKDATE") or "", (row.get("EKTIME") or "").zfill(6), _STAGE_RANK.get(_stage(row), 99))


def _row_time(row: typing.Dict[str, str]) -> typing.Optional[datetime.datetime]:
    """EKDATE + EKTIME as a naive datetime exactly as Keystone reports it (no time zone is known)."""
    text = _decode_order_history_timestamp(row.get("EKDATE"), row.get("EKTIME"))
    if not text:
        return None
    try:
        return datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def _vcpn(row: typing.Dict[str, str]) -> str:
    return "{}{}".format((row.get("EKVEND") or "").strip(), (row.get("EKPART") or "").strip())


def _line_key(row: typing.Dict[str, str]) -> typing.Tuple[str, str]:
    return (_vcpn(row), (row.get("EKSWHS") or "").strip())


def _usable_rows(rows: typing.List[typing.Dict[str, str]]) -> typing.List[typing.Dict[str, str]]:
    return [r for r in rows if r.get("EKORD#") not in _ORDER_HISTORY_ERROR_VALUES]


def _invoices_from_rows(rows: typing.List[typing.Dict[str, str]]) -> typing.List[base.DistributorInvoice]:
    """Invoices synthesized from the rows that carry a real EKINV#. Rows with EKINV# 0 (every stage before billing) are
    not an invoice and never create one. Each line appears once per invoice: the row of its INVOICE stage, or the
    latest row carrying that number (later stages repeat it)."""
    sorted_rows = sorted(rows, key=_row_sort_key)
    boxes_by_line: typing.Dict[typing.Tuple[str, str], typing.List[str]] = {}
    for r in sorted_rows:
        number = (r.get("EKTRCK") or "").strip()
        if number and number not in boxes_by_line.setdefault(_line_key(r), []):
            boxes_by_line[_line_key(r)].append(number)

    by_invoice: typing.Dict[str, typing.List[typing.Dict[str, str]]] = {}
    for r in sorted_rows:
        invoice_number = _none_if_zero((r.get("EKINV#") or "").strip())
        if invoice_number:
            by_invoice.setdefault(invoice_number, []).append(r)

    invoices: typing.List[base.DistributorInvoice] = []
    for invoice_number, inv_rows in by_invoice.items():
        per_line: typing.Dict[typing.Tuple[str, str], typing.Dict[str, str]] = {}
        for r in inv_rows:
            key = _line_key(r)
            if key not in per_line or _stage(per_line[key]) != "INVOICE" or _stage(r) == "INVOICE":
                per_line[key] = r
        chosen = list(per_line.values())
        line_items = [
            base.InvoiceLineItem(
                part_number=_vcpn(r),
                quantity=_parse_int(r.get("EKXQTY")),
                unit_price=_parse_decimal(r.get("EKPRIC")),
                total_price=_parse_decimal(r.get("EKEXTD")),
                warehouse_code=r.get("EKSWHS") or None,
            )
            for r in chosen
        ]
        line_totals = [li.total_price for li in line_items if li.total_price is not None]
        freight_values = [_parse_decimal(r.get("EKFRTD")) for r in chosen]
        boxes = sorted({n for r in chosen for n in boxes_by_line.get(_line_key(r), [])})
        invoice_row = next((r for r in inv_rows if _stage(r) == "INVOICE"), inv_rows[0])
        invoices.append(
            base.DistributorInvoice(
                invoice_number=invoice_number,
                invoice_date=_parse_keystone_date(
                    _decode_order_history_timestamp(invoice_row.get("EKDATE"), invoice_row.get("EKTIME"))
                ),
                distributor_order_number=inv_rows[0].get("EKORD#") or None,
                total_price=(sum(line_totals, decimal.Decimal("0")) if line_totals else None),
                freight=next((f for f in freight_values if f is not None), None),
                tracking=[base.InvoiceTrackingEntry(tracking_number=t) for t in boxes],
                line_items=line_items,
                comments=(
                    "Synthesized from Keystone GetOrderHistory transaction rows, not a "
                    "real invoice document — paid_amount/amount_due aren't available in this feed."
                ),
                raw_response={"rows": inv_rows},
            )
        )
    return invoices


def build_tracked_status(
    order_number: str, rows: typing.List[typing.Dict[str, str]]
) -> typing.Optional[base.DistributorOrderStatus]:
    """One distributor order's status for the order tracking writer, from its GetOrderHistory rows: fulfilment lines
    (the latest row of each line and warehouse decides), boxes (a tracking number, or a distributor truck), events with
    Keystone's local times, and the order-level signals. None when there are no rows."""
    rows = sorted([r for r in rows if r.get("EKORD#") == order_number], key=_row_sort_key)
    if not rows:
        return None

    groups: typing.Dict[typing.Tuple[str, str], typing.List[typing.Dict[str, str]]] = {}
    for r in rows:
        groups.setdefault(_line_key(r), []).append(r)

    lines: typing.List[base.FulfillmentLine] = []
    latest_stage: typing.Dict[typing.Tuple[str, str], str] = {}
    for key, group in groups.items():
        latest = group[-1]
        stage = _stage(latest)
        if stage != "CANCEL" and any(_stage(r) == "DELIVRD" for r in group):
            stage = "DELIVRD"  # delivered stays delivered, even if a later row (e.g. the invoice) follows it
        latest_stage[key] = stage
        quantity = _parse_int(latest.get("EKXQTY"))
        lines.append(
            base.FulfillmentLine(
                part_key=key[0],
                part_number=(latest.get("EKPART") or "").strip() or None,
                quantity=quantity,
                quantity_shipped=quantity if stage in _LINE_SHIPPED_STAGES else 0,
                quantity_cancelled=quantity if stage == "CANCEL" else 0,
                status=stage.lower() or None,
            )
        )

    # Boxes: the tracking number is only on a line's PACKAGE row, so it is carried to the line's later rows.
    box_lines: typing.Dict[str, typing.List[typing.Tuple[typing.Tuple[str, str], typing.List[typing.Dict[str, str]]]]]
    box_lines = {}
    box_truck: typing.Dict[str, bool] = {}
    box_via: typing.Dict[str, typing.Optional[str]] = {}
    for key, group in groups.items():
        shipped_rows = [r for r in group if _stage(r) in _LINE_SHIPPED_STAGES]
        if not shipped_rows:
            continue
        tracking = next(
            ((r.get("EKTRCK") or "").strip() for r in reversed(group) if (r.get("EKTRCK") or "").strip()), ""
        )
        via = next(((r.get("EKSVIA") or "").strip() for r in reversed(group) if (r.get("EKSVIA") or "").strip()), None)
        if tracking:
            box = tracking
        elif via == _TRUCK_SHIP_VIA:
            box = "truck:{}".format(order_number)
        else:
            continue  # shipped by a carrier with no tracking number reported yet: no box to show
        box_lines.setdefault(box, []).append((key, group))
        box_truck[box] = not tracking
        box_via[box] = via

    packages: typing.List[base.PackageInfo] = []
    events: typing.List[base.StatusEvent] = []
    in_transit = False

    def first_time(
        group_rows: typing.Iterable[typing.Dict[str, str]], stage: str
    ) -> typing.Optional[datetime.datetime]:
        times = [_row_time(r) for r in group_rows if _stage(r) == stage]
        times = [t for t in times if t]
        return min(times) if times else None

    for box, members in box_lines.items():
        member_rows = [r for _, group in members for r in group]
        shipped_times = [_row_time(r) for r in member_rows if _stage(r) in _LINE_SHIPPED_STAGES]
        shipped_times = [t for t in shipped_times if t]
        ship_time = (
            first_time(member_rows, "PACKAGE")
            or first_time(member_rows, "XDOCK")
            or first_time(member_rows, "OUT4DLV")
            or (min(shipped_times) if shipped_times else None)
        )
        delivered = all(latest_stage[key] == "DELIVRD" for key, _ in members)
        delivered_times = [_row_time(r) for r in member_rows if _stage(r) == "DELIVRD"]
        delivered_times = [t for t in delivered_times if t]
        delivered_at = max(delivered_times) if (delivered and delivered_times) else None
        in_transit = in_transit or not delivered
        packages.append(
            base.PackageInfo(
                tracking_number=None if box_truck[box] else box,
                carrier_raw=decode_ship_method(box_via[box]),
                ship_date=ship_time.date() if ship_time else None,
                items=[
                    {
                        "part_number": "{}-{}".format(
                            (group[-1].get("EKVEND") or "").strip(), (group[-1].get("EKPART") or "").strip()
                        ),
                        "quantity": _parse_int(group[-1].get("EKXQTY")),
                    }
                    for _, group in members
                ],
                delivered_at=delivered_at,
                delivery_status="delivered" if delivered else "in_transit",
                is_distributor_truck=box_truck[box],
            )
        )
        events.append(
            base.StatusEvent(
                kind=src_enums.OrderEventKind.PACKAGE_SHIPPED,
                occurred_at=ship_time,
                time_basis="local",
                detail="Distributor truck" if box_truck[box] else "Tracking {}".format(box),
                dedup_token=box,
                tracking_number=box,
            )
        )
        for stage, kind, detail in (
            ("XDOCK", src_enums.OrderEventKind.IN_TRANSIT, "Arrived at the cross dock"),
            ("OUT4DLV", src_enums.OrderEventKind.OUT_FOR_DELIVERY, "On a Keystone truck for delivery"),
        ):
            when = first_time(member_rows, stage)
            if when:
                events.append(
                    base.StatusEvent(
                        kind=kind,
                        occurred_at=when,
                        time_basis="local",
                        detail=detail,
                        dedup_token=box,
                        tracking_number=box,
                    )
                )
        if delivered_at:
            events.append(
                base.StatusEvent(
                    kind=src_enums.OrderEventKind.PACKAGE_DELIVERED,
                    occurred_at=delivered_at,
                    time_basis="local",
                    dedup_token=box,
                    tracking_number=box,
                )
            )

    for stage, kind in (
        ("RCV ORD", src_enums.OrderEventKind.ORDERED),
        ("ORDER", src_enums.OrderEventKind.CONFIRMED),
        ("PICK", src_enums.OrderEventKind.PICKED),
    ):
        when = first_time(rows, stage)
        if when:
            events.append(base.StatusEvent(kind=kind, occurred_at=when, time_basis="local", dedup_token=stage))
    for invoice_number in sorted({n for n in (_none_if_zero((r.get("EKINV#") or "").strip()) for r in rows) if n}):
        invoice_rows = [r for r in rows if (r.get("EKINV#") or "").strip() == invoice_number]
        when = first_time(invoice_rows, "INVOICE") or _row_time(invoice_rows[0])
        events.append(
            base.StatusEvent(
                kind=src_enums.OrderEventKind.INVOICED,
                occurred_at=when,
                time_basis="local",
                detail="Invoice {}".format(invoice_number),
                dedup_token=invoice_number,
            )
        )
    for key, group in groups.items():
        when = first_time(group, "CANCEL")
        if when:
            events.append(
                base.StatusEvent(
                    kind=src_enums.OrderEventKind.CANCELLED,
                    occurred_at=when,
                    time_basis="local",
                    detail="Cancelled {}".format(key[0]),
                    dedup_token="{}:{}".format(*key),
                )
            )

    live_stages = [s for s in latest_stage.values() if s != "CANCEL"]
    if not live_stages:
        delivery_status: typing.Optional[str] = "cancelled"
    elif all(s == "DELIVRD" for s in live_stages):
        delivery_status = "delivered"
    elif in_transit:
        delivery_status = "in_transit"
    else:
        delivery_status = None
    order_ship_times = [_row_time(r) for r in rows if _stage(r) in _LINE_SHIPPED_STAGES]
    order_ship_times = [t for t in order_ship_times if t]
    order_placed = first_time(rows, "RCV ORD") or _row_time(rows[0])
    carriers_seen = sorted({decode_ship_method(v) for v in box_via.values() if v})
    return base.DistributorOrderStatus(
        distributor_order_number=order_number,
        status_code=_stage(rows[-1]),
        tracking_numbers=sorted(b for b in box_lines if not box_truck[b]),
        carrier=", ".join(carriers_seen) or None,
        raw_response={"rows": rows},
        ship_date=min(order_ship_times).date() if order_ship_times else None,
        delivery_status=delivery_status,
        lines=lines,
        packages=packages,
        events=events,
        order_date=order_placed.date() if order_placed else None,
        closed=all(s in {"INVOICE", "DELIVRD", "CANCEL"} for s in latest_stage.values()),
    )


class KeystoneOrderAdapter(base.DistributorOrderAdapter):
    provider_kind = src_enums.BrandProviderKind.KEYSTONE.value

    def __init__(
        self,
        company_provider: src_models.CompanyProviders,
        order_account: typing.Optional[src_models.CompanyProviderOrderAccount] = None,
    ) -> None:
        base.DistributorOrderAdapter.__init__(self, company_provider, order_account)
        self._client = KeystoneOrderApiClient(
            credentials=credentials_helper.get_order_credentials(company_provider, order_account)
        )

    # -- Request building -----------------------------------------------------------------

    @staticmethod
    def _validate_vcpn(vcpn: str) -> None:
        if not VCPN_REGEX.match(vcpn or ""):
            raise order_exceptions.OrderValidationError(
                message="Invalid Keystone part number (VCPN): {!r}".format(vcpn)
            )

    def _build_part_numbers_qty(self, line_items: typing.List[base.OrderLineItemRequest]) -> str:
        """K,VCPN,QTY|K,VCPN,QTY — the search-type/part/quantity format GetShippingOptions*
        multi-part methods expect ("K" = VCPN search type, per Keystone's docs)."""
        parts = []
        for li in line_items:
            vcpn = li.provider_part.provider_external_id
            self._validate_vcpn(vcpn)
            parts.append("K,{},{}".format(vcpn, li.quantity))
        return "|".join(parts)

    def _build_part_number_quantity(self, line_items: typing.List[base.OrderLineItemRequest]) -> str:
        """VCPN,QTY|VCPN,QTY — ShipOrderDropShipMultipleParts's format (no search-type prefix;
        this function only accepts VCPNs)."""
        parts = []
        for li in line_items:
            vcpn = li.provider_part.provider_external_id
            self._validate_vcpn(vcpn)
            parts.append("{},{}".format(vcpn, li.quantity))
        return "|".join(parts)

    @staticmethod
    def _split_name(full_name: str) -> typing.Tuple[str, str]:
        parts = (full_name or "").split(None, 1)
        if len(parts) == 2:
            return parts[0], parts[1]
        if len(parts) == 1:
            return "", parts[0]
        return "", ""

    def _build_drop_ship(self, ship_to: base.ShipToAddress) -> typing.Dict[str, str]:
        first_name, last_name = self._split_name(ship_to.name)
        return {
            "first_name": first_name,
            "last_name": last_name,
            "company": ship_to.attention or "",
            "address1": ship_to.address1,
            "address2": ship_to.address2 or "",
            "city": ship_to.city,
            "state": (ship_to.state or "").upper(),
            "postal_code": ship_to.postal_code,
            "phone": ship_to.phone or "",
            "country": (ship_to.country or "US").upper(),
            "email": ship_to.email or "",
        }

    def _handle_error(self, e: Exception, request_payload: typing.Optional[typing.Dict] = None) -> None:
        code = getattr(e, "code", None)
        raise order_exceptions.OrderValidationError(
            message=str(e), code=str(code) if code else None, request_payload=request_payload
        )

    def _get_prices(self, vcpns: typing.List[str]) -> typing.Dict[str, decimal.Decimal]:
        """
        {vcpn: CustomerPrice} via CheckPriceBulk, so quoted line items carry Keystone's own
        up-to-date price rather than only our (potentially stale) catalog-sync price — same
        role Turn14's inline quote pricing already plays for that adapter.

        Cached per (company_provider, vcpn) for _PRICE_CACHE_TTL_SECONDS (1 hour) — required,
        not just an optimization: CheckPriceBulk is the one Keystone method whose docs warn of
        account suspension for calling it more than once an hour. A quote is commonly re-run
        many times in that window (cart edits, review, requote), so only VCPNs actually missing
        from cache ever trigger a real call. Best-effort throughout: any failure here (cache or
        the call itself) degrades to no pricing for the affected VCPN(s) rather than failing the
        shipping quote — pricing is an enrichment, availability/shipping is the core result.
        """
        prices: typing.Dict[str, decimal.Decimal] = {}
        missing: typing.List[str] = []
        for vcpn in vcpns:
            cache_key = _PRICE_CACHE_KEY.format(self.company_provider.id, vcpn)
            try:
                cached = cache.get(cache_key)
            except Exception:
                logger.warning(
                    "{} Cache unavailable reading price for vcpn={}; will re-fetch live.".format(_LOG_PREFIX, vcpn)
                )
                cached = None
            if cached is not None:
                prices[vcpn] = cached
            else:
                missing.append(vcpn)

        for i in range(0, len(missing), _PRICE_BULK_CHUNK_SIZE):
            chunk = missing[i : i + _PRICE_BULK_CHUNK_SIZE]
            try:
                tables = self._client.check_price_bulk(",".join(chunk))
            except keystone_client_exceptions.KeystoneException:
                logger.exception(
                    "{} CheckPriceBulk failed for vcpns={}; those line(s) will have no "
                    "distributor-quoted price this round.".format(_LOG_PREFIX, chunk)
                )
                continue

            rows = next(iter(tables.values()), []) if tables else []
            for row in rows:
                vendor = (row.get("Vendor") or "").strip()
                part_number = (row.get("PartNumber") or "").strip()
                vcpn = "{}{}".format(vendor, part_number)
                price = _parse_decimal(row.get("CustomerPrice"))
                if not vcpn or price is None:
                    continue
                prices[vcpn] = price
                try:
                    cache.set(_PRICE_CACHE_KEY.format(self.company_provider.id, vcpn), price, _PRICE_CACHE_TTL_SECONDS)
                except Exception:
                    logger.warning(
                        "{} Cache unavailable writing price for vcpn={}; will re-fetch live "
                        "next time instead of using the cache.".format(_LOG_PREFIX, vcpn)
                    )

        return prices

    # -- DistributorOrderAdapter ------------------------------------------------------------

    def get_shipping_quote(
        self,
        line_items: typing.List[base.OrderLineItemRequest],
        ship_to: base.ShipToAddress,
        ship_method: typing.Optional[str] = None,
    ) -> base.ShippingQuoteResult:
        part_numbers_qty = self._build_part_numbers_qty(line_items)
        data = {"part_numbers_qty": part_numbers_qty, "to_zip": ship_to.postal_code}
        try:
            tables = self._client.get_shipping_options_multiple_parts_per_warehouse(
                part_numbers_qty, to_zip=ship_to.postal_code
            )
        except keystone_client_exceptions.KeystoneException as e:
            self._handle_error(e, request_payload=data)

        logger.info("{} Quote tables: {}".format(_LOG_PREFIX, repr(list(tables.keys()))[:2000]))

        prices = self._get_prices([li.provider_part.provider_external_id for li in line_items])

        try:
            by_vcpn = {li.provider_part.provider_external_id: li for li in line_items}

            # Warehouse rate tables are dynamically named (e.g. "Warehouse_Texas_50") — group by
            # the trailing warehouse-number suffix so they can be matched back to
            # PartsQuantityPerWarehouse rows' plain "Warehouse" column.
            warehouse_options: typing.Dict[str, typing.List[base.ShipOption]] = {}
            for table_name, rows in tables.items():
                if not table_name.startswith("Warehouse_"):
                    continue
                wh_number = table_name.rsplit("_", 1)[-1]
                options = [
                    base.ShipOption(
                        service_level_code=row.get("ServiceLevel", ""),
                        service_level_name=row.get("Description", ""),
                        # ThruDelivery, not ToDelivery — that's the actual field name in
                        # Keystone's response (confirmed against a live quote).
                        estimated_delivery_date=_parse_keystone_delivery_date(row.get("ThruDelivery")),
                        days_in_transit=_days_in_transit(row.get("OrderDate"), row.get("ThruDelivery")),
                        cost=_parse_decimal(row.get("TotalFreightCharge")),
                        # No separate quote-scoped id for Keystone — ShipOrderDropShipMultipleParts
                        # takes the same ServiceLevel code shown here directly.
                        quote_option_id=row.get("ServiceLevel", ""),
                    )
                    for row in rows
                    if _is_real_ship_option(row)
                ]
                warehouse_options[wh_number] = _filter_options(options, ship_method)

            lines: typing.List[base.ShippingQuoteLine] = []
            for row in tables.get("PartsQuantityPerWarehouse", []):
                vcpn = row.get("PartID", "")
                li = by_vcpn.get(vcpn)
                ship_flag = row.get("ShipFlag", "")
                warehouse_number = row.get("Warehouse", "")
                flags = {"B": ["backorder"], "X": ["not_orderable"], "T": ["transfer"]}.get(ship_flag, [])
                quantity_available = _parse_int(row.get("QTO")) if ship_flag in ("O", "T") else 0
                # "Not orderable" rows carry their unavailable quantity in "Cancelled", not
                # "Backordered" (confirmed against a live quote: an X row has no "Backordered"
                # key at all) — read the right field per ShipFlag so the FE's "N backordered"
                # badge (driven by quantity_backordered, same as Turn14's out-of-stock shipments)
                # shows the real quantity instead of a silent 0 that looks like nothing happened.
                quantity_backordered = _parse_int(row.get("Cancelled" if ship_flag == "X" else "Backordered"))
                unit_price = prices.get(vcpn)
                lines.append(
                    base.ShippingQuoteLine(
                        line_item_id=li.line_item_id if li else 0,
                        provider_external_id=vcpn,
                        quantity_available=quantity_available,
                        quantity_backordered=quantity_backordered,
                        warehouse_code=warehouse_number,
                        warehouse_name=_WAREHOUSE_NAMES.get(warehouse_number),
                        ship_options=warehouse_options.get(warehouse_number, []),
                        flags=flags,
                        # From CheckPriceBulk (see _get_prices) — Keystone's shipping-quote
                        # endpoint itself never returns pricing, unlike Turn14's.
                        distributor_unit_price=unit_price,
                        distributor_line_total=(
                            unit_price * _billable_quantity(ship_flag, quantity_available, quantity_backordered)
                            if unit_price is not None
                            else None
                        ),
                    )
                )

            # PartsData carries per-part errors (blocked / insufficient qty / case-qty multiple /
            # not found / kit -- see module docstring's kit-handling note for that last one,
            # confirmed live) — attach as a flag on any matching line(s), or synthesize a
            # zero-availability line so the error isn't silently dropped if no warehouse rows
            # exist for that part at all.
            for row in tables.get("PartsData", []):
                message = row.get("PartMessage", "")
                if not message or message == "OK":
                    continue
                vcpn = row.get("SearchItem", "")
                li = by_vcpn.get(vcpn)
                matched = [line for line in lines if line.provider_external_id == vcpn]
                if matched:
                    for line in matched:
                        line.flags.append(message)
                else:
                    lines.append(
                        base.ShippingQuoteLine(
                            line_item_id=li.line_item_id if li else 0,
                            provider_external_id=vcpn,
                            quantity_available=0,
                            flags=[message],
                        )
                    )

            if not lines:
                raise order_exceptions.OrderValidationError(
                    "Unexpected/empty quote response shape from Keystone. Raw tables: {}".format(repr(tables)[:2000]),
                    request_payload=data,
                )
        except (AttributeError, TypeError, KeyError, IndexError) as e:
            raise order_exceptions.OrderValidationError(
                "Unexpected quote response shape from Keystone ({}: {}). Raw tables: {}".format(
                    type(e).__name__, e, repr(tables)[:2000]
                ),
                request_payload=data,
            )

        return base.ShippingQuoteResult(lines=lines, raw_response=tables, request_payload=data)

    def submit_order(
        self,
        purchase_order: src_models.PurchaseOrder,
        line_items: typing.List[base.OrderLineItemRequest],
        ship_to: base.ShipToAddress,
    ) -> base.DistributorOrderResult:
        part_number_quantity = self._build_part_number_quantity(line_items)
        drop_ship = self._build_drop_ship(ship_to)
        service_level = purchase_order.ship_method or ""
        po_number = base.resolve_po_number(purchase_order)
        data = {
            "order_process_method": 1,
            "part_number_quantity": part_number_quantity,
            "drop_ship": drop_ship,
            "po_number": po_number,
            "service_level": service_level,
        }

        try:
            tables = self._client.ship_order_dropship_multiple_parts(
                order_process_method=1,
                part_number_quantity=part_number_quantity,
                drop_ship=drop_ship,
                po_number=po_number,
                service_level=service_level,
            )
        except keystone_client_exceptions.KeystoneException as e:
            self._handle_error(e, request_payload=data)

        return self._parse_submit_response(tables, purchase_order, line_items, request_payload=data)

    @staticmethod
    def _parse_submit_response(
        tables: typing.Dict[str, typing.List[typing.Dict[str, str]]],
        purchase_order: src_models.PurchaseOrder,
        line_items: typing.List[base.OrderLineItemRequest],
        request_payload: typing.Optional[typing.Dict] = None,
    ) -> base.DistributorOrderResult:
        try:
            status_rows = tables.get("Status", [])
            status_row = status_rows[0] if status_rows else {}
            overall_status = status_row.get("Status", "")
            overall_message = status_row.get("StatusMessage", "")

            if overall_message != "OK":
                raise order_exceptions.OrderValidationError(
                    message=overall_status or overall_message or "Order rejected by Keystone.",
                    request_payload=request_payload,
                )

            po_number = base.resolve_po_number(purchase_order)
            by_vcpn = {li.provider_part.provider_external_id: li for li in line_items}
            placements: typing.List[base.LineItemPlacement] = []
            for row in tables.get("PartResults", []):
                vcpn = row.get("VCPN", "")
                li = by_vcpn.get(vcpn)
                line_status = row.get("Status", "")
                line_message = row.get("StatusMessage", "")
                qty = _parse_int(row.get("Quantity"))
                placements.append(
                    base.LineItemPlacement(
                        line_item_id=li.line_item_id if li else 0,
                        distributor_order_number=po_number,
                        # A non-empty per-line Status means that line was rejected/removed —
                        # see the "New" errata rows in Keystone's docs (overall order can be OK
                        # while individual lines were dropped for stock/shipping reasons).
                        quantity_confirmed=0 if line_status else qty,
                        status_code=line_status or None,
                        status_message=line_message or None,
                    )
                )
        except order_exceptions.OrderValidationError:
            raise
        except (AttributeError, TypeError, KeyError, IndexError) as e:
            raise order_exceptions.OrderValidationError(
                "Unexpected order response shape from Keystone ({}: {}). Raw tables: {}".format(
                    type(e).__name__, e, repr(tables)[:2000]
                ),
                request_payload=request_payload,
            )

        # Keystone doesn't hand back a distinct distributor order number at submit time — order
        # lookups (GetOrderHistory) are keyed off the same po_number we submitted.
        return base.DistributorOrderResult(
            distributor_order_numbers=[po_number],
            line_item_placements=placements,
            raw_response=tables,
            request_payload=request_payload,
        )

    def get_order_snapshot(
        self, po_number: str, before_call: typing.Optional[typing.Callable[[], None]] = None
    ) -> typing.Tuple[typing.Optional[base.DistributorOrderStatus], typing.List[base.DistributorInvoice]]:
        """Order tracking: ONE GetOrderHistory call for the PONumber actually submitted (not re-derived from the PO's
        current name, see get_order_status_by_reference) -> that order's tracked status and its invoices, both built
        from the same rows. (None, []) when Keystone has no such order."""
        if before_call is not None:
            before_call()
        try:
            tables = self._client.get_order_history(po_number=po_number)
        except keystone_client_exceptions.KeystoneException as e:
            self._handle_error(e)
        try:
            rows = [r for r in _usable_rows(self._find_order_history_rows(tables)) if r.get("EKORD#") == po_number]
            return build_tracked_status(po_number, rows), _invoices_from_rows(rows)
        except (AttributeError, TypeError, KeyError, IndexError) as e:
            raise order_exceptions.OrderValidationError(
                "Unexpected order-history response shape from Keystone ({}: {}). Raw tables: {}".format(
                    type(e).__name__, e, repr(tables)[:2000]
                )
            )

    def get_order_status(self, purchase_order: src_models.PurchaseOrder) -> base.OrderStatusResult:
        return self.get_order_status_by_reference(base.resolve_po_number(purchase_order))

    def get_order_status_by_reference(self, po_number: str) -> base.OrderStatusResult:
        """
        Same as get_order_status, but takes the PONumber to query directly instead of
        re-deriving it from a PurchaseOrder's current po_name/po_number. Needed because Keystone
        has no separate order id -- distributor_order_number IS whatever PONumber was actually
        submitted (see submit_order) -- and that can drift from base.resolve_po_number(po) later
        if po_name is set/changed after submission (confirmed live: a PO submitted under
        PONumber "AMS-000036" whose po_name was later set to "30747" made resolve_po_number
        return "30747", silently querying the wrong PO and finding no match). Callers refreshing
        an already-submitted PurchaseOrderDistributorOrder should always pass its own
        distributor_order_number here, not go through get_order_status(purchase_order).
        """
        try:
            tables = self._client.get_order_history(po_number=po_number)
        except keystone_client_exceptions.KeystoneException as e:
            self._handle_error(e)

        try:
            rows = self._find_order_history_rows(tables)
            usable_rows = [r for r in rows if r.get("EKORD#") not in _ORDER_HISTORY_ERROR_VALUES]

            by_po: typing.Dict[str, typing.List[typing.Dict[str, str]]] = {}
            for row in usable_rows:
                po = row.get("EKORD#", "")
                if po:
                    by_po.setdefault(po, []).append(row)

            orders: typing.List[base.DistributorOrderStatus] = []
            for po, po_rows in by_po.items():
                # A single PONumber lookup is sorted by PONumber, not chronologically — sort by
                # date/time ourselves to find the most recent transaction (RCV ORD -> ... -> INVOICE).
                po_rows.sort(key=lambda r: (r.get("EKDATE", ""), r.get("EKTIME", "")))
                latest = po_rows[-1]
                tracking_numbers = sorted({r.get("EKTRCK", "") for r in po_rows if r.get("EKTRCK")})
                latest_stat = latest.get("EKSTAT", "")
                orders.append(
                    base.DistributorOrderStatus(
                        distributor_order_number=po,
                        status_code=latest_stat,
                        tracking_numbers=tracking_numbers,
                        delivery_status=_EKSTAT_DELIVERY_STATUS.get(latest_stat),
                        # EKDATE on the latest transaction row as a ship_date proxy — Keystone
                        # gives no dedicated ship-date field (see _EKSTAT_SHIPPED_STAGES).
                        ship_date=(
                            _parse_keystone_date(latest.get("EKDATE"))
                            if latest_stat in _EKSTAT_SHIPPED_STAGES
                            else None
                        ),
                        raw_response={"rows": po_rows},
                    )
                )
        except (AttributeError, TypeError, KeyError, IndexError) as e:
            raise order_exceptions.OrderValidationError(
                "Unexpected order-status response shape from Keystone ({}: {}). Raw tables: {}".format(
                    type(e).__name__, e, repr(tables)[:2000]
                )
            )
        return base.OrderStatusResult(orders=orders)

    @staticmethod
    def _find_order_history_rows(
        tables: typing.Dict[str, typing.List[typing.Dict[str, str]]]
    ) -> typing.List[typing.Dict[str, str]]:
        """GetOrderHistory's DataSet table name isn't documented explicitly — match structurally
        (a row carrying "EKORD#") instead of by name."""
        for rows in tables.values():
            if rows and "EKORD#" in rows[0]:
                return rows
        if len(tables) == 1:
            return next(iter(tables.values()))
        return []

    def supports_invoices(self) -> bool:
        return True

    def get_invoices(self, purchase_order: src_models.PurchaseOrder) -> typing.List[base.DistributorInvoice]:
        """
        Keystone has no dedicated invoice endpoint — GetOrderHistory's own transaction rows
        carry an EKINV# once a line has actually invoiced, so an invoice here is synthesized by
        grouping rows by that field, not fetched as a real invoice document. This means
        paid_amount/amount_due (things GetOrderHistory doesn't report at all) stay None — see the
        comments field on the returned DistributorInvoice for that caveat. Rows with EKINV# "0"
        (every stage before billing) never create an invoice (see _invoices_from_rows).
        """
        try:
            tables = self._client.get_order_history(po_number=base.resolve_po_number(purchase_order))
        except keystone_client_exceptions.KeystoneException as e:
            self._handle_error(e)

        try:
            rows = self._find_order_history_rows(tables)
            invoices = _invoices_from_rows(_usable_rows(rows))
        except (AttributeError, TypeError, KeyError, IndexError) as e:
            raise order_exceptions.OrderValidationError(
                "Unexpected order-history response shape from Keystone ({}: {}). Raw tables: {}".format(
                    type(e).__name__, e, repr(tables)[:2000]
                )
            )
        return invoices

    def cancel_order(self, purchase_order: src_models.PurchaseOrder) -> bool:
        raise order_exceptions.OrderNotSupportedError(
            "Keystone's Electronic Order API does not expose a cancel-order endpoint."
        )

    def supports_cancel(self) -> bool:
        return False

    def supports_shipping_method_selection(self) -> bool:
        return True

    def list_shipping_methods(self) -> typing.List[base.ShippingMethod]:
        return list(_COMMON_SHIPPING_METHODS)
