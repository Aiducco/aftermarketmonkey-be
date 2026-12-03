"""
refresh_confirmed_purchase_orders — a distinct, lighter-weight distributor-order refresh for
CONFIRMED purchase orders, separate from the general STATUS_CHECK job (see
sync_purchase_order_statuses / purchase_order_jobs._run_status_check, currently paused).

Policy: a fresh order needs checking often at first, then less often --
  - Within the first hour after submission: check every time this command runs, so a new PO
    gets checked as often as cron invokes this command (e.g. every 5-10 minutes).
  - After that: check at most once every _STALE_CHECK_INTERVAL, tracked via
    PurchaseOrder.distributor_status_checked_at. A rolling interval rather than "once per
    calendar day" -- the latter had up to ~24h of visible staleness for an order that finishes
    processing on the distributor's side shortly after the calendar day's one check already ran
    (confirmed live: a Turn14 order that closed a few hours after its fresh window ended sat as
    "still open" here until the next day's check, even though a manual refresh at any point in
    between showed the true CLOSED status immediately -- same underlying refresh logic either
    way, just gated by how long since the calendar day flipped instead of how long since the
    last real check).

Turn14, Keystone, Meyer, Premier, and Wheel Pros are implemented so far (per-provider dispatch
in _refresh_purchase_order, via _REFRESH_HANDLERS) -- any other provider kind is logged and
skipped, not crashed on, so this command is safe to run against a mixed-distributor CONFIRMED
queue today and grows adapter-by-adapter later.

For Turn14 specifically: _refresh_turn14_orders_for_company replaces one GET /v1/orders/po/{ref}
call per PO with a handful of bulk, paginated GET /v1/orders and GET /v1/invoices calls per
company. Confirmed live that these two aren't redundant: GET /v1/orders?start_date&end_date
never returns a closed order at all (a real, verified-Closed order sat completely absent from
it for a date range that fully contained it), while every one of a live 20-PO test batch's
already-closed orders showed up in GET /v1/invoices for the same window. So orders is read as
"currently open" and invoices is read as "closed" (an order with at least one invoice is done --
the same "invoiced == closed" rule Premier's own per-PO invoice check already applies) -- an
invoice match takes priority over an order match when a reference appears in both.

The reference each PurchaseOrderDistributorOrder is matched against is read from
PurchaseOrderDistributorOrder.raw_response -- either the original submit response's
attributes.po_number, or (once this command has already run once) a previous run's stored
attributes.purchase_order_number, since Turn14's orders/po/{ref} lookup response uses a
different attribute name for the same value than the order-creation response does (confirmed
directly from live examples of each). Both bulk endpoints return every order/invoice ever
placed under that PO reference (there can be several over time, and Turn14 can split one
reference into several distributor orders and even several invoices per distributor order --
confirmed live), so the specific entry this row's distributor_order_number was assigned to is
found by matching each candidate entry's attributes.website_order_number (confirmed live: a
submit response's data.id, e.g. "20927114", equals website_order_number in both the orders and
invoices lookups, NOT either lookup's own outer "id" field, which is a different, unrelated
numbering the general status-check path incorrectly compares against instead).

An order match's matched entry's raw JSON entirely replaces this row's raw_response;
attributes.order_number (Turn14's own internal order id) is saved to
distributor_internal_order_number, and attributes.status is translated via
turn_14.translate_order_status into distributor_order_status/distributor_order_status_name
(src.enums.DistributorOrderRawStatus) -- always "Open" in practice, since GET /v1/orders never
returns anything else. An invoice match instead sets distributor_order_status/_name directly to
CLOSED (Turn14's invoice payload has no status field of its own to translate), stores the
invoice entry as raw_response, and additionally persists the invoice into PurchaseOrderInvoice
(_persist_turn14_invoice) -- something the old per-PO Turn14 path never did at all.

For Keystone: distributor_order_number IS the po_number we submitted (Keystone hands back no
separate order id at submit time -- see KeystoneOrderAdapter.submit_order). This calls
get_order_status_by_reference(pdo.distributor_order_number) -- NOT the adapter's own
get_order_status(purchase_order) -- because that re-derives the query PONumber from the
PurchaseOrder's *current* po_name/po_number (base.resolve_po_number), which can drift from what
was actually submitted if po_name is set/changed afterward (confirmed live: a PO submitted under
PONumber "AMS-000036" whose po_name was later set to "30747" made get_order_status silently
query the wrong PO and find nothing -- the same "don't re-derive the reference from mutable
PurchaseOrder state" lesson as Turn14's extraction above, just triggered a different way).
Pulls the matching entry's EKKEY# (Keystone's own internal order number) into
distributor_internal_order_number, translating its EKSTAT via keystone.translate_order_status
into distributor_order_status/distributor_order_status_name. Also runs the PO's full raw row
set (every line item x every status transition) through keystone.decode_and_merge_order_history
into PurchaseOrderDistributorOrder.processed_order -- one human-readable, merged entry per line
item (by VCPN) instead of GetOrderHistory's one-row-per-status-transition shape.

For Meyer: distributor_order_number IS Meyer's own real OrderNumber, assigned at submit time
(see MeyerOrderAdapter.submit_order) -- querying SalesOrderDetail by that exact value always
returns exactly one order (its single-object response mode), so there's no searching/matching
among several entries like Turn14/Keystone need. Calls
get_order_status_by_reference(pdo.distributor_order_number) for the same reference-drift reason
as Keystone's own fix. The response's CustomerPO field (what we actually submitted) is saved to
po_number if not already set, and its "Invoiced" Yes/No (already normalized by
get_order_status_by_reference into status_code "INVOICED"/"OPEN") is translated via
meyer.translate_order_status into distributor_order_status/distributor_order_status_name.

For Premier: distributor_order_number IS Premier's real salesOrderNumber, confirmed live to
actually be present in a POST /sales-orders/ response despite the adapter's own module
docstring previously believing it never was (see PremierOrderAdapter.submit_order/
_parse_submit_response). Order status/tracking still has to go through
adapter.get_order_status(purchase_order) using base.resolve_po_number, since Premier's
/tracking endpoint has no salesOrderNumber filter at all (confirmed against
developer.premierwd.com) -- unlike Turn14/Keystone/Meyer, there's no drift-safe alternative
reference available for that specific lookup, and Premier never fans one PO out into multiple
distributor orders, so there's no searching/matching several entries by number either; every
tracking entry returned belongs to this PO's single PurchaseOrderDistributorOrder row -- but
GET /tracking only ever carries shipping-specific fields (trackingNumber/carrier/isDropShip/
packageItems, confirmed against developer.premierwd.com/#tracking), never full order details,
so GET /sales-orders/{salesOrderNumber} (get_full_order(pdo.distributor_order_number), usable
now that the real number is captured) is also fetched and merged into raw_response alongside
tracking, instead of raw_response ending up with only the narrow tracking shape. That full
order's customerPurchaseOrderNumber backfills po_number too, same as Keystone/Meyer's own
backfill-on-refresh. Invoices, however, ARE filterable by salesOrderNumber (confirmed against
developer.premierwd.com/#invoice), so those are fetched directly via
get_invoices_by_sales_order_number(pdo.distributor_order_number) -- no discovery step needed,
unlike get_invoices(purchase_order)'s tracking-then-invoice-number two-step lookup for the older
general status-check path. Fetched invoices are persisted the same way _sync_invoices does (see
purchase_order_jobs.py) via _persist_invoices, and their presence is used to derive
distributor_order_status/distributor_order_status_name (src.enums.DistributorOrderRawStatus) --
Premier gives no OPEN/CLOSED field of its own, so an order with at least one invoice is
considered CLOSED, matching the same "invoiced == closed" rule Keystone/Meyer/Turn14 apply to
their own literal status fields.

For Wheel Pros: distributor_order_number IS the real supplierOrderNumber from the create
response (see WheelProsOrderAdapter.submit_order/_parse_submit_response) -- like Premier/
Keystone, Wheel Pros never fans one submission out into several distributor orders (no per-line
confirmation detail at all, per that adapter's own module docstring), so there's no
searching/matching among several entries sharing one PO reference either. adapter.
get_order_status(purchase_order) already resolves the query by pdo.distributor_order_number
whenever at least one PurchaseOrderDistributorOrder exists for this PO (see
WheelProsOrderAdapter.get_order_status), the same drift-safe pattern Keystone/Meyer's own
get_order_status_by_reference enforces, so no separate by-reference call is needed here. Wheel
Pros has no invoice API at all (supports_invoices() stays False) and no order-level status field
of its own either (confirmed against its live OrderTrackingResponseSchema) -- delivery_status
(already normalized from trackingInfo[].statusCode by get_order_status) is the only completion
signal available, so distributor_order_status is derived from that instead: CLOSED once every
order's delivery_status is a terminal one ("delivered" or "cancelled"), OPEN while any is still
missing/"in_transit".
"""
import dataclasses
import datetime
import logging
import time
import typing

from django.db.models import Q
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.integrations import rate_limit
from src.integrations.clients.turn_14 import rate_limit as turn14_rate_limit
from src.integrations.orders import allpro as allpro_adapter
from src.integrations.orders import atd as atd_adapter
from src.integrations.orders import base as order_base
from src.integrations.orders import exceptions as order_exceptions
from src.integrations.orders import keystone as keystone_adapter
from src.integrations.orders import meyer as meyer_adapter
from src.integrations.orders import motorstate as motorstate_adapter
from src.integrations.orders import ntw as ntw_adapter
from src.integrations.orders import premier as premier_adapter
from src.integrations.orders import registry as order_registry
from src.integrations.orders import turn_14 as turn_14_adapter
from src.integrations.orders import wheelpros as wheelpros_adapter
from src.integrations.services import order_tracking

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[CONFIRMED-PO-SYNC]"

# How long after submission a PO counts as "fresh" and gets checked on every run.
_FREQUENT_CHECK_WINDOW = datetime.timedelta(hours=1)

# How long a PO can go between checks once it's past the fresh window. A rolling interval
# (see the module docstring) rather than "once per calendar day" -- was hours=24 (as
# once-per-calendar-day), narrowed after confirming live that a PO whose distributor-side
# status changed shortly after the calendar day's single check already ran could sit visibly
# stale here for up to ~24h despite being genuinely done, until either the next day's check or
# a manual refresh (refresh_purchase_order_now) caught up.
_STALE_CHECK_INTERVAL = datetime.timedelta(hours=4)

# Turn14-specific: a tighter rolling interval than every other provider's _STALE_CHECK_INTERVAL,
# affordable only because the bulk GET /v1/orders refresh (_refresh_turn14_orders_for_company)
# replaced one GET /v1/orders/po/{ref} call per PO with one/a few paginated calls per company --
# checking more often no longer means more requests per PO checked.
_TURN14_STALE_CHECK_INTERVAL = datetime.timedelta(hours=1)


def _should_check(po: src_models.PurchaseOrder, now: datetime.datetime) -> bool:
    """True if this PO is due for a distributor refresh right now, per the module's
    frequent-then-rolling-interval policy."""
    if po.submitted_at and (now - po.submitted_at) <= _FREQUENT_CHECK_WINDOW:
        return True
    if po.distributor_status_checked_at is None:
        return True
    return (now - po.distributor_status_checked_at) >= _STALE_CHECK_INTERVAL


def _should_check_turn14(po: src_models.PurchaseOrder, now: datetime.datetime) -> bool:
    """Same frequent-window rule as _should_check, but _TURN14_STALE_CHECK_INTERVAL (1h) instead
    of _STALE_CHECK_INTERVAL (4h) once past it."""
    if po.submitted_at and (now - po.submitted_at) <= _FREQUENT_CHECK_WINDOW:
        return True
    if po.distributor_status_checked_at is None:
        return True
    return (now - po.distributor_status_checked_at) >= _TURN14_STALE_CHECK_INTERVAL


def _refresh_turn14_distributor_order(
    adapter: turn_14_adapter.Turn14OrderAdapter,
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
) -> None:
    # po is unused here (Turn14's reference comes from pdo.raw_response, not the PurchaseOrder
    # itself) -- accepted anyway so every _REFRESH_HANDLERS entry shares one call signature.
    # pdo.po_number is captured up front at submit time (see purchase_order_jobs._run_submit)
    # so this normally doesn't need to touch raw_response at all; the extraction fallback only
    # matters for rows created before that field existed.
    reference = pdo.po_number or turn_14_adapter.extract_po_reference(pdo.raw_response)
    if not reference:
        logger.warning(
            "{} No po_number/purchase_order_number found for PurchaseOrderDistributorOrder "
            "id={}; skipping.".format(_LOG_PREFIX, pdo.id)
        )
        return

    response = adapter.get_orders_by_reference(reference)
    entries = response.get("data", [])
    if isinstance(entries, dict):
        entries = [entries]

    matched = None
    for entry in entries:
        attrs = entry.get("attributes") or {}
        website_order_number = attrs.get("website_order_number")
        if website_order_number is not None and str(website_order_number) == str(pdo.distributor_order_number):
            matched = entry
            break

    if matched is None:
        logger.info(
            "{} No entry in orders/po/{} matched distributor_order_number={} for "
            "PurchaseOrderDistributorOrder id={}.".format(
                _LOG_PREFIX, reference, pdo.distributor_order_number, pdo.id
            )
        )
        return

    update_fields = ["raw_response", "updated_at"]
    pdo.raw_response = matched
    if not pdo.po_number:
        # Backfills rows created before po_number was captured at submit time.
        pdo.po_number = reference
        update_fields.append("po_number")

    # attrs here is still the matched entry's attributes (loop breaks right after assigning
    # `matched`) -- order_number is Turn14's own internal order id, distinct from both
    # distributor_order_number (website_order_number) and po_number.
    pdo.distributor_internal_order_number = attrs.get("order_number")
    update_fields.append("distributor_internal_order_number")

    raw_status = turn_14_adapter.translate_order_status(attrs.get("status"))
    if raw_status is not None:
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]
    else:
        logger.warning(
            "{} Unrecognized Turn14 order status {!r} for PurchaseOrderDistributorOrder "
            "id={}; leaving distributor_order_status unset.".format(
                _LOG_PREFIX, attrs.get("status"), pdo.id
            )
        )

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} Updated raw_response for PurchaseOrderDistributorOrder id={} (distributor_order_number={}).".format(
            _LOG_PREFIX, pdo.id, pdo.distributor_order_number
        )
    )


def _index_by_po_reference(data: typing.Dict, index: typing.Dict[str, typing.List[typing.Dict]]) -> None:
    """Add one GET /v1/orders or GET /v1/invoices page's rows to ``index``, keyed by
    attributes.purchase_order_number -- the same field name and the same reference
    _refresh_turn14_distributor_order queries orders/po/{ref} with, on both endpoints
    (confirmed live)."""
    for entry in data.get("data", []):
        attrs = entry.get("attributes") or {}
        ref = attrs.get("purchase_order_number")
        if ref:
            index.setdefault(str(ref), []).append(entry)


def _find_by_website_order_number(
    entries: typing.List[typing.Dict], distributor_order_number: typing.Optional[str]
) -> typing.Optional[typing.Dict]:
    for entry in entries:
        attrs = entry.get("attributes") or {}
        website_order_number = attrs.get("website_order_number")
        if website_order_number is not None and str(website_order_number) == str(distributor_order_number):
            return entry
    return None


def _persist_turn14_invoice(po: src_models.PurchaseOrder, attrs: typing.Dict) -> None:
    """Writes one bulk GET /v1/invoices entry into PurchaseOrderInvoice -- the old per-PO Turn14
    refresh never persisted invoices at all (unlike Premier/Meyer/Keystone's own paths), it only
    used invoice presence as a status signal. Reads the raw attrs dict directly rather than going
    through base.DistributorInvoice/_persist_invoices, since the bulk path has no adapter-level
    parsing step for invoices the way the old per-PO get_invoices() does."""
    invoice_number = str(attrs.get("invoice_number") or "")
    if not invoice_number:
        return

    order_id = None
    for rel in attrs.get("relationships", []) or []:
        order_rel = rel.get("order") if isinstance(rel, dict) else None
        if order_rel and order_rel.get("order_id") is not None:
            order_id = str(order_rel["order_id"])
            break

    invoice_date = attrs.get("date")
    src_models.PurchaseOrderInvoice.objects.update_or_create(
        purchase_order=po,
        invoice_number=invoice_number,
        defaults={
            "invoice_date": datetime.date.fromisoformat(invoice_date) if invoice_date else None,
            "distributor_order_number": order_id,
            "website_order_number": attrs.get("website_order_number"),
            "total_price": attrs.get("total_price"),
            "freight": attrs.get("freight"),
            "discount_amount": attrs.get("discount_amount"),
            "paid_amount": attrs.get("paid_amount"),
            "amount_due": attrs.get("amount_due"),
            "tracking": attrs.get("tracking") or [],
            "line_items": attrs.get("lines") or [],
            "comments": attrs.get("comments"),
            "raw_response": {"type": "Invoice", "attributes": attrs},
        },
    )


def _apply_turn14_order_match(
    pdo: src_models.PurchaseOrderDistributorOrder, matched: typing.Dict, reference: str
) -> None:
    attrs = matched.get("attributes") or {}
    update_fields = ["raw_response", "updated_at"]
    pdo.raw_response = matched
    if not pdo.po_number:
        pdo.po_number = reference
        update_fields.append("po_number")

    pdo.distributor_internal_order_number = attrs.get("order_number")
    update_fields.append("distributor_internal_order_number")

    raw_status = turn_14_adapter.translate_order_status(attrs.get("status"))
    if raw_status is not None:
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]
    else:
        logger.warning(
            "{} Unrecognized Turn14 order status {!r} for PurchaseOrderDistributorOrder "
            "id={}; leaving distributor_order_status unset.".format(
                _LOG_PREFIX, attrs.get("status"), pdo.id
            )
        )

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} (bulk orders) Updated raw_response for PurchaseOrderDistributorOrder id={} "
        "(distributor_order_number={}).".format(_LOG_PREFIX, pdo.id, pdo.distributor_order_number)
    )


def _apply_turn14_invoice_match(
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
    matched: typing.Dict,
    reference: str,
) -> None:
    """An invoice match means this distributor order shipped -- GET /v1/orders never surfaces a
    closed order at all (confirmed live), so this is the only bulk signal available for that
    transition. Same "invoiced == closed" rule _refresh_premier_distributor_order already
    applies to its own per-PO invoice check."""
    attrs = matched.get("attributes") or {}
    update_fields = ["raw_response", "distributor_order_status", "distributor_order_status_name", "updated_at"]
    pdo.raw_response = matched
    if not pdo.po_number:
        pdo.po_number = reference
        update_fields.append("po_number")

    order_id = None
    for rel in attrs.get("relationships", []) or []:
        order_rel = rel.get("order") if isinstance(rel, dict) else None
        if order_rel and order_rel.get("order_id") is not None:
            order_id = str(order_rel["order_id"])
            break
    if order_id:
        pdo.distributor_internal_order_number = order_id
        update_fields.append("distributor_internal_order_number")

    pdo.distributor_order_status = src_enums.DistributorOrderRawStatus.CLOSED.value
    pdo.distributor_order_status_name = src_enums.DistributorOrderRawStatus.CLOSED.name
    pdo.save(update_fields=update_fields)

    _persist_turn14_invoice(po, attrs)
    logger.info(
        "{} (bulk invoices) Marked PurchaseOrderDistributorOrder id={} CLOSED "
        "(distributor_order_number={}).".format(_LOG_PREFIX, pdo.id, pdo.distributor_order_number)
    )


def _match_and_update_turn14_pdo(
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
    orders_index: typing.Dict[str, typing.List[typing.Dict]],
    invoices_index: typing.Dict[str, typing.List[typing.Dict]],
) -> None:
    """Same matching + field-update logic as _refresh_turn14_distributor_order, sourced from
    pre-fetched bulk indices instead of live per-PO calls. An invoices_index match wins over an
    orders_index match when a reference appears in both -- invoiced is a stronger, later signal
    than merely appearing in the (always-open) bulk orders list."""
    reference = pdo.po_number or turn_14_adapter.extract_po_reference(pdo.raw_response)
    if not reference:
        logger.warning(
            "{} No po_number/purchase_order_number found for PurchaseOrderDistributorOrder "
            "id={}; skipping.".format(_LOG_PREFIX, pdo.id)
        )
        return

    invoice_match = _find_by_website_order_number(
        invoices_index.get(str(reference), []), pdo.distributor_order_number
    )
    if invoice_match is not None:
        _apply_turn14_invoice_match(po, pdo, invoice_match, reference)
        return

    order_match = _find_by_website_order_number(
        orders_index.get(str(reference), []), pdo.distributor_order_number
    )
    if order_match is not None:
        _apply_turn14_order_match(pdo, order_match, reference)
        return

    logger.info(
        "{} No entry in the bulk orders or invoices index matched reference={} "
        "distributor_order_number={} for PurchaseOrderDistributorOrder id={}.".format(
            _LOG_PREFIX, reference, pdo.distributor_order_number, pdo.id
        )
    )


# How many days back a "recent" fetch (fresh-submission or never-checked POs) looks -- generous
# enough that a just-submitted order is always inside it, narrow enough to usually be one page.
_RECENT_ORDERS_LOOKBACK_DAYS = 7

# Fallback lookback for a reconciliation fetch when no due PO in the batch has a submitted_at
# (shouldn't normally happen -- every PO gets one at submit time -- but a wide, bounded default
# beats an unbounded "since forever" scan.
_RECONCILE_ORDERS_LOOKBACK_DAYS = 90


def _fetch_all_pages(
    fetch_page: typing.Callable[[int], typing.Dict],
) -> typing.Iterator[typing.Dict]:
    """Keep calling ``fetch_page`` with successive page numbers (1, 2, 3, ...) until Turn 14's
    own meta.total_pages says there's nothing left, yielding each page's raw response. Shared by
    both the orders and the invoices reconciliation fetch below -- same JSON:API {data,
    meta: {total_pages}} pagination shape on both endpoints (confirmed live)."""
    page, total_pages = 1, 1
    while page <= total_pages:
        data = fetch_page(page)
        yield data
        total_pages = (data.get("meta") or {}).get("total_pages", 1)
        page += 1


def _legacy_refresh_turn14_orders_for_company(
    company_provider: src_models.CompanyProviders,
    pos: typing.List[src_models.PurchaseOrder],
    now: datetime.datetime,
) -> None:
    """
    Bulk Turn14 refresh for every due CONFIRMED PO belonging to one company: a handful of
    paginated GET /v1/orders + GET /v1/invoices calls instead of one GET /v1/orders/po/{ref}
    call per PO. Both are needed -- confirmed live that GET /v1/orders never returns a closed
    order at all, so invoices is the only bulk source for that transition (see the module
    docstring and _apply_turn14_invoice_match).

    Splits the batch in two by why each PO is due (see _should_check):
      - fresh (submitted within the last hour) or never-checked: cheap, page-1-only fetch of
        both endpoints over a narrow recent window -- a just-submitted order is always on the
        newest page (Turn 14 returns both newest-first, confirmed live).
      - due only via the rolling _STALE_CHECK_INTERVAL: a full paginated fetch of both endpoints
        back to the oldest PO being reconciled this run ("keep calling" through every page, not
        just the first), so an order or invoice that's slipped past page 1 since it was
        submitted is still found.
    Both fetches land in the same two reference->entries indices; every due PO is then matched
    exactly the same way _refresh_turn14_distributor_order already does, just against
    pre-fetched data.
    """
    adapter = order_registry.get_adapter(company_provider)
    if adapter is None or not isinstance(adapter, turn_14_adapter.Turn14OrderAdapter):
        logger.info(
            "{} No Turn14 order adapter for company_provider_id={}; skipping {} PO(s).".format(
                _LOG_PREFIX, company_provider.id, len(pos)
            )
        )
        return

    recent_pos, reconcile_pos = [], []
    for po in pos:
        is_fresh = po.submitted_at and (now - po.submitted_at) <= _FREQUENT_CHECK_WINDOW
        is_never_checked = po.distributor_status_checked_at is None
        (recent_pos if (is_fresh or is_never_checked) else reconcile_pos).append(po)

    orders_index: typing.Dict[str, typing.List[typing.Dict]] = {}
    invoices_index: typing.Dict[str, typing.List[typing.Dict]] = {}
    end = now.date().isoformat()

    if recent_pos:
        start = (now - datetime.timedelta(days=_RECENT_ORDERS_LOOKBACK_DAYS)).date().isoformat()
        orders_data = adapter.get_orders(start_date=start, end_date=end, page=1)
        _index_by_po_reference(orders_data, orders_index)
        invoices_data = adapter.get_invoices_bulk(start_date=start, end_date=end, page=1)
        _index_by_po_reference(invoices_data, invoices_index)
        logger.info(
            "{} company_provider_id={}: recent fetch (page 1, since {}) -> {} order(s), "
            "{} invoice(s) indexed.".format(
                _LOG_PREFIX, company_provider.id, start,
                len(orders_data.get("data", [])), len(invoices_data.get("data", [])),
            )
        )

    if reconcile_pos:
        earliest = min(
            (po.submitted_at for po in reconcile_pos if po.submitted_at),
            default=now - datetime.timedelta(days=_RECONCILE_ORDERS_LOOKBACK_DAYS),
        )
        start = earliest.date().isoformat()

        orders_seen, orders_pages = 0, 0
        for data in _fetch_all_pages(lambda page: adapter.get_orders(start_date=start, end_date=end, page=page)):
            _index_by_po_reference(data, orders_index)
            orders_seen += len(data.get("data", []))
            orders_pages += 1

        invoices_seen, invoices_pages = 0, 0
        for data in _fetch_all_pages(
            lambda page: adapter.get_invoices_bulk(start_date=start, end_date=end, page=page)
        ):
            _index_by_po_reference(data, invoices_index)
            invoices_seen += len(data.get("data", []))
            invoices_pages += 1

        logger.info(
            "{} company_provider_id={}: reconciliation fetch (since {}) -> {} order(s) across "
            "{} page(s), {} invoice(s) across {} page(s) indexed.".format(
                _LOG_PREFIX, company_provider.id, start,
                orders_seen, orders_pages, invoices_seen, invoices_pages,
            )
        )

    for po in recent_pos + reconcile_pos:
        for pdo in po.distributor_orders.all():
            try:
                _match_and_update_turn14_pdo(po, pdo, orders_index, invoices_index)
            except Exception:
                logger.exception(
                    "{} Failed matching PurchaseOrderDistributorOrder id={} for "
                    "purchase_order_id={}.".format(_LOG_PREFIX, pdo.id, po.id)
                )


def _refresh_keystone_distributor_order(
    adapter: keystone_adapter.KeystoneOrderAdapter,
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
) -> None:
    # Queries by pdo.distributor_order_number itself (the PONumber actually submitted), not by
    # re-deriving one from the PurchaseOrder's current po_name/po_number (get_order_status would)
    # -- po_name can be set/changed after submission, which would silently query the wrong PO.
    result = adapter.get_order_status_by_reference(pdo.distributor_order_number)
    matched = next(
        (o for o in result.orders if o.distributor_order_number == pdo.distributor_order_number), None
    )
    if matched is None:
        logger.info(
            "{} No GetOrderHistory entry matched distributor_order_number={} for "
            "PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, pdo.distributor_order_number, pdo.id)
        )
        return

    rows = (matched.raw_response or {}).get("rows") or []
    # get_order_status already sorts rows chronologically before returning, so the last row is
    # the most recent transaction for this PO.
    latest = rows[-1] if rows else {}

    update_fields = ["raw_response", "processed_order", "updated_at"]
    pdo.raw_response = matched.raw_response
    pdo.processed_order = keystone_adapter.decode_and_merge_order_history(rows)
    if not pdo.po_number:
        # Keystone has no separate order id -- distributor_order_number already IS the po_number.
        pdo.po_number = pdo.distributor_order_number
        update_fields.append("po_number")

    internal_order_number = latest.get("EKKEY#")
    if internal_order_number:
        pdo.distributor_internal_order_number = internal_order_number
        update_fields.append("distributor_internal_order_number")

    raw_status = keystone_adapter.translate_order_status(matched.status_code)
    if raw_status is not None:
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]
    else:
        logger.warning(
            "{} Unrecognized Keystone EKSTAT {!r} for PurchaseOrderDistributorOrder id={}; "
            "leaving distributor_order_status unset.".format(_LOG_PREFIX, matched.status_code, pdo.id)
        )

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} Updated raw_response for PurchaseOrderDistributorOrder id={} (distributor_order_number={}).".format(
            _LOG_PREFIX, pdo.id, pdo.distributor_order_number
        )
    )


def _refresh_meyer_distributor_order(
    adapter: meyer_adapter.MeyerOrderAdapter,
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
) -> None:
    """
    Meyer's distributor_order_number IS its own real OrderNumber, assigned at submit time (see
    MeyerOrderAdapter.submit_order/_parse_submit_response) -- querying SalesOrderDetail by that
    exact value always returns exactly one order (its single-object response mode), unlike
    Turn14/Keystone, which both have to search/match among several entries sharing one PO
    reference.
    """
    result = adapter.get_order_status_by_reference(pdo.distributor_order_number)
    matched = next(
        (o for o in result.orders if o.distributor_order_number == pdo.distributor_order_number), None
    )
    if matched is None:
        logger.info(
            "{} No SalesOrderDetail entry matched distributor_order_number={} for "
            "PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, pdo.distributor_order_number, pdo.id)
        )
        return

    update_fields = ["raw_response", "updated_at"]
    pdo.raw_response = matched.raw_response
    if not pdo.po_number:
        # CustomerPO is what we actually submitted (base.resolve_po_number at submit time),
        # distinct from Meyer's own OrderNumber (distributor_order_number) -- same two-numbering
        # shape as Turn14's po_number/website_order_number, unlike Keystone's single numbering.
        customer_po = (matched.raw_response or {}).get("CustomerPO")
        if customer_po:
            pdo.po_number = customer_po
            update_fields.append("po_number")

    raw_status = meyer_adapter.translate_order_status(matched.status_code)
    if raw_status is not None:
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]
    else:
        logger.warning(
            "{} Unrecognized Meyer status_code {!r} for PurchaseOrderDistributorOrder id={}; "
            "leaving distributor_order_status unset.".format(_LOG_PREFIX, matched.status_code, pdo.id)
        )

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} Updated raw_response for PurchaseOrderDistributorOrder id={} (distributor_order_number={}).".format(
            _LOG_PREFIX, pdo.id, pdo.distributor_order_number
        )
    )


def _persist_invoices(po: src_models.PurchaseOrder, invoices: typing.List) -> None:
    """Same persistence shape as purchase_order_jobs._sync_invoices (the older general
    status-check path) -- duplicated rather than shared to avoid a cross-module dependency for
    what's a handful of straightforward field assignments."""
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
                    {"ship_method": t.ship_method, "tracking_number": t.tracking_number}
                    for t in invoice.tracking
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


def _refresh_premier_distributor_order(
    adapter: premier_adapter.PremierOrderAdapter,
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
) -> None:
    """
    Premier never fans one PurchaseOrder out into multiple distributor orders (see
    PremierOrderAdapter.submit_order), so unlike Turn14/Keystone/Meyer there's no
    searching/matching a specific entry among several sharing one PO reference -- every
    tracking entry get_order_status returns for this PO belongs to this one row. That lookup is
    still keyed by base.resolve_po_number (Premier's /tracking endpoint has no salesOrderNumber
    filter at all and never returns full order details -- only shipping-specific fields, per
    developer.premierwd.com/#tracking), unlike invoices below, which ARE filterable by
    salesOrderNumber and so are fetched directly via pdo.distributor_order_number -- no
    discovery step needed. GET /sales-orders/{salesOrderNumber} (get_full_order) is what
    actually carries the full order (customer, ship-to, priced/warehoused line items) -- fetched
    here and merged into raw_response alongside tracking, instead of raw_response ending up with
    only GET /tracking's narrow shipping fields (its previous behavior, which silently discarded
    the full order data every refresh replaced it with).
    """
    try:
        result = adapter.get_order_status(po)
    except order_exceptions.OrderAdapterError:
        logger.exception(
            "{} get_order_status failed for PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, pdo.id)
        )
        return

    tracking_numbers = sorted({t for o in result.orders for t in o.tracking_numbers if t})
    carriers = sorted({o.carrier for o in result.orders if o.carrier})
    full_order = adapter.get_full_order(pdo.distributor_order_number)

    update_fields = ["raw_response", "tracking_numbers", "updated_at"]
    pdo.raw_response = {
        "order": full_order,
        "tracking": [o.raw_response for o in result.orders if o.raw_response],
    }
    pdo.tracking_numbers = tracking_numbers
    if carriers:
        pdo.carrier = ", ".join(carriers)
        update_fields.append("carrier")
    if not pdo.po_number:
        customer_po = full_order.get("customerPurchaseOrderNumber")
        if customer_po:
            pdo.po_number = customer_po
            update_fields.append("po_number")

    try:
        invoices = adapter.get_invoices_by_sales_order_number(pdo.distributor_order_number)
    except order_exceptions.OrderAdapterError:
        logger.warning(
            "{} Invoice fetch failed for PurchaseOrderDistributorOrder id={}; distributor_order_status "
            "left unset this round.".format(_LOG_PREFIX, pdo.id)
        )
        invoices = None

    if invoices is not None:
        _persist_invoices(po, invoices)
        # Premier gives no OPEN/CLOSED field of its own (unlike Keystone/Meyer/Turn14's literal
        # status) -- having at least one invoice is the only signal available that the order is
        # actually done, same "invoiced == closed" rule the other three apply to their own field.
        raw_status = (
            src_enums.DistributorOrderRawStatus.CLOSED if invoices else src_enums.DistributorOrderRawStatus.OPEN
        )
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} Updated raw_response for PurchaseOrderDistributorOrder id={} (distributor_order_number={}).".format(
            _LOG_PREFIX, pdo.id, pdo.distributor_order_number
        )
    )


# Delivery statuses that mean "nothing further will happen to this order" -- see
# _refresh_wheelpros_distributor_order.
_WHEELPROS_TERMINAL_DELIVERY_STATUSES = {"delivered", "cancelled"}


def _refresh_wheelpros_distributor_order(
    adapter: wheelpros_adapter.WheelProsOrderAdapter,
    po: src_models.PurchaseOrder,
    pdo: src_models.PurchaseOrderDistributorOrder,
) -> None:
    """
    Wheel Pros never fans one PurchaseOrder out into multiple distributor orders (single
    supplierOrderNumber per submission, no per-line confirmation detail -- see
    WheelProsOrderAdapter.submit_order), so like Premier/Keystone there's no searching/matching a
    specific entry among several sharing one PO reference. adapter.get_order_status(purchase_order)
    already keys its lookup off pdo.distributor_order_number whenever at least one
    PurchaseOrderDistributorOrder exists for this PO, the same drift-safe pattern Keystone/Meyer's
    own get_order_status_by_reference enforces -- no separate by-reference call needed here.

    Wheel Pros has no invoice API (supports_invoices() stays False) and no order-level
    OPEN/CLOSED field of its own either -- confirmed against its live OrderTrackingResponseSchema,
    salesOrders[] carries no status/orderStatus field at all (see get_order_status). The only
    completion signal available is each result order's own delivery_status (already normalized
    from trackingInfo[].statusCode) -- CLOSED once every returned order's delivery_status is
    terminal ("delivered" or "cancelled"), OPEN while any order has none yet or is still
    "in_transit". No delivery_status at all (e.g. a fresh order Wheel Pros hasn't shipped yet)
    leaves distributor_order_status unset this round rather than guessing OPEN vs. CLOSED from
    nothing.
    """
    try:
        result = adapter.get_order_status(po)
    except order_exceptions.OrderAdapterError:
        logger.exception(
            "{} get_order_status failed for PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, pdo.id)
        )
        return

    tracking_numbers = sorted({t for o in result.orders for t in o.tracking_numbers if t})
    carriers = sorted({o.carrier for o in result.orders if o.carrier})

    update_fields = ["raw_response", "tracking_numbers", "updated_at"]
    pdo.raw_response = {"orders": [o.raw_response for o in result.orders if o.raw_response]}
    pdo.tracking_numbers = tracking_numbers
    if carriers:
        pdo.carrier = ", ".join(carriers)
        update_fields.append("carrier")

    delivery_statuses = [o.delivery_status for o in result.orders if o.delivery_status]
    if delivery_statuses:
        raw_status = (
            src_enums.DistributorOrderRawStatus.CLOSED
            if all(s in _WHEELPROS_TERMINAL_DELIVERY_STATUSES for s in delivery_statuses)
            else src_enums.DistributorOrderRawStatus.OPEN
        )
        pdo.distributor_order_status = raw_status.value
        pdo.distributor_order_status_name = raw_status.name
        update_fields += ["distributor_order_status", "distributor_order_status_name"]

    pdo.save(update_fields=update_fields)
    logger.info(
        "{} Updated raw_response for PurchaseOrderDistributorOrder id={} (distributor_order_number={}).".format(
            _LOG_PREFIX, pdo.id, pdo.distributor_order_number
        )
    )


# Per-adapter-type refresh handler, all sharing the (adapter, po, pdo) signature -- add an entry
# here (and its own _refresh_<x>_distributor_order function) as each new distributor is wired up.
_REFRESH_HANDLERS = {
    turn_14_adapter.Turn14OrderAdapter: _refresh_turn14_distributor_order,
    keystone_adapter.KeystoneOrderAdapter: _refresh_keystone_distributor_order,
    meyer_adapter.MeyerOrderAdapter: _refresh_meyer_distributor_order,
    wheelpros_adapter.WheelProsOrderAdapter: _refresh_wheelpros_distributor_order,
    premier_adapter.PremierOrderAdapter: _refresh_premier_distributor_order,
}


def _legacy_refresh_purchase_order(po: src_models.PurchaseOrder) -> None:
    adapter = order_registry.get_adapter(po.company_provider)
    if adapter is None:
        logger.info(
            "{} No order adapter available for purchase_order_id={} (company_provider_id={}); "
            "skipping.".format(_LOG_PREFIX, po.id, po.company_provider_id)
        )
        return

    handler = _REFRESH_HANDLERS.get(type(adapter))
    if handler is None:
        logger.info(
            "{} {} not implemented yet for purchase_order_id={}; skipping.".format(
                _LOG_PREFIX, po.company_provider.provider.kind_name, po.id
            )
        )
        return

    for pdo in po.distributor_orders.all():
        try:
            handler(adapter, po, pdo)
        except Exception:
            logger.exception(
                "{} Failed refreshing PurchaseOrderDistributorOrder id={} for "
                "purchase_order_id={}.".format(_LOG_PREFIX, pdo.id, po.id)
            )


def refresh_purchase_order_now(po: src_models.PurchaseOrder) -> None:
    """
    Public single-PO entry point for on-demand refreshes -- see the
    .../purchase-orders/<id>/refresh-status/ API endpoint (purchase_orders_services.
    refresh_purchase_order_status). Runs the exact same per-distributor refresh logic
    refresh_confirmed_purchase_orders' batch sweep uses, but bypasses _should_check's
    frequent-then-rolling-interval cadence gate entirely, since this is an explicit, user-initiated
    request rather than a scheduled poll -- a user clicking "refresh" should always get a real
    refresh, not "not due yet". Today's path, for companies WITHOUT order tracking (Scout, Tracker); companies with it
    use refresh_tracked_purchase_order_now.
    """
    _legacy_refresh_purchase_order(po)
    po.distributor_status_checked_at = timezone.now()
    po.save(update_fields=["distributor_status_checked_at", "updated_at"])


def _legacy_refresh_confirmed_purchase_orders(
    qs: typing.Iterable[src_models.PurchaseOrder], now: datetime.datetime
) -> typing.Dict[str, int]:
    """Today's sweep, unchanged, for companies WITHOUT order tracking (Scout, Tracker): CONFIRMED POs only, today's
    handlers, no writer, no events, no packages. The only differences from the code before order tracking: it
    receives the (already filtered) POs, and every connection runs inside its own try (see below) so one bad
    connection, e.g. a spent Turn 14 budget, cannot abort the rest of the run."""
    checked = 0
    skipped = 0
    failed_connections = []

    # Turn14 POs are pulled out and grouped by company so _refresh_turn14_orders_for_company can
    # do one bulk GET /v1/orders fetch per company instead of _refresh_purchase_order's one
    # GET /v1/orders/po/{ref} call per PO. Every other provider is untouched -- same per-PO
    # _refresh_purchase_order path as before.
    turn14_pos_by_company: typing.Dict[int, typing.List[src_models.PurchaseOrder]] = {}
    turn14_company_providers: typing.Dict[int, src_models.CompanyProviders] = {}
    other_pos: typing.List[src_models.PurchaseOrder] = []

    for po in qs:
        is_turn14 = po.company_provider.provider.kind == src_enums.BrandProviderKind.TURN_14.value
        due = _should_check_turn14(po, now) if is_turn14 else _should_check(po, now)
        if not due:
            skipped += 1
            continue
        if is_turn14:
            turn14_pos_by_company.setdefault(po.company_provider_id, []).append(po)
            turn14_company_providers[po.company_provider_id] = po.company_provider
        else:
            other_pos.append(po)

    other_by_connection: typing.Dict[int, typing.List[src_models.PurchaseOrder]] = {}
    for po in other_pos:
        other_by_connection.setdefault(po.company_provider_id, []).append(po)

    for company_provider_id, pos in other_by_connection.items():
        try:
            for po in pos:
                _legacy_refresh_purchase_order(po)
                po.distributor_status_checked_at = now
                po.save(update_fields=["distributor_status_checked_at", "updated_at"])
                checked += 1
        except Exception:
            # Includes RateBudgetExhausted. The POs of this connection not reached stay unmarked, so they are
            # due again next run; the other connections carry on.
            logger.exception(
                "{} Legacy refresh failed for company_provider_id={}.".format(_LOG_PREFIX, company_provider_id)
            )
            failed_connections.append(company_provider_id)

    for company_provider_id, pos in turn14_pos_by_company.items():
        try:
            _legacy_refresh_turn14_orders_for_company(turn14_company_providers[company_provider_id], pos, now)
        except Exception:
            logger.exception(
                "{} Legacy Turn14 refresh failed for company_provider_id={}.".format(_LOG_PREFIX, company_provider_id)
            )
            failed_connections.append(company_provider_id)
            continue
        for po in pos:
            po.distributor_status_checked_at = now
            po.save(update_fields=["distributor_status_checked_at", "updated_at"])
            checked += 1

    logger.info("{} Checked {} PO(s), skipped {} (not due yet).".format(_LOG_PREFIX, checked, skipped))
    return {"checked": checked, "skipped": skipped, "failed_connections": failed_connections}


# ---------------------------------------------------------------------------
# Order tracking path (companies whose plan includes order_tracking: Hunter, Pack, Hunter trial)
# ---------------------------------------------------------------------------
#
# One sweep, two paths. Companies WITHOUT the feature keep today's code (_legacy_* above). Tracked companies get:
#   - selection of every unresolved app-placed (api channel) PO that can still change, not only CONFIRMED ones;
#   - one handler call per PO that fetches each distributor order once and hands the result to the writer
#     (order_tracking.apply_distributor_status);
#   - per-connection hourly caps, stop-on-exhausted, failure backoff, and resolution (stop asking).
# See docs/plans/order-tracking.md, "Refresh job (Phase 1)".

_TRACKED_STATUSES = [
    src_enums.PurchaseOrderStatus.SUBMITTED.value,
    src_enums.PurchaseOrderStatus.CONFIRMED.value,
    src_enums.PurchaseOrderStatus.PARTIALLY_FULFILLED.value,
    src_enums.PurchaseOrderStatus.FULFILLED.value,
]

# A failing PO is retried after 15 min, then 1 h, then every 4 h.
_FAILURE_BACKOFF = [datetime.timedelta(minutes=15), datetime.timedelta(hours=1), datetime.timedelta(hours=4)]

_K = src_enums.BrandProviderKind
# Hard hour cap per connection (identity = company_provider id). Every distributor call a tracked check makes charges it
# first, one by one, through _charge_connection (called by the handlers): a check that makes 1 call charges 1, a
# Premier check that also reads the sales order and the invoices charges 3. Turn 14 is not here: it is bulk per
# credential and gets its own track buckets (clients/turn_14/rate_limit.py).
_CONNECTION_HOUR_CAPS: typing.Dict[int, typing.Tuple[str, int]] = {
    _K.KEYSTONE.value: ("keystone", 60),
    _K.MEYER.value: ("meyer", 120),
    _K.PREMIER_PERFORMANCE.value: ("premier", 90),
    _K.WHEELPROS.value: ("wheelpros", 60),
    _K.ATD.value: ("atd", 60),
    _K.ALLPRO_DISTRIBUTING.value: ("allpro", 60),
    _K.MOTOR_STATE_DISTRIBUTING.value: ("motorstate", 60),
    _K.NTW.value: ("ntw", 60),
}


def _charge_connection(company_provider: src_models.CompanyProviders, calls: int = 1) -> None:
    """Take ``calls`` slots of this connection's hour bucket, before the calls are made. Raises RateBudgetExhausted
    when the bucket is spent."""
    cap = _CONNECTION_HOUR_CAPS.get(company_provider.provider.kind)
    if cap is None:
        return
    bucket = rate_limit.Bucket("orders:{}:hour".format(cap[0]), str(company_provider.id), cap[1], 3600)
    for _ in range(calls):
        rate_limit.acquire([bucket], meter_key="orders:{}".format(cap[0]))


def _try_charge(adapter: typing.Any) -> bool:
    """Charge one call for an OPTIONAL extra call (invoices, sales order). False when the budget is spent: the caller
    skips the extra and still writes what it already fetched."""
    try:
        _charge_connection(adapter.company_provider)
    except rate_limit.RateBudgetExhausted:
        logger.warning(
            "{} Budget spent for company_provider_id={}; skipping an optional call.".format(
                _LOG_PREFIX, adapter.company_provider.id
            )
        )
        return False
    return True


@dataclasses.dataclass
class RefreshOutcome:
    """What one per-PO handler did. ``calls`` is how many distributor API calls it made (for the run summary);
    ``apply_result`` is the writer's result when the handler wrote through it."""

    calls: int = 0
    apply_result: typing.Optional[order_tracking.ApplyResult] = None
    detail: typing.Optional[str] = None


TrackedHandler = typing.Callable[[typing.Any, src_models.PurchaseOrder], RefreshOutcome]


# Adapter class -> tracked per-PO handler (filled in below, once the handlers are defined). An adapter with no entry is
# skipped with a log line, as before.
_TRACKED_HANDLERS: typing.Dict[type, TrackedHandler] = {}


def _tracked_handler_for(adapter: typing.Any) -> typing.Optional[TrackedHandler]:
    return _TRACKED_HANDLERS.get(type(adapter))


def _tracked_company_ids(company_ids: typing.Iterable[int]) -> typing.Set[int]:
    # Imported lazily: keeps the API layer out of this module's import time.
    from src.api.services import billing

    return {company_id for company_id in company_ids if billing.has_order_tracking(company_id)}


def _is_api_channel(po: src_models.PurchaseOrder) -> bool:
    from src.api.services import purchase_orders as purchase_orders_service

    return purchase_orders_service._po_fulfillment_channel(po) == "api"


def _select_tracked_pos(
    tracked_company_ids: typing.Set[int], now: datetime.datetime
) -> typing.Tuple[typing.List[src_models.PurchaseOrder], int]:
    """(due POs in processing order, number not due yet). Unresolved app-placed POs of tracked companies, with a
    distributor order, submitted within TRACKING_MAX_AGE_DAYS, not backing off. Never-checked and fresh (< 1 h) POs
    first, then oldest distributor_status_checked_at first."""
    oldest = now - datetime.timedelta(days=order_tracking.TRACKING_MAX_AGE_DAYS)
    qs = (
        src_models.PurchaseOrder.objects.filter(
            company_id__in=tracked_company_ids,
            status__in=_TRACKED_STATUSES,
            tracking_resolved_at__isnull=True,
            submitted_at__gte=oldest,
            distributor_orders__isnull=False,
        )
        .filter(Q(tracking_next_check_at__isnull=True) | Q(tracking_next_check_at__lte=now))
        .select_related("company_provider__provider", "company_provider__company", "order_account")
        .prefetch_related("distributor_orders")
        .distinct()
    )
    due: typing.List[src_models.PurchaseOrder] = []
    skipped = 0
    for po in qs:
        if not _is_api_channel(po):
            continue
        is_turn14 = po.company_provider.provider.kind == _K.TURN_14.value
        if _should_check_turn14(po, now) if is_turn14 else _should_check(po, now):
            due.append(po)
        else:
            skipped += 1

    def _priority(po: src_models.PurchaseOrder) -> typing.Tuple[int, datetime.datetime]:
        fresh = bool(po.submitted_at and (now - po.submitted_at) <= _FREQUENT_CHECK_WINDOW)
        never = po.distributor_status_checked_at is None
        return (0 if (fresh or never) else 1, po.distributor_status_checked_at or datetime.datetime.min)

    due.sort(key=_priority)
    return due, skipped


def _mark_success(po: src_models.PurchaseOrder, now: datetime.datetime) -> None:
    src_models.PurchaseOrder.objects.filter(pk=po.pk).update(
        distributor_status_checked_at=now, tracking_failure_count=0, tracking_next_check_at=None, updated_at=now
    )


def _mark_failure(po: src_models.PurchaseOrder, now: datetime.datetime) -> None:
    count = (po.tracking_failure_count or 0) + 1
    backoff = _FAILURE_BACKOFF[min(count, len(_FAILURE_BACKOFF)) - 1]
    src_models.PurchaseOrder.objects.filter(pk=po.pk).update(
        tracking_failure_count=count, tracking_next_check_at=now + backoff, updated_at=now
    )


def _connection_summary() -> typing.Dict[str, typing.Any]:
    return {"checked": 0, "failed": 0, "rate_limited": False, "calls": 0, "resolved": 0, "skipped_unsupported": 0}


def _bucket_used(scope: str, identity: str, period_seconds: int) -> int:
    """Read-only count of the current window of a rate bucket (0 when absent or unreadable)."""
    try:
        key = rate_limit._window(rate_limit.Bucket(scope, identity, 0, period_seconds), time.time())[0]
        row = src_models.ApiRateBucket.objects.filter(bucket_key=key).values_list("count", flat=True).first()
        return int(row or 0)
    except Exception:
        return 0


def _turn14_usage(adapter: typing.Any) -> typing.Dict[str, int]:
    """Tracking and total Turn 14 usage of this credential, read once at the end of a run for the run summary
    (report_turn14_api_usage reads them back from ScheduledTaskExecution.message)."""
    identity_source = getattr(getattr(adapter, "_client", None), "_identity", None)
    if not identity_source:
        return {}
    identity = rate_limit.identity_for(identity_source)
    return {
        "t14_track_hour_used": _bucket_used("t14:track:hour", identity, 3600),
        "t14_track_day_used": _bucket_used("t14:track:day", identity, 86400),
        "t14_get_hour_used": _bucket_used("t14:get:hour", identity, 3600),
        "t14_get_day_used": _bucket_used("t14:get:day", identity, 86400),
    }


def _refresh_tracked_connection(
    company_provider: src_models.CompanyProviders,
    pos: typing.List[src_models.PurchaseOrder],
    now: datetime.datetime,
    summary: typing.Dict[str, typing.Any],
) -> None:
    """Per-PO handlers for one non-Turn14 connection. A spent budget stops THIS connection (its remaining POs stay
    due and are not marked checked); any other error marks that PO failed and moves to the next."""
    adapter = order_registry.get_adapter(company_provider)
    handler = _tracked_handler_for(adapter) if adapter is not None else None
    if handler is None:
        for po in pos:
            logger.info(
                "{} No tracked handler for {} (purchase_order_id={}); skipping.".format(
                    _LOG_PREFIX, company_provider.provider.kind_name, po.id
                )
            )
            _mark_success(po, now)
            summary["skipped_unsupported"] += 1
        return
    for po in pos:
        try:
            outcome = handler(adapter, po)
        except rate_limit.RateBudgetExhausted:
            logger.warning(
                "{} Budget spent for company_provider_id={}; stopping this connection.".format(
                    _LOG_PREFIX, company_provider.id
                )
            )
            summary["rate_limited"] = True
            return
        except Exception:
            logger.exception("{} Refresh failed for purchase_order_id={}.".format(_LOG_PREFIX, po.id))
            _mark_failure(po, now)
            summary["failed"] += 1
            continue
        _mark_success(po, now)
        summary["checked"] += 1
        summary["calls"] += outcome.calls
        if outcome.apply_result is not None and outcome.apply_result.resolved:
            summary["resolved"] += 1


# ---------------------------------------------------------------------------
# Keystone, Meyer, Premier, Wheel Pros, ATD, AllPro, Motor State, NTW, tracked: one handler per PO
# ---------------------------------------------------------------------------
#
# handler(adapter, po) -> RefreshOutcome. Every distributor call is charged to the connection's hour bucket FIRST
# (_charge_connection, one by one), so the bucket counts exactly what a check really sends. All HTTP happens before the
# writer is called (it locks the PO row), the writer gets one DistributorOrderStatus per distributor order (plus the
# invoices of the same fetch) and every distributor order of a PO is fetched exactly once per check:
#   Keystone  1 GetOrderHistory per distinct reference; statuses AND invoices built from those rows.
#   Meyer     2 per distributor order (SalesOrderDetail + SalesTracking) + GET /Invoice at most once a day after it
#             shipped, until an invoice is stored.
#   Premier   1 /tracking by PO; the sales order and the invoices (2 more) only when the tracking result changed since
#             they were last read, or once a day.
#   Wheel Pros 1; ATD 1 per distributor order; NTW 1 per distributor order; Motor State 1 (the PO's orders together);
#             AllPro 1 + one billing call a day once it shipped. Invoices of ATD, NTW and Motor State cost nothing extra.
# ATD, AllPro, Motor State and NTW are not in order_tracking._CONFIRMED_STATUS_MAPPINGS, so the writer caps them.

_EXTRA_CALL_INTERVAL = datetime.timedelta(hours=24)
# Meyer reports "Invoiced: Yes" on the order itself: once it does and no invoice is stored yet, look again after this.
_MEYER_INVOICED_RECHECK_INTERVAL = datetime.timedelta(hours=1)


def _charger(adapter: typing.Any) -> typing.Callable[[], None]:
    return lambda: _charge_connection(adapter.company_provider)


def _iso(value: datetime.datetime) -> str:
    return value.replace(microsecond=0).isoformat()


def _parse_iso(value: typing.Any) -> typing.Optional[datetime.datetime]:
    try:
        return datetime.datetime.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


def _older_than(value: typing.Any, interval: datetime.timedelta, now: datetime.datetime) -> bool:
    """True when ``value`` (an ISO time stored by an earlier check) is missing or at least ``interval`` old."""
    when = _parse_iso(value)
    return when is None or now - when >= interval


def _pdo_for(
    pdos: typing.Sequence[src_models.PurchaseOrderDistributorOrder], number: str
) -> typing.Optional[src_models.PurchaseOrderDistributorOrder]:
    found = next((p for p in pdos if p.distributor_order_number == number), None)
    return found if found is not None else (pdos[0] if len(pdos) == 1 else None)


def _apply(
    po: src_models.PurchaseOrder,
    statuses: typing.List[order_base.DistributorOrderStatus],
    invoices: typing.Optional[typing.List[order_base.DistributorInvoice]],
    now: datetime.datetime,
    kind: int,
    calls: int,
) -> RefreshOutcome:
    result = (
        order_tracking.apply_distributor_status(po, statuses, invoices, now, provider_kind=kind) if statuses else None
    )
    return RefreshOutcome(calls=calls, apply_result=result)


def _refresh_tracked_keystone_po(
    adapter: keystone_adapter.KeystoneOrderAdapter, po: src_models.PurchaseOrder
) -> RefreshOutcome:
    """One GetOrderHistory per distinct reference (the PONumber actually submitted, never re-derived from the PO's
    current name); the lines, boxes, events and invoices all come from those rows."""
    now = timezone.now()
    statuses: typing.List[order_base.DistributorOrderStatus] = []
    invoices: typing.Dict[str, order_base.DistributorInvoice] = {}
    snapshots: typing.Dict[str, typing.Tuple[typing.Optional[order_base.DistributorOrderStatus], typing.List]] = {}
    calls = 0
    for pdo in po.distributor_orders.all():
        reference = pdo.distributor_order_number
        if reference in snapshots:
            continue
        snapshots[reference] = adapter.get_order_snapshot(reference, before_call=_charger(adapter))
        calls += 1
        status, order_invoices = snapshots[reference]
        if status is None:
            logger.info(
                "{} No GetOrderHistory entry matched distributor_order_number={} for "
                "PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, reference, pdo.id)
            )
            continue
        rows = status.raw_response["rows"]
        update_fields = ["raw_response", "processed_order", "updated_at"]
        pdo.raw_response = status.raw_response
        pdo.processed_order = keystone_adapter.decode_and_merge_order_history(rows)
        if not pdo.po_number:
            pdo.po_number = reference
            update_fields.append("po_number")
        internal = next((r.get("EKKEY#") for r in reversed(rows) if r.get("EKKEY#") not in (None, "", "0")), None)
        if internal and pdo.distributor_internal_order_number != internal:
            pdo.distributor_internal_order_number = internal
            update_fields.append("distributor_internal_order_number")
        pdo.save(update_fields=update_fields)
        statuses.append(status)
        for invoice in order_invoices:
            invoices[invoice.invoice_number] = invoice
    return _apply(po, statuses, list(invoices.values()) if statuses else None, now, _K.KEYSTONE.value, calls)


def _meyer_stored_invoices_cover(
    po: src_models.PurchaseOrder, number: str, detail: typing.Optional[typing.Dict[str, typing.Any]]
) -> bool:
    """True when the stored invoices of Meyer order ``number`` carry at least the ordered quantity of every
    SalesOrderDetail item; without items the order's size is unknown, so any stored invoice counts."""
    stored = [i for i in po.invoices.all() if i.distributor_order_number == number]
    if not stored:
        return False
    ordered: typing.Dict[str, int] = {}
    for item in (detail.get("Items") if isinstance(detail, dict) else None) or []:
        part = (item.get("ItemNumber") or "").strip()
        if part:
            ordered[part] = ordered.get(part, 0) + order_tracking._int(item.get("Quantity"))
    if not ordered:
        return True
    invoiced: typing.Dict[str, int] = {}
    for invoice in stored:
        for line in invoice.line_items or []:
            part = (line.get("part_number") or "").strip()
            invoiced[part] = invoiced.get(part, 0) + order_tracking._int(line.get("quantity"))
    return all(invoiced.get(part, 0) >= quantity for part, quantity in ordered.items())


def _refresh_tracked_meyer_po(adapter: meyer_adapter.MeyerOrderAdapter, po: src_models.PurchaseOrder) -> RefreshOutcome:
    """SalesOrderDetail + SalesTracking per distributor order, each Meyer order number once. GET /Invoice for an order
    at most once a day after it shipped, until the stored invoices cover the ordered quantities (a second shipment
    raises a second invoice); once an hour while the order itself says Invoiced: Yes and none is stored yet."""
    now = timezone.now()
    stored_invoiced = {i.distributor_order_number for i in po.invoices.all()}
    statuses: typing.List[order_base.DistributorOrderStatus] = []
    invoices: typing.List[order_base.DistributorInvoice] = []
    fetched_numbers: typing.Set[str] = set()
    calls = 0
    for pdo in po.distributor_orders.all():
        number = pdo.distributor_order_number
        if number in fetched_numbers:
            continue
        fetched_numbers.add(number)
        status, made = adapter.get_order_snapshot(number, before_call=_charger(adapter))
        calls += made
        if status is None:
            logger.info(
                "{} No SalesOrderDetail entry matched distributor_order_number={} for "
                "PurchaseOrderDistributorOrder id={}.".format(_LOG_PREFIX, number, pdo.id)
            )
            continue
        previous = pdo.raw_response if isinstance(pdo.raw_response, dict) else {}
        checked_at = previous.get("_invoice_checked_at")
        raw = dict(status.raw_response or {})
        shipped = bool(status.tracking_numbers or status.packages or status.delivery_status or status.closed)
        first_invoice_due = status.closed and number not in stored_invoiced
        interval = _MEYER_INVOICED_RECHECK_INTERVAL if first_invoice_due else _EXTRA_CALL_INTERVAL
        if (
            shipped
            and not _meyer_stored_invoices_cover(po, number, status.raw_response)
            and _older_than(checked_at, interval, now)
            and _try_charge(adapter)
        ):
            calls += 1
            order_invoices = adapter.get_invoices_by_order_number(number)
            invoices.extend(order_invoices)
            status.events.extend(order_base.invoice_events(order_invoices))
            checked_at = _iso(now)
        if checked_at:
            raw["_invoice_checked_at"] = checked_at
        update_fields = ["raw_response", "updated_at"]
        pdo.raw_response = raw
        if not pdo.po_number and raw.get("CustomerPO"):
            # CustomerPO is what we submitted (base.resolve_po_number at submit time), distinct from Meyer's own
            # OrderNumber (distributor_order_number).
            pdo.po_number = raw["CustomerPO"]
            update_fields.append("po_number")
        pdo.save(update_fields=update_fields)
        statuses.append(status)
    return _apply(po, statuses, invoices or None, now, _K.MEYER.value, calls)


def _refresh_tracked_premier_po(
    adapter: premier_adapter.PremierOrderAdapter, po: src_models.PurchaseOrder
) -> RefreshOutcome:
    """GET /tracking by PO on every check. The sales order (its lines) and the invoices are read only when the tracking
    result differs from the one they were last read at, or once a day; otherwise the stored sales order is reused and
    the stored invoices still count for fully_invoiced. Every call is charged first, so a check that reads all three
    charges 3."""
    now = timezone.now()
    pdos = list(po.distributor_orders.all())
    if not pdos:
        return RefreshOutcome()
    pdo = pdos[0]  # Premier never fans one PO out into several distributor orders (see PremierOrderAdapter)
    _charge_connection(adapter.company_provider)
    entries = adapter.get_tracking_entries(po)
    calls = 1
    stored = pdo.raw_response if isinstance(pdo.raw_response, dict) else {}
    signature = premier_adapter.tracking_signature(entries)
    full_order = stored.get("order") if isinstance(stored.get("order"), dict) else {}
    invoices: typing.Optional[typing.List[order_base.DistributorInvoice]] = None
    extras_done = False
    due = (
        signature != stored.get("_extras_signature")
        or _older_than(stored.get("_extras_checked_at"), _EXTRA_CALL_INTERVAL, now)
        or not full_order
    )
    if due and _try_charge(adapter):
        calls += 1
        fetched = adapter.get_full_order(pdo.distributor_order_number)
        full_order = fetched or full_order
        if _try_charge(adapter):
            calls += 1
            try:
                invoices = adapter.get_invoices_by_sales_order_number(pdo.distributor_order_number)
                extras_done = bool(fetched)
            except order_exceptions.OrderAdapterError:
                logger.warning(
                    "{} Invoice fetch failed for PurchaseOrderDistributorOrder id={}; retried at the next check.".format(
                        _LOG_PREFIX, pdo.id
                    )
                )
    status = premier_adapter.build_tracked_status(pdo.distributor_order_number, entries, full_order, invoices)
    raw = {"order": full_order, "tracking": entries}
    if extras_done:
        raw["_extras_signature"] = signature
        raw["_extras_checked_at"] = _iso(now)
    else:
        raw.update({k: stored[k] for k in ("_extras_signature", "_extras_checked_at") if k in stored})
    update_fields = ["raw_response", "tracking_numbers", "updated_at"]
    pdo.raw_response = raw
    pdo.tracking_numbers = status.tracking_numbers
    if status.carrier:
        pdo.carrier = status.carrier
        update_fields.append("carrier")
    if not pdo.po_number and full_order.get("customerPurchaseOrderNumber"):
        pdo.po_number = full_order["customerPurchaseOrderNumber"]
        update_fields.append("po_number")
    pdo.save(update_fields=update_fields)
    return _apply(po, [status], invoices, now, _K.PREMIER_PERFORMANCE.value, calls)


def _allpro_billing_due(
    adapter: typing.Any, po: src_models.PurchaseOrder, now: datetime.datetime
) -> typing.Callable[[typing.List[order_base.DistributorOrderStatus]], bool]:
    """AllPro's billing call (the one extra): once a day per PO, only after the order shipped. It also charges the
    budget for the call; a spent budget answers no."""
    pdos = list(po.distributor_orders.all())
    stored = pdos[0].raw_response if pdos and isinstance(pdos[0].raw_response, dict) else {}

    def due(statuses: typing.List[order_base.DistributorOrderStatus]) -> bool:
        shipped = any(s.tracking_numbers or s.packages for s in statuses)
        return (
            shipped
            and _older_than(stored.get("billing_checked_at"), _EXTRA_CALL_INTERVAL, now)
            and _try_charge(adapter)
        )

    return due


def _adapter_handler(
    kind: int,
    invoices_due_for: typing.Optional[
        typing.Callable[[typing.Any, src_models.PurchaseOrder, datetime.datetime], typing.Callable]
    ] = None,
) -> TrackedHandler:
    """The handler of an adapter that fetches the whole PO in get_status_and_invoices (Wheel Pros, ATD, AllPro, Motor
    State, NTW): every call goes through the budget first, the raw responses are stored, then the writer."""

    def handler(adapter: typing.Any, po: src_models.PurchaseOrder) -> RefreshOutcome:
        now = timezone.now()
        pdos = list(po.distributor_orders.all())
        stored = pdos[0].raw_response if pdos and isinstance(pdos[0].raw_response, dict) else {}
        snapshot = adapter.get_status_and_invoices(
            po,
            before_call=_charger(adapter),
            invoices_due=invoices_due_for(adapter, po, now) if invoices_due_for else None,
        )
        for status in snapshot.statuses:
            pdo = _pdo_for(pdos, status.distributor_order_number)
            if pdo is None:
                continue
            raw: typing.Any = status.raw_response
            if kind == _K.ALLPRO_DISTRIBUTING.value:
                raw = {"tracking": status.raw_response}
                billing_at = _iso(now) if snapshot.extra.get("billing_checked") else stored.get("billing_checked_at")
                if billing_at:
                    raw["billing_checked_at"] = billing_at
            pdo.raw_response = raw
            pdo.save(update_fields=["raw_response", "updated_at"])
        return _apply(po, snapshot.statuses, snapshot.invoices, now, kind, snapshot.calls)

    return handler


_TRACKED_HANDLERS.update(
    {
        keystone_adapter.KeystoneOrderAdapter: _refresh_tracked_keystone_po,
        meyer_adapter.MeyerOrderAdapter: _refresh_tracked_meyer_po,
        premier_adapter.PremierOrderAdapter: _refresh_tracked_premier_po,
        wheelpros_adapter.WheelProsOrderAdapter: _adapter_handler(_K.WHEELPROS.value),
        atd_adapter.ATDOrderAdapter: _adapter_handler(_K.ATD.value),
        allpro_adapter.AllProOrderAdapter: _adapter_handler(_K.ALLPRO_DISTRIBUTING.value, _allpro_billing_due),
        motorstate_adapter.MotorStateOrderAdapter: _adapter_handler(_K.MOTOR_STATE_DISTRIBUTING.value),
        ntw_adapter.NtwOrderAdapter: _adapter_handler(_K.NTW.value),
    }
)


# ---------------------------------------------------------------------------
# Turn 14, tracked: bulk per credential, through the writer
# ---------------------------------------------------------------------------
#
# Per credential and run (docs/plans/order-tracking.md, "Turn 14 per credential"). Every order read below goes through
# Turn14OrderApiClient, which takes t14:track:hour/day slots BEFORE the shared t14:get ones, so a spent tracking cap
# never charges the shared budget:
#   - courtesy: skip the credential when its shared t14:get hour count is above TRACKING_COURTESY_SKIP_HOUR_USAGE
#     (one SELECT); the POs stay due;
#   - only fresh POs due (submitted < 1 h ago or never checked): page 1 of orders and invoices over the last 7 days;
#   - otherwise: orders (open only) since the oldest due PO, all pages; invoices since that PO minus 2 days, never more
#     than 30 days back, at most 5 pages. Resolved POs drop out of the selection, so the window shrinks;
#   - at most T14_LOOKUPS_PER_RUN one-time GET /v1/orders/{id} for distributor orders known only from an invoice
#     (detail_fetched_at null), newest PO first;
#   - no per-PO calls and no package_details. Packages come from the `tracking` arrays on orders and invoices.
# All HTTP happens first; each PO is then written in its own transaction by order_tracking.apply_distributor_status.

T14_INVOICE_MAX_PAGES = 5
T14_INVOICE_MAX_DAYS = 30
T14_LOOKUPS_PER_RUN = 10
_T14_INVOICE_WINDOW_MARGIN = datetime.timedelta(days=2)


@dataclasses.dataclass
class Turn14Run:
    """What one credential's bulk run did: call counts, how it ended, and which POs failed."""

    orders_pages: int = 0
    invoice_pages: int = 0
    lookups: int = 0
    per_po_calls: int = 0
    orders_start: typing.Optional[str] = None
    invoices_start: typing.Optional[str] = None
    invoices_truncated: bool = False
    courtesy_skipped: bool = False
    no_adapter: bool = False
    rate_limited: bool = False
    resolved: int = 0
    unmatched_distributor_lines: int = 0
    failed_po_ids: typing.Set[int] = dataclasses.field(default_factory=set)

    @property
    def calls(self) -> int:
        return self.orders_pages + self.invoice_pages + self.lookups + self.per_po_calls


def _t14_reference(pdo: src_models.PurchaseOrderDistributorOrder) -> typing.Optional[str]:
    return pdo.po_number or turn_14_adapter.extract_po_reference(pdo.raw_response)


def _t14_invoice_entries_for(
    indexed: typing.List[typing.Dict], distributor_order_number: typing.Optional[str]
) -> typing.List[typing.Dict]:
    """Every invoice entry (one order can invoice several times) raised against this distributor order."""
    return [
        e
        for e in indexed
        if str((e.get("attributes") or {}).get("website_order_number")) == str(distributor_order_number)
    ]


def _t14_stored_invoice_entries(
    po: src_models.PurchaseOrder, pdo: src_models.PurchaseOrderDistributorOrder
) -> typing.List[typing.Dict]:
    """Invoice entries already stored for this distributor order (persisted by earlier runs and by this one). Invoices
    are final facts, so building the evidence from the stored rows lets it accumulate across the bounded windows."""
    rows = src_models.PurchaseOrderInvoice.objects.filter(
        purchase_order=po, website_order_number=str(pdo.distributor_order_number)
    ).order_by("invoice_date", "id")
    return [r.raw_response for r in rows if isinstance(r.raw_response, dict) and r.raw_response.get("attributes")]


def _t14_order_id_from_invoices(invoice_entries: typing.Sequence[typing.Dict]) -> typing.Optional[str]:
    """Turn 14's own order id (what GET /v1/orders/{id} takes), from the invoice's ``relationships``."""
    for entry in invoice_entries:
        for rel in (entry.get("attributes") or {}).get("relationships") or []:
            order_rel = rel.get("order") if isinstance(rel, dict) else None
            if order_rel and order_rel.get("order_id") is not None:
                return str(order_rel["order_id"])
    return None


def _t14_write_po(
    po: src_models.PurchaseOrder,
    order_entries: typing.Dict[int, typing.Dict],
    fresh_invoices: typing.Dict[int, typing.List[typing.Dict]],
    detail_pdo_ids: typing.Set[int],
    now: datetime.datetime,
) -> typing.Optional[order_tracking.ApplyResult]:
    """Persist the invoices fetched for this PO, build one status per distributor order (open entry + invoices, see
    turn_14_adapter.build_distributor_order_status), save the Turn 14 identifiers and raw entry on each distributor
    order and hand everything to the writer. ``order_entries`` is keyed by pdo id (an entry fetched this run);
    ``detail_pdo_ids`` are the pdos whose one-time detail lookup was done now."""
    statuses: typing.List[order_base.DistributorOrderStatus] = []
    for pdo in po.distributor_orders.all():
        for invoice in fresh_invoices.get(pdo.id, []):
            _persist_turn14_invoice(po, invoice.get("attributes") or {})
        stored = _t14_stored_invoice_entries(po, pdo)
        entry = order_entries.get(pdo.id)
        if entry is None and pdo.detail_fetched_at is not None and isinstance(pdo.raw_response, dict):
            # A closed order found by an earlier one-time lookup is no longer in the open-orders list: keep its lines.
            previous = pdo.raw_response
            closed = turn_14_adapter.translate_order_status((previous.get("attributes") or {}).get("status"))
            if previous.get("type") == "Order" and closed is src_enums.DistributorOrderRawStatus.CLOSED:
                entry = previous
        status = turn_14_adapter.build_distributor_order_status(pdo.distributor_order_number, entry, stored)
        if status is None:
            continue
        update_fields = ["raw_response", "updated_at"]
        stored_raw = pdo.raw_response if isinstance(pdo.raw_response, dict) else {}
        previous_attempts = stored_raw.get(order_tracking.LOOKUP_ATTEMPTS_KEY)
        pdo.raw_response = status.raw_response
        if previous_attempts and isinstance(pdo.raw_response, dict):
            pdo.raw_response = {**pdo.raw_response, order_tracking.LOOKUP_ATTEMPTS_KEY: previous_attempts}
        reference = _t14_reference(pdo)
        if reference and not pdo.po_number:
            pdo.po_number = reference
            update_fields.append("po_number")
        internal = ((entry or {}).get("attributes") or {}).get("order_number") or _t14_order_id_from_invoices(stored)
        if internal and pdo.distributor_internal_order_number != str(internal):
            pdo.distributor_internal_order_number = str(internal)
            update_fields.append("distributor_internal_order_number")
        if pdo.id in detail_pdo_ids:
            pdo.detail_fetched_at = now
            update_fields.append("detail_fetched_at")
        pdo.save(update_fields=update_fields)
        statuses.append(status)
    if not statuses:
        return None
    return order_tracking.apply_distributor_status(po, statuses, None, now, provider_kind=_K.TURN_14.value)


def _tracked_turn14_orders_for_company(
    company_provider: src_models.CompanyProviders,
    pos: typing.List[src_models.PurchaseOrder],
    now: datetime.datetime,
) -> Turn14Run:
    run = Turn14Run()
    adapter = order_registry.get_adapter(company_provider)
    if adapter is None or not isinstance(adapter, turn_14_adapter.Turn14OrderAdapter):
        logger.info(
            "{} No Turn14 order adapter for company_provider_id={}; skipping {} PO(s).".format(
                _LOG_PREFIX, company_provider.id, len(pos)
            )
        )
        run.no_adapter = True
        return run

    usage = turn14_rate_limit.shared_hour_usage(adapter.credential_identity)
    if usage > turn14_rate_limit.TRACKING_COURTESY_SKIP_HOUR_USAGE:
        logger.info(
            "{} company_provider_id={}: shared t14:get hour usage {} is above {}; skipping tracking this run.".format(
                _LOG_PREFIX, company_provider.id, usage, turn14_rate_limit.TRACKING_COURTESY_SKIP_HOUR_USAGE
            )
        )
        run.courtesy_skipped = True
        return run

    reconcile_pos = [
        po
        for po in pos
        if not (
            (po.submitted_at and (now - po.submitted_at) <= _FREQUENT_CHECK_WINDOW)
            or po.distributor_status_checked_at is None
        )
    ]
    orders_index: typing.Dict[str, typing.List[typing.Dict]] = {}
    invoices_index: typing.Dict[str, typing.List[typing.Dict]] = {}
    end = now.date().isoformat()

    if not reconcile_pos:
        # Fresh or never-checked POs only: page 1 of both over a narrow recent window.
        start = (now - datetime.timedelta(days=_RECENT_ORDERS_LOOKBACK_DAYS)).date().isoformat()
        run.orders_start = run.invoices_start = start
        _index_by_po_reference(adapter.get_orders(start_date=start, end_date=end, page=1, track=True), orders_index)
        run.orders_pages = 1
        _index_by_po_reference(
            adapter.get_invoices_bulk(start_date=start, end_date=end, page=1, track=True), invoices_index
        )
        run.invoice_pages = 1
    else:
        oldest = min(
            (po.submitted_at for po in pos if po.submitted_at),
            default=now - datetime.timedelta(days=_RECONCILE_ORDERS_LOOKBACK_DAYS),
        )
        run.orders_start = oldest.date().isoformat()
        for data in _fetch_all_pages(
            lambda page: adapter.get_orders(start_date=run.orders_start, end_date=end, page=page, track=True)
        ):
            _index_by_po_reference(data, orders_index)
            run.orders_pages += 1
        invoices_from = max(
            oldest.date() - _T14_INVOICE_WINDOW_MARGIN, now.date() - datetime.timedelta(days=T14_INVOICE_MAX_DAYS)
        )
        run.invoices_start = invoices_from.isoformat()
        total_pages = 1
        while run.invoice_pages < min(total_pages, T14_INVOICE_MAX_PAGES):
            data = adapter.get_invoices_bulk(
                start_date=run.invoices_start, end_date=end, page=run.invoice_pages + 1, track=True
            )
            _index_by_po_reference(data, invoices_index)
            run.invoice_pages += 1
            total_pages = (data.get("meta") or {}).get("total_pages", 1) or 1
        run.invoices_truncated = total_pages > run.invoice_pages
    logger.info(
        "{} company_provider_id={}: orders since {} -> {} page(s), invoices since {} -> {} page(s){}.".format(
            _LOG_PREFIX,
            company_provider.id,
            run.orders_start,
            run.orders_pages,
            run.invoices_start,
            run.invoice_pages,
            " (truncated at the page cap)" if run.invoices_truncated else "",
        )
    )

    # Match every distributor order to its open entry and the invoices fetched for it.
    order_entries: typing.Dict[int, typing.Dict[int, typing.Dict]] = {}
    fresh_invoices: typing.Dict[int, typing.Dict[int, typing.List[typing.Dict]]] = {}
    candidates: typing.List[typing.Tuple[datetime.datetime, src_models.PurchaseOrder, typing.Any, str]] = []
    for po in pos:
        for pdo in po.distributor_orders.all():
            reference = _t14_reference(pdo)
            if not reference:
                logger.warning(
                    "{} No po_number/purchase_order_number for PurchaseOrderDistributorOrder id={}; skipping.".format(
                        _LOG_PREFIX, pdo.id
                    )
                )
                continue
            entry = _find_by_website_order_number(orders_index.get(str(reference), []), pdo.distributor_order_number)
            invoices = _t14_invoice_entries_for(invoices_index.get(str(reference), []), pdo.distributor_order_number)
            if entry is not None:
                order_entries.setdefault(po.id, {})[pdo.id] = entry
            if invoices:
                fresh_invoices.setdefault(po.id, {})[pdo.id] = invoices
            if entry is None and pdo.detail_fetched_at is None:
                known = invoices or _t14_stored_invoice_entries(po, pdo)
                order_id = _t14_order_id_from_invoices(known) or pdo.distributor_internal_order_number
                if known and order_id:
                    candidates.append((po.submitted_at or datetime.datetime.min, po, pdo, str(order_id)))

    # One-time lookups for orders known only from an invoice: at most T14_LOOKUPS_PER_RUN, newest PO first. They run
    # before any write, so no row is locked across a network call.
    detail_pdo_ids: typing.Dict[int, typing.Set[int]] = {}
    candidates.sort(key=lambda c: c[0], reverse=True)
    for _, po, pdo, order_id in candidates[:T14_LOOKUPS_PER_RUN]:
        run.lookups += 1
        try:
            detail = adapter.get_order_detail(order_id, track=True)
        except rate_limit.RateBudgetExhausted:
            logger.warning(
                "{} Turn14 lookup budget spent for company_provider_id={}.".format(_LOG_PREFIX, company_provider.id)
            )
            run.rate_limited = True
            break
        except Exception as error:
            # Tried again next run, at most 3 times in all (once when Turn 14 refuses it): then it is marked done.
            logger.exception("{} Order lookup failed for order id {} (pdo {}).".format(_LOG_PREFIX, order_id, pdo.id))
            pdo.raw_response, final = order_tracking.record_lookup_failure(pdo.raw_response, error)
            fields = ["raw_response", "updated_at"]
            if final:
                pdo.detail_fetched_at = now
                fields.append("detail_fetched_at")
            pdo.save(update_fields=fields)
            continue
        detail_pdo_ids.setdefault(po.id, set()).add(pdo.id)
        if detail is not None:
            order_entries.setdefault(po.id, {})[pdo.id] = detail

    for po in pos:
        try:
            result = _t14_write_po(
                po, order_entries.get(po.id, {}), fresh_invoices.get(po.id, {}), detail_pdo_ids.get(po.id, set()), now
            )
        except Exception:
            logger.exception("{} Writing Turn14 data failed for purchase_order_id={}.".format(_LOG_PREFIX, po.id))
            run.failed_po_ids.add(po.id)
            continue
        if result is not None:
            run.resolved += 1 if result.resolved else 0
            run.unmatched_distributor_lines += result.unmatched_distributor_lines
    return run


def _refresh_tracked_turn14_po(po: src_models.PurchaseOrder) -> RefreshOutcome:
    """On-demand refresh of one Turn 14 PO (the Refresh button): one orders/po/{ref} call per distinct reference
    (usually one), then the same builder and writer as the bulk run. Stored invoices still count; no invoice call."""
    adapter = order_registry.get_adapter(po.company_provider)
    if not isinstance(adapter, turn_14_adapter.Turn14OrderAdapter):
        raise RuntimeError("No Turn14 order adapter for purchase_order_id={}.".format(po.id))
    pdos = list(po.distributor_orders.all())
    by_reference: typing.Dict[str, typing.List[typing.Dict]] = {}
    calls = 0
    for pdo in pdos:
        reference = _t14_reference(pdo)
        if reference and str(reference) not in by_reference:
            response = adapter.get_orders_by_reference(reference, track=True)
            calls += 1
            entries = response.get("data", [])
            by_reference[str(reference)] = [entries] if isinstance(entries, dict) else list(entries or [])
    order_entries: typing.Dict[int, typing.Dict] = {}
    for pdo in pdos:
        reference = _t14_reference(pdo)
        entry = _find_by_website_order_number(by_reference.get(str(reference), []), pdo.distributor_order_number)
        if entry is not None:
            order_entries[pdo.id] = entry
    result = _t14_write_po(po, order_entries, {}, set(), timezone.now())
    return RefreshOutcome(calls=calls, apply_result=result)


def _refresh_tracked_turn14_connection(
    company_provider: src_models.CompanyProviders,
    pos: typing.List[src_models.PurchaseOrder],
    now: datetime.datetime,
    summary: typing.Dict[str, typing.Any],
) -> None:
    """One Turn 14 credential: bulk reads through the writer (see _tracked_turn14_orders_for_company). A spent budget
    stops the credential (its POs stay due and unmarked); a courtesy skip leaves them due too; a failing PO is backed
    off on its own; every other PO of the credential is marked checked."""
    for key in ("t14_track_calls", "orders_pages", "invoice_pages", "lookups"):
        summary.setdefault(key, 0)
    try:
        run = _tracked_turn14_orders_for_company(company_provider, pos, now)
    except rate_limit.RateBudgetExhausted:
        logger.warning("{} Turn14 budget spent for company_provider_id={}.".format(_LOG_PREFIX, company_provider.id))
        summary["rate_limited"] = True
        return
    except Exception:
        logger.exception(
            "{} Turn14 refresh failed for company_provider_id={}.".format(_LOG_PREFIX, company_provider.id)
        )
        for po in pos:
            _mark_failure(po, now)
        summary["failed"] += len(pos)
        return
    summary["calls"] += run.calls
    summary["t14_track_calls"] += run.calls
    summary["orders_pages"] += run.orders_pages
    summary["invoice_pages"] += run.invoice_pages
    summary["lookups"] += run.lookups
    summary["invoices_truncated"] = summary.get("invoices_truncated", False) or run.invoices_truncated
    adapter = order_registry.get_adapter(company_provider)
    if adapter is not None:
        summary.update(_turn14_usage(adapter))
    if run.courtesy_skipped:
        summary["courtesy_skipped"] = True
        return
    if run.rate_limited:
        summary["rate_limited"] = True
    if run.no_adapter:
        for po in pos:
            _mark_success(po, now)
        summary["skipped_unsupported"] += len(pos)
        return
    for po in pos:
        if po.id in run.failed_po_ids:
            _mark_failure(po, now)
            summary["failed"] += 1
        else:
            _mark_success(po, now)
            summary["checked"] += 1
    summary["resolved"] += run.resolved


def refresh_tracked_purchase_order_now(po: src_models.PurchaseOrder) -> str:
    """On-demand refresh of one PO of a company with order tracking (the Refresh button), through the same per-PO
    handlers and writer as the sweep. Returns "refreshed", "rate_limited" or "failed". The PO is marked checked only
    on success; a spent budget leaves it untouched (still due for the sweep); another error backs it off like a
    sweep failure."""
    now = timezone.now()
    adapter = order_registry.get_adapter(po.company_provider)
    if isinstance(adapter, turn_14_adapter.Turn14OrderAdapter):
        handler: typing.Optional[typing.Callable[[], RefreshOutcome]] = lambda: _refresh_tracked_turn14_po(po)
    else:
        tracked_handler = _tracked_handler_for(adapter) if adapter is not None else None
        handler = (lambda: tracked_handler(adapter, po)) if tracked_handler is not None else None
    if handler is None:
        logger.info("{} No tracked handler for purchase_order_id={}; nothing to refresh.".format(_LOG_PREFIX, po.id))
        return "failed"
    try:
        handler()
    except rate_limit.RateBudgetExhausted:
        logger.warning("{} Budget spent on demand for purchase_order_id={}.".format(_LOG_PREFIX, po.id))
        return "rate_limited"
    except Exception:
        logger.exception("{} On-demand refresh failed for purchase_order_id={}.".format(_LOG_PREFIX, po.id))
        _mark_failure(po, now)
        return "failed"
    _mark_success(po, now)
    return "refreshed"


def refresh_confirmed_purchase_orders() -> typing.Dict[str, typing.Any]:
    """The 5-minute sweep. Tracked companies (plan includes order_tracking) go through the order tracking path, the
    rest through today's legacy sweep. Each connection is isolated: one failing or rate-limited connection never
    aborts the run. Returns counts and a per-connection summary (stored as the ScheduledTaskExecution message)."""
    now = timezone.now()
    company_ids = set(
        src_models.PurchaseOrder.objects.filter(status__in=_TRACKED_STATUSES)
        .values_list("company_id", flat=True)
        .distinct()
    )
    tracked_ids = _tracked_company_ids(company_ids)

    # --- tracked companies -----------------------------------------------------------------------------------------
    tracked_pos, tracked_skipped = _select_tracked_pos(tracked_ids, now)
    connections: typing.Dict[str, typing.Dict[str, typing.Any]] = {}
    by_connection: typing.Dict[int, typing.List[src_models.PurchaseOrder]] = {}
    for po in tracked_pos:
        by_connection.setdefault(po.company_provider_id, []).append(po)
    for company_provider_id, pos in by_connection.items():
        company_provider = pos[0].company_provider
        name = "{}:{}".format(company_provider.provider.kind_name, company_provider_id)
        summary = connections.setdefault(name, _connection_summary())
        try:
            if company_provider.provider.kind == _K.TURN_14.value:
                _refresh_tracked_turn14_connection(company_provider, pos, now, summary)
            else:
                _refresh_tracked_connection(company_provider, pos, now, summary)
        except Exception:
            logger.exception("{} Tracked refresh failed for connection {}.".format(_LOG_PREFIX, name))
            summary["failed"] += len(pos)

    # --- untracked companies: today's code path -------------------------------------------------------------------
    legacy_qs = (
        src_models.PurchaseOrder.objects.filter(status=src_enums.PurchaseOrderStatus.CONFIRMED.value)
        .exclude(company_id__in=tracked_ids)
        .select_related("company_provider__provider", "company_provider__company")
        .prefetch_related("distributor_orders")
    )
    legacy = _legacy_refresh_confirmed_purchase_orders(legacy_qs, now)

    tracked_checked = sum(c["checked"] for c in connections.values())
    logger.info(
        "{} Tracked: checked {}, skipped {}. Legacy: checked {}, skipped {}.".format(
            _LOG_PREFIX, tracked_checked, tracked_skipped, legacy["checked"], legacy["skipped"]
        )
    )
    return {
        "checked": tracked_checked + legacy["checked"],
        "skipped": tracked_skipped + legacy["skipped"],
        "tracked_checked": tracked_checked,
        "tracked_failed": sum(c["failed"] for c in connections.values()),
        "tracked_resolved": sum(c["resolved"] for c in connections.values()),
        "legacy_checked": legacy["checked"],
        "legacy_failed_connections": legacy["failed_connections"],
        "connections": connections,
    }
