"""
sync_external_orders -- discovers distributor-placed ("external") orders we did NOT place
through this app, by polling each capable distributor's own order-history API (see
``src.integrations.orders.history_registry``), de-duplicating against orders we DID place, and
upserting the rest into ``ExternalPurchaseOrder``. See docs/tasks/external-orders/research-be.md
for the full design (Dedup, Incremental polling, Adapters sections) -- this module implements
that plan; read it before changing anything here.

READ-ONLY against every distributor API -- no adapter/client write method is ever called from
this module, only ``OrderHistoryReader.list_orders``/``list_current_orders``/``enrich_new_order``.

Safe to run repeatedly: ``ExternalPurchaseOrder``'s
``unique_together = ["company_provider", "distributor_order_number"]`` makes every write here an
``update_or_create``, so running this command three times in a row creates nothing new on the
2nd/3rd run -- see ``_apply_results``.
"""
import datetime
import decimal
import json
import logging
import typing

from django.db.models import F, Q
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import spaces as spaces_services
from src.integrations.orders import history, history_registry
from src.integrations.orders import turn_14 as turn_14_orders
from src.integrations.services import order_tracking

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[EXTERNAL-ORDER-SYNC]"

# Narrower than confirmed_purchase_order_sync.py's own lookback constants
# (_RECENT_ORDERS_LOOKBACK_DAYS=7, _RECONCILE_ORDERS_LOOKBACK_DAYS=90) -- this job runs "a few
# times a day" per the brief, so the gap between runs is hours, not a day. 3 days still
# comfortably covers a backdated order or a status flip that lands a day or two after the order
# date.
OVERLAP_DAYS = 3
# First-ever run for an account (no watermark row yet) with no --since given. Three months, so a
# connection that has just been set up arrives with real history behind it rather than a near-empty
# screen. Every later run is bounded by the watermark instead, so this cost is paid once.
DEFAULT_BACKFILL_DAYS = 90
# GET /tracking/date has no documented pagination and a hard 1000-row cap -- a window that
# could plausibly return more than that must be split BEFORE calling, not detected after (see
# research-be.md's "Premier's 1000-row cap").
PREMIER_MAX_WINDOW_DAYS = 14
# GetOrderHistory refuses a range wider than 120 days outright ("BadDate"), and its own SDK warns
# that "a date range greater than 30 days may cause the function to timeout". 30 keeps every call
# inside the range the vendor says is safe, so a 90-day backfill costs three calls instead of
# risking one that dies and takes the whole backfill with it.
KEYSTONE_MAX_WINDOW_DAYS = 30
# The only observable signal /tracking/date gives that a window may have been truncated.
_PREMIER_TRUNCATION_ROW_COUNT = 1000


def _normalize_order_number(value: typing.Optional[str]) -> str:
    """
    Strips Premier's "SO-" prefix (see contract.md's "Premier prefix mismatch is real") -- a
    no-op for every other distributor's own order-number format. Shared here (rather than only
    inside the Premier reader) because dedup (``_match_our_order_account_id``) must normalize
    the SAME way before comparing against
    ``PurchaseOrderDistributorOrder.distributor_order_number``.
    """
    value = (value or "").strip()
    if value.upper().startswith("SO-"):
        return value[3:]
    return value


def _match_our_order_account_id(
    company_provider_id: int,
    distributor_order_number: str,
    customer_po_number: typing.Optional[str],
) -> typing.Tuple[bool, typing.Optional[int]]:
    """
    (matched, order_account_id) -- order_account_id is the account the matching
    PurchaseOrder/PurchaseOrderDistributorOrder was actually submitted through (None means the
    connection's implicit default, same meaning as PurchaseOrder.order_account itself carries).
    Checked by two independent identifiers, in priority order (see research-be.md's Dedup
    section):

      1. distributor_order_number (normalized) against
         PurchaseOrderDistributorOrder.distributor_order_number.
      2. customer_po_number against PurchaseOrderDistributorOrder.po_number (the value actually
         submitted) AND PurchaseOrder.po_number/po_name directly (covers a PO that submitted
         seconds ago and has no PurchaseOrderDistributorOrder row yet).

    Neither identifier present at all (shouldn't happen for any of the four distributors per
    their documented shapes, but defensively) returns (False, None) -- an order we can't
    identify as ours is not safe to assume is ours.
    """
    normalized = _normalize_order_number(distributor_order_number)
    pdo = None
    if normalized:
        pdo = (
            src_models.PurchaseOrderDistributorOrder.objects.filter(
                purchase_order__company_provider_id=company_provider_id,
                distributor_order_number=normalized,
            )
            .select_related("purchase_order")
            .first()
        )
    if pdo is None and customer_po_number:
        pdo = (
            src_models.PurchaseOrderDistributorOrder.objects.filter(
                purchase_order__company_provider_id=company_provider_id,
                po_number=customer_po_number,
            )
            .select_related("purchase_order")
            .first()
        )
    if pdo is not None:
        return True, pdo.purchase_order.order_account_id

    if customer_po_number:
        po = (
            src_models.PurchaseOrder.objects.filter(company_provider_id=company_provider_id)
            .filter(Q(po_number=customer_po_number) | Q(po_name=customer_po_number))
            .first()
        )
        if po is not None:
            return True, po.order_account_id
        po = _match_prefixed_purchase_order(company_provider_id, customer_po_number)
        if po is not None:
            return True, po.order_account_id

    return False, None


def _match_prefixed_purchase_order(
    company_provider_id: int, customer_po_number: str
) -> typing.Optional[src_models.PurchaseOrder]:
    """The PO of this connection that was sent as ``customer_po_number`` with its space's prefix in front
    (base.resolve_po_number), for an order whose distributor-order row was never recorded. The value must start
    with a prefix of this connection's customer company; the rest is then matched against po_name / po_number of a PO
    with that po_prefix. Nothing is stripped anywhere else."""
    value = customer_po_number.strip()
    company_provider = src_models.CompanyProviders.objects.select_related("company").get(id=company_provider_id)
    prefixes = (
        # The customer company's spaces: a feed tenant's own connection has the real company's prefixes.
        src_models.Space.objects.filter(company_id=company_provider.company.customer_company.id)
        .exclude(prefix__isnull=True)
        .exclude(prefix="")
        .values_list("prefix", flat=True)
    )
    for prefix in prefixes:
        if not value.upper().startswith(prefix.upper()) or len(value) == len(prefix):
            continue
        rest = value[len(prefix) :]
        po = (
            src_models.PurchaseOrder.objects.filter(company_provider_id=company_provider_id, po_prefix__iexact=prefix)
            .filter(Q(po_name=rest) | Q(po_number=rest))
            .first()
        )
        if po is not None:
            return po
    return None


def _is_ours(
    company_provider_id: int,
    order_account: src_models.CompanyProviderOrderAccount,
    distributor_order_number: str,
    customer_po_number: typing.Optional[str],
) -> bool:
    """
    True if this incoming row is an order WE placed through the app. See
    ``_match_our_order_account_id`` for the two-identifier matching priority this follows.

    A match anywhere on the SAME ``company_provider`` counts as ours, whichever of that
    connection's accounts the PurchaseOrder was submitted through. ``_match_our_order_account_id``
    is already scoped to company_provider_id, so a match is never cross-distributor; within one
    connection the accounts are just credential sets, and a distributor hands the same customer's
    order history to all of them.

    This used to additionally require the matched account to BE the account being polled, on the
    reasoning that a visible duplicate beats silently losing a genuine external order. Trident's
    real data says otherwise: 21 of its own Keystone orders were classed external purely because
    the PO was submitted through the TRU account and rediscovered through the Trident one (or the
    reverse) -- both see the same history. Every single cross-account match was ours; none was a
    genuine external order.

    The coincidence that reasoning feared cannot really happen here either, because the identifier
    being matched is a PO number WE generated and sent at order placement. An order someone put in
    by phone or on the distributor's own site carries whatever reference the rep typed, not one of
    our numbers. The one genuinely risky case -- the same PO number reused against a DIFFERENT
    distributor -- is already excluded by the company_provider scoping.
    """
    matched, matched_order_account_id = _match_our_order_account_id(
        company_provider_id, distributor_order_number, customer_po_number
    )
    if not matched:
        return False
    if matched_order_account_id is not None and matched_order_account_id != order_account.id:
        logger.info(
            "{} distributor_order_number={} matched a PurchaseOrder submitted through "
            "order_account_id={} while polling order_account_id={} on the same connection "
            "(company_provider_id={}); suppressing as ours -- the accounts share one order "
            "history.".format(
                _LOG_PREFIX,
                distributor_order_number,
                matched_order_account_id,
                order_account.id,
                company_provider_id,
            )
        )
    return True


def _self_heal_existing_rows(
    company_provider_id: int,
    order_account: src_models.CompanyProviderOrderAccount,
    results: typing.List[history.ExternalOrderResult],
) -> int:
    """
    Re-checks every ExternalPurchaseOrder row already stored for this account against this
    poll's own freshly-fetched result set, deleting any that NOW match one of our own orders --
    see research-be.md's "Self-healing re-check (race with our own submission)": a customer's
    own order can transiently look external if it's polled before
    confirmed_purchase_order_sync has had a chance to backfill the real distributor order number
    onto our own row. No extra query -- this window's rows are already in memory. Not applied
    for Meyer (handled entirely by the "API Order" flag at ingestion time, with no PO-matching
    inference to ever need correcting).
    """
    normalized_numbers = {_normalize_order_number(r.distributor_order_number) for r in results}
    normalized_numbers.discard("")
    po_numbers = {r.customer_po_number for r in results if r.customer_po_number}
    if not normalized_numbers and not po_numbers:
        return 0

    query = Q(distributor_order_number__in=normalized_numbers) if normalized_numbers else Q(pk__in=[])
    if po_numbers:
        query |= Q(customer_po_number__in=po_numbers)
    # Connection-scoped, matching the row identity: a row discovered through a sibling
    # account is the same order and must be re-checked too.
    candidates = src_models.ExternalPurchaseOrder.objects.filter(company_provider_id=company_provider_id).filter(query)

    healed = 0
    for row in candidates:
        if _is_ours(company_provider_id, order_account, row.distributor_order_number, row.customer_po_number):
            logger.info(
                "{} Self-healing: ExternalPurchaseOrder id={} now matches one of our own orders; "
                "deleting.".format(_LOG_PREFIX, row.id)
            )
            row.delete()
            healed += 1
    return healed


def _window_for_account(
    watermark: typing.Optional[src_models.ExternalOrderSyncWatermark],
    since: typing.Optional[datetime.date],
    now: datetime.datetime,
) -> typing.Tuple[datetime.date, datetime.date]:
    end = now.date()
    if watermark is not None and watermark.last_synced_through is not None:
        start = (watermark.last_synced_through - datetime.timedelta(days=OVERLAP_DAYS)).date()
    elif since is not None:
        start = since
    else:
        start = (now - datetime.timedelta(days=DEFAULT_BACKFILL_DAYS)).date()
    return start, end


def _chunk_windows(
    start: datetime.date, end: datetime.date, max_days: int
) -> typing.List[typing.Tuple[datetime.date, datetime.date]]:
    """Splits [start, end] into sub-windows no wider than ``max_days``, for the distributors
    whose own API caps how much one call may ask for -- see PREMIER_MAX_WINDOW_DAYS and
    KEYSTONE_MAX_WINDOW_DAYS for why each has the limit it does."""
    if start > end:
        return []
    windows = []
    window_start = start
    step = datetime.timedelta(days=max_days)
    while window_start <= end:
        window_end = min(window_start + step - datetime.timedelta(days=1), end)
        windows.append((window_start, window_end))
        window_start = window_end + datetime.timedelta(days=1)
    return windows


def _collect_results(
    reader: history.OrderHistoryReader,
    company_provider: src_models.CompanyProviders,
    start: datetime.date,
    end: datetime.date,
) -> typing.List[history.ExternalOrderResult]:
    kind = company_provider.provider.kind
    results: typing.List[history.ExternalOrderResult] = []

    if kind == src_enums.BrandProviderKind.MEYER.value:
        # SalesCurrent takes no date parameter at all -- always a full re-fetch of every
        # currently-open order, every run, unconditionally (see research-be.md's "Meyer is a
        # genuine special case"). SalesHistory (list_orders) is the only call the watermark
        # window actually bounds.
        results.extend(reader.list_current_orders())
        results.extend(reader.list_orders(start, end))
    elif kind == src_enums.BrandProviderKind.PREMIER_PERFORMANCE.value:
        for window_start, window_end in _chunk_windows(start, end, PREMIER_MAX_WINDOW_DAYS):
            window_results = reader.list_orders(window_start, window_end)
            if len(window_results) >= _PREMIER_TRUNCATION_ROW_COUNT:
                logger.warning(
                    "{} Premier /tracking/date returned {} rows for window {}..{} -- possible "
                    "truncation at the documented 1000-row cap.".format(
                        _LOG_PREFIX, len(window_results), window_start, window_end
                    )
                )
            results.extend(window_results)
    elif kind == src_enums.BrandProviderKind.KEYSTONE.value:
        # Walked in <=30-day steps so a 90-day first backfill cannot trip GetOrderHistory's
        # documented timeout. A window that fails is logged and skipped rather than aborting the
        # account: losing one month of a backfill beats losing all three, and the next run's
        # watermark still covers the gap.
        for window_start, window_end in _chunk_windows(start, end, KEYSTONE_MAX_WINDOW_DAYS):
            try:
                results.extend(reader.list_orders(window_start, window_end))
            except Exception:
                logger.exception(
                    "{} Keystone get_order_history failed for window {}..{} (company_provider_id={}); "
                    "skipping this window and continuing.".format(
                        _LOG_PREFIX, window_start, window_end, company_provider.id
                    )
                )
    else:
        results.extend(reader.list_orders(start, end))

    return results


def _clip(value: typing.Any, max_length: int) -> typing.Any:
    """
    Fit a distributor-supplied string into its column. Keystone's order statuses run to ~90
    characters ("PACKAGE - Label for 3rd party carrier printed and placed on the box ...") against
    a 64-character column, and one over-long value used to raise a DataError that aborted the whole
    sync run. The full, unclipped text is still kept in raw_response.
    """
    if isinstance(value, str) and len(value) > max_length:
        return value[:max_length]
    return value


def _result_to_defaults(
    result: history.ExternalOrderResult,
    company_provider: src_models.CompanyProviders,
    origin_signal: "src_enums.ExternalOrderOriginSignal",
) -> typing.Dict:
    ship_to = result.ship_to or {}
    return {
        # The customer: the parent for a feed tenant's connection (ADR 0002), so the order shows up for the shop.
        "company": company_provider.company.customer_company,
        "company_provider": company_provider,
        "customer_po_number": _clip(result.customer_po_number or None, 128),
        "origin_signal": origin_signal.value,
        "origin_signal_name": origin_signal.name,
        "distributor_status": _clip(result.status, 64),
        "order_date": result.order_date,
        "ship_to_name": _clip(ship_to.get("name"), 255),
        "ship_to_address1": _clip(ship_to.get("address1"), 255),
        "ship_to_address2": _clip(ship_to.get("address2"), 255),
        "ship_to_city": _clip(ship_to.get("city"), 128),
        "ship_to_state": _clip(ship_to.get("state"), 64),
        "ship_to_postal_code": _clip(ship_to.get("postal_code"), 32),
        "ship_to_country": _clip(ship_to.get("country"), 64),
        "ship_to_phone": _clip(ship_to.get("phone"), 32),
        "subtotal": result.subtotal,
        "freight": result.freight,
        "total": result.total,
        "line_items": result.line_items or [],
        "distributor_invoice_numbers": result.distributor_invoice_numbers or [],
        "tracking": result.tracking or [],
        "ship_method_code": _clip(result.ship_method_code, 16),
        "ship_method": _clip(result.ship_method, 64),
        "status_history": result.status_history or [],
        "estimated_delivery_date": result.estimated_delivery_date,
        "order_date_source": result.order_date_source,
        "raw_response": result.raw_response,
    }


# Fields where a later result that has nothing for them (a plain listing of an already enriched order) keeps the stored
# value; a non-null new value wins.
_KEEP_WHEN_MISSING = (
    "customer_po_number",
    "order_date",
    "ship_to_name",
    "ship_to_address1",
    "ship_to_address2",
    "ship_to_city",
    "ship_to_state",
    "ship_to_postal_code",
    "ship_to_country",
    "ship_to_phone",
    "ship_method_code",
    "ship_method",
    "estimated_delivery_date",
)
_MONEY_FIELDS = ("subtotal", "freight", "total")
# The distributor's own status words ranked so a later, plainer listing cannot downgrade them (Delivered stays).
# A status outside this table is taken as reported.
_STATUS_RANK = {"open": 1, "invoiced": 2, "closed": 2, "delivered": 3, "cancelled": 4, "canceled": 4}


def _merge_invoices(
    stored: typing.Optional[typing.List[typing.Dict]], incoming: typing.List[typing.Dict]
) -> typing.List[typing.Dict]:
    """Union by invoice number, stored order first; a re-fetched invoice replaces its entry field by field, keeping a
    stored value where the new one has none."""
    merged: typing.Dict[str, typing.Dict] = {}
    for entry in list(stored or []) + list(incoming or []):
        number = str(entry.get("invoice_number") or "").strip()
        if not number:
            continue
        previous = merged.get(number, {})
        merged[number] = {**previous, **{k: v for k, v in entry.items() if v not in (None, [])}}
    return list(merged.values())


def _union_by(
    stored: typing.Optional[typing.List[typing.Any]], incoming: typing.List[typing.Any], key: typing.Callable
) -> typing.List[typing.Any]:
    seen = set()
    merged = []
    for item in list(stored or []) + list(incoming or []):
        k = key(item)
        if k in seen:
            continue
        seen.add(k)
        merged.append(item)
    return merged


def _union_raw_invoices(stored: typing.List[typing.Any], incoming: typing.List[typing.Any]) -> typing.List[typing.Any]:
    """Raw invoice entries of both polls. Turn 14 entries are one per invoice number (the latest copy wins, so a
    re-listed invoice with a changed amount_due is not counted twice); other entries are unioned as whole documents."""
    entries = [e for e in list(stored) + list(incoming) if isinstance(e, dict)]
    if any(isinstance(e.get("attributes"), dict) and e["attributes"].get("invoice_number") for e in entries):
        return turn_14_orders.dedupe_invoice_entries(entries)
    return _union_by(stored, incoming, lambda i: json.dumps(i, sort_keys=True))


def _number(value: typing.Any) -> float:
    """A stored invoice amount as a number: invoices stored before the Turn 14 reader converted prices hold strings."""
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _lines_from_invoices(
    invoices: typing.List[typing.Dict], warehouse_names: typing.Dict[typing.Any, typing.Any]
) -> typing.List[typing.Dict]:
    """One line per (part, warehouse), quantities and amounts summed across every invoice."""
    lines: typing.Dict[typing.Tuple, typing.Dict] = {}
    for invoice in invoices:
        for line in invoice.get("line_items") or []:
            key = (line.get("part_number"), line.get("warehouse_code"))
            row = lines.get(key)
            if row is None:
                row = lines[key] = {
                    "part_number": line.get("part_number"),
                    "description": line.get("description"),
                    "quantity": 0,
                    "unit_price": None if line.get("unit_price") is None else _number(line.get("unit_price")),
                    "line_total": 0,
                    "warehouse_code": line.get("warehouse_code"),
                    "warehouse_name": warehouse_names.get(line.get("warehouse_code")),
                }
            row["quantity"] += line.get("quantity") or 0
            row["line_total"] = round(row["line_total"] + _number(line.get("total_price")), 2)
            row["description"] = row["description"] or line.get("description")
    return list(lines.values())


def _merge_with_existing(
    existing: src_models.ExternalPurchaseOrder,
    defaults: typing.Dict,
    result: history.ExternalOrderResult,
    is_meyer: bool,
) -> typing.Dict:
    """What an update of an already stored order writes (AC-5). The plain listing of an order never carries what the
    one-time enrichment, an earlier window or an earlier result added, so nothing here is replaced by a missing value:

    - scalars keep the stored value when the new one is null; the status never goes down (``_STATUS_RANK``);
    - tracking, status history, invoice numbers and ``invoices`` are unions (invoices by invoice number);
    - lines and money of an order built from invoices are rebuilt from every merged invoice when the stored ones hold
      an invoice the current window lacks; other lines are kept when the new set is empty or has no prices;
    - Meyer keeps its enriched money (its listing total is only the sum of its lines);
    - ``raw_response`` keeps the stored keys the new one lacks (``sales_order_detail``, ``order``).
    """
    merged = dict(defaults)
    for name in _KEEP_WHEN_MISSING:
        if merged.get(name) is None:
            merged[name] = getattr(existing, name)

    stored_rank = _STATUS_RANK.get((existing.distributor_status or "").strip().lower())
    new_rank = _STATUS_RANK.get((merged.get("distributor_status") or "").strip().lower())
    if merged.get("distributor_status") is None or (stored_rank and new_rank and new_rank < stored_rank):
        merged["distributor_status"] = existing.distributor_status

    keep_money = is_meyer and bool(existing.distributor_invoice_numbers) and not result.distributor_invoice_numbers
    for name in _MONEY_FIELDS:
        if merged.get(name) is None or keep_money:
            stored_value = getattr(existing, name)
            if stored_value is not None:
                merged[name] = stored_value

    # The placed date, once known, is never replaced by an invoice date (a Turn 14 row first seen through an invoice).
    placed_known = existing.order_date_source == "order" or (
        existing.order_date_source is None
        and result.order_date_source is not None
        and existing.order_date is not None
        and isinstance(existing.raw_response, dict)
        and "attributes" in existing.raw_response
    )
    if placed_known:
        merged["order_date"], merged["order_date_source"] = existing.order_date, "order"
    else:
        merged["order_date_source"] = result.order_date_source or existing.order_date_source

    merged_invoices = _merge_invoices(existing.invoices, result.invoices)
    result_numbers = {e["invoice_number"] for e in result.invoices}
    stored_only = [e for e in merged_invoices if e["invoice_number"] not in result_numbers]
    if stored_only and result.order_date_source != "order" and any(e.get("line_items") for e in result.invoices):
        names = {li.get("warehouse_code"): li.get("warehouse_name") for li in (existing.line_items or [])}
        names.update({li.get("warehouse_code"): li.get("warehouse_name") for li in (result.line_items or [])})
        merged["line_items"] = _lines_from_invoices(merged_invoices, names)
        line_totals = [li["line_total"] for li in merged["line_items"]]
        merged["subtotal"] = decimal.Decimal(str(round(sum(line_totals), 2))) if line_totals else None
        merged["freight"] = decimal.Decimal(str(round(sum(e.get("freight") or 0 for e in merged_invoices), 2))) or None
        merged["total"] = decimal.Decimal(str(round(sum(e.get("total_price") or 0 for e in merged_invoices), 2)))
    else:
        new_lines = merged.get("line_items") or []
        stored_lines = existing.line_items or []
        no_prices = not any(li.get("unit_price") is not None for li in new_lines)
        if not new_lines or (no_prices and any(li.get("unit_price") is not None for li in stored_lines)):
            merged["line_items"] = stored_lines
    merged["invoices"] = merged_invoices or existing.invoices

    merged["tracking"] = _union_by(existing.tracking, merged.get("tracking") or [], lambda t: t.get("tracking_number"))
    merged["status_history"] = sorted(
        _union_by(
            existing.status_history,
            merged.get("status_history") or [],
            lambda h: (h.get("status"), h.get("occurred_at")),
        ),
        key=lambda h: str(h.get("occurred_at") or ""),
    )
    numbers = list(existing.distributor_invoice_numbers or []) + list(merged.get("distributor_invoice_numbers") or [])
    numbers += [e["invoice_number"] for e in merged_invoices]
    merged["distributor_invoice_numbers"] = _union_by(None, numbers, lambda n: n)

    old_raw, new_raw = existing.raw_response, merged.get("raw_response")
    if isinstance(old_raw, dict) and isinstance(new_raw, dict):
        raw = {**old_raw, **new_raw}
        if isinstance(old_raw.get("invoices"), list) and isinstance(new_raw.get("invoices"), list):
            raw["invoices"] = _union_raw_invoices(old_raw["invoices"], new_raw["invoices"])
        merged["raw_response"] = raw
    return merged


def _apply_results(
    company_provider: src_models.CompanyProviders,
    account: src_models.CompanyProviderOrderAccount,
    reader: history.OrderHistoryReader,
    results: typing.List[history.ExternalOrderResult],
    dry_run: bool,
) -> typing.Tuple[int, int, int]:
    discovered = updated = healed = 0
    now = timezone.now()
    kind = company_provider.provider.kind
    evidence_kind = (
        kind if not dry_run and kind in order_tracking.EXTERNAL_TRACKED_KINDS and _tracked(company_provider) else None
    )
    is_meyer = company_provider.provider.kind == src_enums.BrandProviderKind.MEYER.value

    # Collapse to one result per distinct (normalized) order before anything else -- Premier's
    # own window-splitting (_premier_windows) calls list_orders() once per <=14-day sub-window,
    # and a single poll's overall [start, end] can be split into more than one such call; a
    # duplicate occurrence of the same order within ONE run (whatever the cause -- distributor
    # API quirk, or windowing) must never be processed twice in the same pass: the second pass
    # would see `existing` already created by the first, skip enrich_new_order (correctly, per
    # contract.md's "never on every poll"), then overwrite that row with the SECOND
    # occurrence's un-enriched defaults, silently discarding what the first pass just enriched.
    # Last occurrence wins (arbitrary among duplicates -- they're expected to be identical).
    deduped_by_number: typing.Dict[str, history.ExternalOrderResult] = {}
    for result in results:
        key = _normalize_order_number(result.distributor_order_number)
        if key:
            deduped_by_number[key] = result
    results = list(deduped_by_number.values())

    # A flagged company's new orders are sorted into a space; None leaves every new row to save()'s main space.
    # The flag and the spaces belong to the customer company: the parent for a feed tenant's connection.
    sorter = (
        spaces_services.external_order_sorter(company_provider.company.customer_company.id)
        if results and not dry_run
        else None
    )

    # Meyer is excluded deliberately, matching _self_heal_existing_rows' own docstring: its rows
    # are classified by the authoritative "API Order" flag, never by PO-matching inference, so
    # there is nothing for a re-check to correct -- and letting an inference delete a row Meyer
    # itself told us was external would override the authoritative signal with a weaker one.
    if not dry_run and results and not is_meyer:
        healed = _self_heal_existing_rows(company_provider.id, account, results)

    for result in results:
        if is_meyer:
            if result.api_order_flag:
                # "API Order": "Yes" -- WE placed it; it's already in purchase_orders with its
                # own distributor_order_number set by our own submit flow. Skipped
                # unconditionally, regardless of whether it happens to also PO-match -- Meyer's
                # flag is authoritative on its own, no cross-check needed (see research-be.md's
                # Dedup section).
                continue
            origin_signal = src_enums.ExternalOrderOriginSignal.MEYER_API_ORDER_NO
        else:
            if _is_ours(company_provider.id, account, result.distributor_order_number, result.customer_po_number):
                continue
            origin_signal = src_enums.ExternalOrderOriginSignal.NO_MATCH

        normalized_number = _normalize_order_number(result.distributor_order_number)
        if not normalized_number:
            logger.warning(
                "{} Discovered row with no distributor_order_number at all for "
                "company_provider_id={} order_account_id={}; skipping (can't key an upsert on "
                "an empty identifier).".format(_LOG_PREFIX, company_provider.id, account.id)
            )
            continue
        # Normalize up front so every downstream consumer (the enrichment hook below, and the
        # defaults built from it) sees the same stored value -- Premier's enrich_new_order is
        # keyed by this exact field and 404s against the un-normalized "SO-"-prefixed form
        # (confirmed live).
        result.distributor_order_number = normalized_number

        # Looked up by connection, like the upsert below: the same order may have been found by another account.
        existing = src_models.ExternalPurchaseOrder.objects.filter(
            company_provider=company_provider, distributor_order_number=normalized_number
        ).first()

        if existing is None:
            # Only a genuinely NEW external order gets the extra enrichment call (e.g.
            # Premier's follow-up get_sales_order) -- never on a refresh of one already stored,
            # per contract.md's explicit "never on every poll".
            result = reader.enrich_new_order(result)

        if dry_run:
            logger.info(
                "{} [dry-run] Would {} ExternalPurchaseOrder(order_account_id={}, "
                "distributor_order_number={}).".format(
                    _LOG_PREFIX, "create" if existing is None else "update", account.id, normalized_number
                )
            )
            if existing is None:
                discovered += 1
            else:
                updated += 1
            continue

        defaults = _result_to_defaults(result, company_provider, origin_signal)
        # Keyed on the connection, not the account -- Keystone hands both of a company's accounts
        # the same order history, so keying on the account stored every one of its orders twice.
        # The account that found it is still recorded, as a plain attribute.
        defaults["order_account"] = account
        defaults["invoices"] = result.invoices or None
        if existing is not None:
            defaults = _merge_with_existing(existing, defaults, result, is_meyer)
        row, created = src_models.ExternalPurchaseOrder.objects.update_or_create(
            company_provider=company_provider,
            distributor_order_number=normalized_number,
            defaults=defaults,
        )
        if evidence_kind is not None:
            _apply_evidence(row, evidence_kind, now)
        if created and sorter is not None:
            # Set after the upsert, and only while still unset, so a hand Move between two polls is never
            # overwritten. A later poll (an update) never touches the space.
            space_id, reason, matched_prefix = sorter.sort(account, result.customer_po_number)
            src_models.ExternalPurchaseOrder.objects.filter(pk=row.pk, space_reason__isnull=True).update(
                space_id=space_id,
                space_reason=reason.value,
                space_reason_name=reason.name,
                space_reason_prefix=matched_prefix,
            )
        if created:
            discovered += 1
        else:
            updated += 1

    return discovered, updated, healed


# Re-checks of stored, non-terminal Keystone/Meyer/Premier orders younger than this, at most this many per account per
# run (Keystone 1 call each, Meyer 2, Premier 1), charged to the connection's hour cap.
EXTERNAL_RECHECKS_PER_RUN = 20
# 90, not 30: a line that ships weeks late (Keystone 1516781: one part still only picked after 6 weeks) must keep being
# read, or the order freezes on what the distributor said a month ago.
EXTERNAL_RECHECK_MAX_AGE_DAYS = 90
_RECHECK_KINDS = (
    src_enums.BrandProviderKind.KEYSTONE.value,
    src_enums.BrandProviderKind.MEYER.value,
    src_enums.BrandProviderKind.PREMIER_PERFORMANCE.value,
)


def _tracked(company_provider: src_models.CompanyProviders) -> bool:
    from src.api.services import billing

    return billing.has_order_tracking(company_provider.company.customer_company.id)


def _apply_evidence(row: src_models.ExternalPurchaseOrder, kind: int, now: datetime.datetime) -> None:
    """Fulfilment, packages, events and rollup of a tracked company's external order. A failure is logged and never
    stops the sync (the row keeps what the listing wrote)."""
    try:
        order_tracking.apply_external_evidence(row, kind, now)
    except Exception:
        logger.exception("{} Order tracking evidence failed for external order id={}.".format(_LOG_PREFIX, row.id))


def _recheck_external_orders(
    company_provider: src_models.CompanyProviders,
    account: src_models.CompanyProviderOrderAccount,
    reader: typing.Any,
    now: datetime.datetime,
    skip_numbers: typing.Set[str],
) -> int:
    """Asks the distributor again about stored orders the listing did not just refresh (tracked plans; Keystone, Meyer
    and Premier; not resolved; younger than EXTERNAL_RECHECK_MAX_AGE_DAYS). Least recently re-checked first, at most
    EXTERNAL_RECHECKS_PER_RUN per account. Returns the distributor calls made."""
    from src.integrations import rate_limit
    from src.integrations.services import confirmed_purchase_order_sync

    kind = company_provider.provider.kind
    if kind not in _RECHECK_KINDS or not _tracked(company_provider):
        return 0
    cutoff = now - datetime.timedelta(days=EXTERNAL_RECHECK_MAX_AGE_DAYS)
    rows = (
        src_models.ExternalPurchaseOrder.objects.filter(
            company_provider=company_provider, order_account=account, tracking_resolved_at__isnull=True
        )
        .filter(Q(order_date__gte=cutoff.date()) | Q(order_date__isnull=True, discovered_at__gte=cutoff))
        .exclude(distributor_order_number__in=skip_numbers)
        .order_by(F("distributor_rechecked_at").asc(nulls_first=True), "id")[:EXTERNAL_RECHECKS_PER_RUN]
    )
    calls = 0
    for row in rows:
        try:
            confirmed_purchase_order_sync._charge_connection(company_provider, reader.RECHECK_CALLS)
        except rate_limit.RateBudgetExhausted:
            logger.warning(
                "{} Connection cap spent for company_provider_id={}.".format(_LOG_PREFIX, company_provider.id)
            )
            break
        calls += reader.RECHECK_CALLS
        try:
            rechecked = reader.recheck_order(row)
        except Exception:
            logger.exception("{} Re-check failed for external order id={}.".format(_LOG_PREFIX, row.id))
            rechecked = None
        if rechecked is not None:
            defaults = _result_to_defaults(
                rechecked, company_provider, src_enums.ExternalOrderOriginSignal(row.origin_signal)
            )
            defaults["invoices"] = rechecked.invoices or None
            merged = _merge_with_existing(row, defaults, rechecked, kind == src_enums.BrandProviderKind.MEYER.value)
            for name, value in merged.items():
                setattr(row, name, value)
        # Stamped on every attempt so one failing order cannot take the same slot every run.
        row.distributor_rechecked_at = now
        row.save()
        _apply_evidence(row, kind, now)
    return calls


# One-time GET /v1/orders/{id} per Turn 14 row known only from an invoice (tracked plans), newest first, per account per run.
TURN14_LOOKUPS_PER_RUN = 10


def _lookup_turn14_orders(
    company_provider: src_models.CompanyProviders,
    account: src_models.CompanyProviderOrderAccount,
    reader: typing.Any,
    now: datetime.datetime,
) -> int:
    """Looks up the placed order of rows whose date is still the invoice date and merges it in (placed date,
    ``order_date_source="order"``, lines and open quantities from the entry). A row is looked up once: it is marked
    after a call that completed, even with no order in the answer; a failed call is retried next run, at most 3
    times in all (once when Turn 14 refuses it), and only for invoices of the last 60 days. Returns the number of
    calls made."""
    from src.api.services import billing
    from src.integrations import rate_limit
    from src.integrations.orders.history_readers import turn_14 as turn_14_reader

    if not billing.has_order_tracking(company_provider.company.customer_company.id):
        return 0
    rows = src_models.ExternalPurchaseOrder.objects.filter(
        company_provider=company_provider,
        order_account=account,
        order_date_source="invoice",
        distributor_detail_fetched_at__isnull=True,
        order_date__gte=now.date() - datetime.timedelta(days=order_tracking.TRACKING_MAX_AGE_DAYS),
    ).order_by("-order_date", "-id")[:TURN14_LOOKUPS_PER_RUN]
    calls = 0
    for row in rows:
        raw = row.raw_response if isinstance(row.raw_response, dict) else {}
        order_id = turn_14_reader.order_id_from_invoices(raw.get("invoices"))
        if not order_id:
            continue
        calls += 1
        try:
            looked_up = reader.lookup_order(order_id)
        except rate_limit.RateBudgetExhausted:
            logger.warning(
                "{} Turn14 lookup budget spent for company_provider_id={}.".format(_LOG_PREFIX, company_provider.id)
            )
            break
        except Exception as error:
            logger.exception("{} Order lookup failed for order id {} (row {}).".format(_LOG_PREFIX, order_id, row.id))
            row.raw_response, final = order_tracking.record_lookup_failure(row.raw_response, error)
            if final:
                row.distributor_detail_fetched_at = now  # no more attempts: it stops taking lookup slots
            row.save(update_fields=["raw_response", "distributor_detail_fetched_at"])
            continue
        if looked_up is not None:
            looked_up.distributor_order_number = row.distributor_order_number
            defaults = _result_to_defaults(
                looked_up, company_provider, src_enums.ExternalOrderOriginSignal(row.origin_signal)
            )
            for name, value in _merge_with_existing(row, defaults, looked_up, False).items():
                setattr(row, name, value)
        row.distributor_detail_fetched_at = now
        row.save()
        _apply_evidence(row, src_enums.BrandProviderKind.TURN_14.value, now)
    return calls


def _record_watermark_success(
    account: src_models.CompanyProviderOrderAccount, now: datetime.datetime, synced_through_date: datetime.date
) -> None:
    src_models.ExternalOrderSyncWatermark.objects.update_or_create(
        order_account=account,
        defaults={
            # Naive, like every other DateTimeField in this codebase -- USE_TZ=False project-
            # wide (see conf.settings_base), so timezone.now() itself returns naive "now" in
            # whatever timezone the server runs (UTC in production); combine() here matches
            # that same convention rather than introducing a tz-aware value this backend (and
            # SQLite under conf.settings_test, which outright rejects tz-aware datetimes) can't
            # store.
            "last_synced_through": datetime.datetime.combine(synced_through_date, datetime.time.min),
            "last_run_at": now,
            "last_run_ok": True,
            "last_error": None,
        },
    )


def _record_watermark_failure(
    account: src_models.CompanyProviderOrderAccount, now: datetime.datetime, error_message: str
) -> None:
    src_models.ExternalOrderSyncWatermark.objects.update_or_create(
        order_account=account,
        defaults={
            "last_run_at": now,
            "last_run_ok": False,
            "last_error": (error_message or "")[:2000],
        },
    )


def _active_accounts(
    company_id: typing.Optional[int], provider_kind: typing.Optional[int]
) -> typing.List[src_models.CompanyProviderOrderAccount]:
    qs = src_models.CompanyProviderOrderAccount.objects.filter(
        active=True, company_provider__active=True
    ).select_related("company_provider__provider", "company_provider__company")
    if company_id is not None:
        # The company's own accounts and its feed tenants' (so ``--company 16`` polls a space's own accounts too).
        qs = qs.filter(company_provider__company_id__in=spaces_services.family_company_ids(company_id))
    if provider_kind is not None:
        qs = qs.filter(company_provider__provider__kind=provider_kind)
    return list(qs.order_by("company_provider_id", "id"))


def sync_external_orders(
    company_id: typing.Optional[int] = None,
    provider_kind: typing.Optional[int] = None,
    since: typing.Optional[datetime.date] = None,
    limit: typing.Optional[int] = None,
    dry_run: bool = False,
) -> typing.Dict[str, int]:
    """
    Polls every active order account (optionally narrowed by company_id/provider_kind) whose
    distributor kind has a registered OrderHistoryReader (see
    history_registry.supports_order_discovery), discovers orders we did not place, and upserts
    them into ExternalPurchaseOrder. Safe to run repeatedly -- see the module docstring.

    dry_run=True runs every read and every dedup/match decision exactly as a real run would,
    logs what it WOULD upsert, and returns without touching the database at all (no
    update_or_create, no watermark write, no self-heal delete) -- see research-be.md's Plan step
    5 for how this is verified (two real runs back to back, counting rows before/after each).

    ``limit`` caps how many accounts are polled this invocation (accounts are processed in the
    order ``_active_accounts`` returns them, grouped by company_provider_id) -- for a bounded
    manual run against a large company.
    """
    now = timezone.now()
    accounts = _active_accounts(company_id, provider_kind)
    if limit is not None:
        accounts = accounts[:limit]

    stats = {
        "accounts_polled": 0,
        "accounts_skipped": 0,
        "accounts_failed": 0,
        "orders_discovered": 0,
        "orders_updated": 0,
        "orders_healed": 0,
        "order_lookups": 0,
        "order_rechecks": 0,
    }

    for account in accounts:
        company_provider = account.company_provider
        if not history_registry.supports_order_discovery(company_provider.provider.kind):
            # Not an error -- this account simply can't be polled (Motor State et al.). Surfaced
            # to the FE via PolledConnection.status="not_supported", not via this command's
            # stats (see src.api.services.purchase_orders._polled_connections).
            continue

        reader = history_registry.get_history_reader(company_provider, account)
        if reader is None:
            logger.info(
                "{} No history reader constructable for company_provider_id={} order_account_id={} "
                "(credentials likely missing/invalid); skipping.".format(_LOG_PREFIX, company_provider.id, account.id)
            )
            stats["accounts_skipped"] += 1
            continue

        watermark = src_models.ExternalOrderSyncWatermark.objects.filter(order_account=account).first()
        start, end = _window_for_account(watermark, since, now)

        try:
            results = _collect_results(reader, company_provider, start, end)
        except Exception as e:
            logger.exception(
                "{} Poll failed for company_provider_id={} order_account_id={}.".format(
                    _LOG_PREFIX, company_provider.id, account.id
                )
            )
            stats["accounts_failed"] += 1
            if not dry_run:
                _record_watermark_failure(account, now, str(e))
            continue

        try:
            discovered, updated, healed = _apply_results(company_provider, account, reader, results, dry_run)
        except Exception as e:
            # A bad row for one account (e.g. a value that doesn't fit its column) used to raise
            # straight out of the command, leaving every later account unpolled with no watermark
            # recorded. Treat it like a failed poll instead: record it and carry on.
            logger.exception(
                "{} Applying results failed for company_provider_id={} order_account_id={}.".format(
                    _LOG_PREFIX, company_provider.id, account.id
                )
            )
            stats["accounts_failed"] += 1
            if not dry_run:
                _record_watermark_failure(account, now, str(e))
            continue
        if not dry_run and company_provider.provider.kind in _RECHECK_KINDS:
            try:
                # Keystone's listing is the same read as its re-check, so orders it just returned are fresh already.
                # Meyer's listing (SalesCurrent) and Premier's (built from invoices) are not: those are re-checked.
                skip = set()
                if company_provider.provider.kind == src_enums.BrandProviderKind.KEYSTONE.value:
                    skip = {_normalize_order_number(r.distributor_order_number) for r in results}
                stats["order_rechecks"] += _recheck_external_orders(company_provider, account, reader, now, skip)
            except Exception:
                logger.exception("{} Re-checks failed for order_account_id={}.".format(_LOG_PREFIX, account.id))
        if not dry_run and company_provider.provider.kind == src_enums.BrandProviderKind.TURN_14.value:
            try:
                stats["order_lookups"] += _lookup_turn14_orders(company_provider, account, reader, now)
            except Exception:
                logger.exception(
                    "{} Turn14 order lookups failed for order_account_id={}.".format(_LOG_PREFIX, account.id)
                )
        stats["orders_discovered"] += discovered
        stats["orders_updated"] += updated
        stats["orders_healed"] += healed
        stats["accounts_polled"] += 1

        if not dry_run:
            _record_watermark_success(account, now, end)

    logger.info("{} {}".format(_LOG_PREFIX, stats))
    return stats
