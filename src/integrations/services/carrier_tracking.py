"""
Carrier tracking poller (docs/plans/order-tracking.md, "Carrier tracking (Phase 2)"). Asks UPS and FedEx where the
boxes (OrderPackage) of tracked companies are and writes the answer back; never called from a request (AC-23).

One run (``run``):
  1. Select due boxes: UPS/FedEx numbers (USPS, OnTrac, trucks and unknown carriers have no provider and are never
     selected), not stopped, not delivered by the distributor, younger than 30 days (ship date and first seen), due
     (``carrier_next_check_at`` null or past), and only for companies whose plan has order tracking
     (``billing.has_order_tracking``: Scout and Tracker boxes are never selected).
  2. Group by (carrier, tracking number): one call per distinct number however many orders hold the box (an app-placed
     order and an external one may). FedEx numbers go in batches of up to 30 per request; UPS one per request. Every
     request is charged to the carrier buckets by the client first (RateBudgetExhausted stops that carrier for the
     run; its boxes stay due).
  3. Write the answer to every box row of the group: status, ETA, delivered time, latest scan, next check, the
     per-scan events (``<carrier>:<number>:<status>:<scan time>``, idempotent) and a trimmed raw copy.
  4. Re-run the rollup of every order that holds a changed box, app-placed (``PurchaseOrder``) or external, so the
     order's delivery state follows the carrier.

Schedule after a successful answer: label_created 6 h, in_transit 3 h, out_for_delivery 1 h, exception 3 h; not_found
6 h (a label can be unknown to the carrier until its first scan). Stop rules: delivered; older than 30 days
(``expired``); three not_found in a row (``not_found``). A stopped box keeps its last known data and still
serializes (AC-14). A failed call changes nothing but the next check (+1 h; AC-24) and the run continues.
"""
import dataclasses
import datetime
import logging
import typing

from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.domain import carriers
from src.integrations.carrier_tracking import base, registry
from src.integrations.rate_limit import RateBudgetExhausted
from src.integrations.services import order_tracking

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[CARRIER-TRACKING]"

MAX_AGE_DAYS = 30
NOT_FOUND_STOP_AFTER = 3
FAILURE_RETRY = datetime.timedelta(hours=1)
NEXT_CHECK = {
    base.STATUS_LABEL_CREATED: datetime.timedelta(hours=6),
    base.STATUS_IN_TRANSIT: datetime.timedelta(hours=3),
    base.STATUS_OUT_FOR_DELIVERY: datetime.timedelta(hours=1),
    base.STATUS_EXCEPTION: datetime.timedelta(hours=3),
    base.STATUS_NOT_FOUND: datetime.timedelta(hours=6),
}
_EVENT_KIND = {
    base.STATUS_LABEL_CREATED: src_enums.OrderEventKind.LABEL_CREATED,
    base.STATUS_IN_TRANSIT: src_enums.OrderEventKind.IN_TRANSIT,
    base.STATUS_OUT_FOR_DELIVERY: src_enums.OrderEventKind.OUT_FOR_DELIVERY,
    base.STATUS_DELIVERED: src_enums.OrderEventKind.PACKAGE_DELIVERED,
    base.STATUS_EXCEPTION: src_enums.OrderEventKind.EXCEPTION,
}
_CARRIER_NAMES = {carriers.UPS: "UPS", carriers.FEDEX: "FedEx"}


@dataclasses.dataclass
class RunSummary:
    boxes_selected: int = 0
    numbers: int = 0
    calls: int = 0
    updated: int = 0
    not_found: int = 0
    failed: int = 0
    stopped: int = 0
    events_created: int = 0
    rollups: int = 0
    rollup_failures: int = 0
    skipped_carriers: typing.List[str] = dataclasses.field(default_factory=list)
    budget_stopped: typing.List[str] = dataclasses.field(default_factory=list)

    def as_dict(self) -> typing.Dict[str, typing.Any]:
        return dataclasses.asdict(self)


# ---------------------------------------------------------------------------
# Selection
# ---------------------------------------------------------------------------


def _tracked_company_ids(company_ids: typing.Iterable[int]) -> typing.Set[int]:
    # Imported lazily: keeps the API layer out of this module's import time.
    from src.api.services import billing

    return {company_id for company_id in set(company_ids) if billing.has_order_tracking(company_id)}


def _older_than_window(pkg: src_models.OrderPackage, now: datetime.datetime) -> bool:
    cutoff = now - datetime.timedelta(days=MAX_AGE_DAYS)
    if pkg.created_at and pkg.created_at < cutoff:
        return True
    return pkg.ship_date is not None and pkg.ship_date < cutoff.date()


def select_due_boxes(now: datetime.datetime) -> typing.List[src_models.OrderPackage]:
    """Due UPS/FedEx boxes of tracked companies, oldest check first. Boxes past the 30-day window are NOT returned
    (``expire_old_boxes`` stops them)."""
    candidates = (
        src_models.OrderPackage.objects.filter(
            carrier_code__in=registry.tracked_carrier_codes(),
            carrier_stopped_at__isnull=True,
            tracking_number__isnull=False,
            distributor_delivered_at__isnull=True,
        )
        .exclude(distributor_status="delivered")
        .filter(Q(carrier_next_check_at__isnull=True) | Q(carrier_next_check_at__lte=now))
        .order_by("carrier_next_check_at", "id")
    )
    boxes = [b for b in candidates if (b.tracking_number or "").strip()]
    tracked = _tracked_company_ids(b.company_id for b in boxes)
    return [b for b in boxes if b.company_id in tracked and not _older_than_window(b, now)]


def expire_old_boxes(now: datetime.datetime, summary: RunSummary) -> typing.Set[typing.Tuple[str, int]]:
    """Stop (reason ``expired``) every still-polled UPS/FedEx box of a tracked company that is older than 30 days
    without a delivered signal. Returns the owners whose rollup must be re-run."""
    candidates = src_models.OrderPackage.objects.filter(
        carrier_code__in=registry.tracked_carrier_codes(), carrier_stopped_at__isnull=True
    ).filter(
        Q(created_at__lt=now - datetime.timedelta(days=MAX_AGE_DAYS))
        | Q(ship_date__lt=(now - datetime.timedelta(days=MAX_AGE_DAYS)).date())
    )
    boxes = list(candidates)
    tracked = _tracked_company_ids(b.company_id for b in boxes)
    owners: typing.Set[typing.Tuple[str, int]] = set()
    for pkg in boxes:
        if pkg.company_id not in tracked:
            continue
        pkg.carrier_stopped_at, pkg.carrier_stopped_reason, pkg.carrier_next_check_at = now, "expired", None
        pkg.save(update_fields=["carrier_stopped_at", "carrier_stopped_reason", "carrier_next_check_at", "updated_at"])
        owners.add(_owner(pkg))
        summary.stopped += 1
    return owners


def _owner(pkg: src_models.OrderPackage) -> typing.Tuple[str, int]:
    if pkg.purchase_order_id is not None:
        return ("po", pkg.purchase_order_id)
    return ("ext", pkg.external_purchase_order_id)


# ---------------------------------------------------------------------------
# Writing one answer
# ---------------------------------------------------------------------------


def _sort_at(occurred: datetime.datetime, basis: str) -> datetime.datetime:
    if basis == "date":
        return datetime.datetime.combine(occurred.date(), datetime.time(23, 59))
    return occurred


def _record_events(pkg: src_models.OrderPackage, result: base.TrackingResult, now: datetime.datetime) -> int:
    """Idempotent per-scan events on the owning order, keyed ``<carrier>:<number>:<status>:<scan time>``."""
    owner_kw = (
        {"purchase_order_id": pkg.purchase_order_id}
        if pkg.purchase_order_id is not None
        else {"external_purchase_order_id": pkg.external_purchase_order_id}
    )
    rows: typing.Dict[str, src_models.OrderEvent] = {}
    for event in result.events:
        kind = _EVENT_KIND.get(event.status)
        if kind is None or event.occurred_at is None:
            continue
        stamp = event.occurred_at.strftime("%Y-%m-%dT%H:%M:%S")
        key = "{}:{}:{}:{}".format(pkg.carrier_code, pkg.tracking_number, event.status, stamp)
        if key in rows:
            continue
        detail = " · ".join(p for p in (event.description, event.location) if p) or None
        rows[key] = src_models.OrderEvent(
            company_id=pkg.company_id,
            distributor_order_id=pkg.distributor_order_id,
            package=pkg,
            kind=kind.value,
            kind_name=kind.name,
            source=src_enums.OrderEventSource.CARRIER.value,
            source_name=_CARRIER_NAMES.get(pkg.carrier_code, pkg.carrier_code),
            label=order_tracking._EVENT_LABELS[kind][:64],
            detail=detail,
            occurred_at=event.occurred_at,
            time_basis=event.time_basis,
            sort_at=_sort_at(event.occurred_at, event.time_basis),
            seen=False,
            dedup_key=key,
            **owner_kw,
        )
    if not rows:
        return 0
    existing = set(
        src_models.OrderEvent.objects.filter(dedup_key__in=list(rows), **owner_kw).values_list("dedup_key", flat=True)
    )
    new_rows = [row for key, row in rows.items() if key not in existing]
    if new_rows:
        src_models.OrderEvent.objects.bulk_create(new_rows, ignore_conflicts=True)
    return len(new_rows)


def apply_result(
    pkg: src_models.OrderPackage, provider_key: str, result: base.TrackingResult, now: datetime.datetime
) -> typing.Tuple[bool, int]:
    """Write one carrier answer to one box row. Returns (changed, events created). Keeps the last known data on
    not_found; never writes a token (``result.raw`` is already trimmed by the provider)."""
    before = (
        pkg.carrier_status,
        pkg.carrier_status_detail,
        pkg.carrier_eta,
        pkg.carrier_delivered_at,
        pkg.carrier_stopped_at,
    )
    pkg.carrier_tracking_provider = provider_key
    pkg.carrier_checked_at = now
    fields = {"carrier_tracking_provider", "carrier_checked_at"}
    stopped_reason = None

    if result.status == base.STATUS_NOT_FOUND:
        count = (pkg.carrier_not_found_count or 0) + 1
        pkg.carrier_not_found_count = count
        fields.add("carrier_not_found_count")
        if pkg.carrier_status is None:
            pkg.carrier_status = base.STATUS_NOT_FOUND
            fields.add("carrier_status")
        if count >= NOT_FOUND_STOP_AFTER:
            stopped_reason = "not_found"
        events_created = 0
    else:
        pkg.carrier_not_found_count = 0
        pkg.carrier_status = result.status
        pkg.carrier_status_detail = result.status_detail
        pkg.carrier_eta = result.eta
        pkg.carrier_last_event = (
            {
                "status": result.events[0].status,
                "label": order_tracking._EVENT_LABELS[_EVENT_KIND[result.events[0].status]],
                "occurred_at": result.events[0].occurred_at,
                "time_basis": result.events[0].time_basis,
                "detail": result.events[0].description,
                "location": result.events[0].location,
            }
            if result.events and result.events[0].status in _EVENT_KIND
            else pkg.carrier_last_event
        )
        pkg.carrier_tracking_raw = result.raw
        fields.update(
            {
                "carrier_not_found_count",
                "carrier_status",
                "carrier_status_detail",
                "carrier_eta",
                "carrier_last_event",
                "carrier_tracking_raw",
            }
        )
        if result.delivered_at is not None or result.status == base.STATUS_DELIVERED:
            pkg.carrier_delivered_at = result.delivered_at or now
            fields.add("carrier_delivered_at")
        if result.service and not pkg.service:
            pkg.service = result.service[:64]
            fields.add("service")
        if result.status == base.STATUS_DELIVERED:
            stopped_reason = "delivered"
        events_created = _record_events(pkg, result, now)

    if stopped_reason is None and _older_than_window(pkg, now):
        stopped_reason = "expired"
    if stopped_reason is not None:
        pkg.carrier_stopped_at, pkg.carrier_stopped_reason, pkg.carrier_next_check_at = now, stopped_reason, None
    else:
        pkg.carrier_next_check_at = now + NEXT_CHECK[result.status]
    fields.update({"carrier_stopped_at", "carrier_stopped_reason", "carrier_next_check_at", "updated_at"})
    pkg.save(update_fields=sorted(fields))
    after = (
        pkg.carrier_status,
        pkg.carrier_status_detail,
        pkg.carrier_eta,
        pkg.carrier_delivered_at,
        pkg.carrier_stopped_at,
    )
    return (before != after or events_created > 0), events_created


def mark_failed(boxes: typing.Sequence[src_models.OrderPackage], now: datetime.datetime) -> None:
    """A call failed: keep everything we know, look again in an hour (AC-24)."""
    for pkg in boxes:
        pkg.carrier_next_check_at = now + FAILURE_RETRY
        pkg.save(update_fields=["carrier_next_check_at", "updated_at"])


def rerun_rollup(owner: typing.Tuple[str, int], now: datetime.datetime) -> None:
    """Recompute one order's rollup from its stored evidence, which now includes the carrier fields. Writes no
    distributor events (record_seen False)."""
    kind, owner_id = owner
    if kind == "po":
        po = src_models.PurchaseOrder.objects.select_related("company_provider__provider").get(pk=owner_id)
        order_tracking.apply_distributor_status(po, [], None, now=now, record_seen=False)
    else:
        row = src_models.ExternalPurchaseOrder.objects.select_related("company_provider__provider").get(pk=owner_id)
        order_tracking.apply_external_evidence(row, row.company_provider.provider.kind, now, record_seen=False)


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------


def _chunks(items: typing.Sequence[str], size: int) -> typing.Iterator[typing.List[str]]:
    for i in range(0, len(items), size):
        yield list(items[i : i + size])


def run(now: typing.Optional[datetime.datetime] = None, limit: typing.Optional[int] = None) -> RunSummary:
    now = now or timezone.now()
    summary = RunSummary()
    owners_to_roll: typing.Set[typing.Tuple[str, int]] = set()
    try:
        owners_to_roll |= expire_old_boxes(now, summary)
    except Exception:
        logger.exception("{} Expiring old boxes failed; continuing.".format(_LOG_PREFIX))

    boxes = select_due_boxes(now)
    summary.boxes_selected = len(boxes)
    groups: typing.Dict[typing.Tuple[str, str], typing.List[src_models.OrderPackage]] = {}
    for pkg in boxes:
        groups.setdefault((pkg.carrier_code, pkg.tracking_number.strip()), []).append(pkg)
    summary.numbers = len(groups)

    by_carrier: typing.Dict[str, typing.List[str]] = {}
    for carrier_code, number in groups:
        by_carrier.setdefault(carrier_code, []).append(number)

    calls_left = limit
    for carrier_code, numbers in by_carrier.items():
        provider = registry.provider_for(carrier_code)
        if provider is None or not provider.is_configured():
            summary.skipped_carriers.append(carrier_code)
            continue
        stop_carrier = False
        for batch in _chunks(numbers, provider.max_batch):
            if stop_carrier or (calls_left is not None and calls_left <= 0):
                break
            if calls_left is not None:
                calls_left -= 1
            batch_boxes = [pkg for number in batch for pkg in groups[(carrier_code, number)]]
            try:
                results = provider.track(batch)
                summary.calls += 1
            except RateBudgetExhausted as e:
                logger.warning(
                    "{} {} budget spent ({}); leaving its boxes due.".format(_LOG_PREFIX, carrier_code, e.scope)
                )
                summary.budget_stopped.append(carrier_code)
                stop_carrier = True
                continue
            except base.CarrierNotConfigured:
                summary.skipped_carriers.append(carrier_code)
                stop_carrier = True
                continue
            except Exception as e:
                summary.calls += 1
                summary.failed += len(batch)
                logger.warning(
                    "{} {} call failed for {} number(s): {}".format(
                        _LOG_PREFIX, carrier_code, len(batch), type(e).__name__
                    )
                )
                mark_failed(batch_boxes, now)
                if hasattr(e, "retry_after_seconds"):  # the client's RateLimitError types
                    stop_carrier = True  # the carrier told us to back off: leave the rest of its boxes for later
                continue
            for number in batch:
                group = groups[(carrier_code, number)]
                result = results.get(number)
                if result is None:
                    summary.failed += 1
                    mark_failed(group, now)
                    continue
                if result.status == base.STATUS_NOT_FOUND:
                    summary.not_found += 1
                for pkg in group:
                    try:
                        with transaction.atomic():
                            changed, created = apply_result(pkg, provider.key, result, now)
                    except Exception:
                        summary.failed += 1
                        logger.exception("{} Could not store the answer for package_id={}".format(_LOG_PREFIX, pkg.id))
                        continue
                    summary.events_created += created
                    summary.updated += 1
                    if pkg.carrier_stopped_at is not None:
                        summary.stopped += 1
                    if changed:
                        owners_to_roll.add(_owner(pkg))

    for owner in sorted(owners_to_roll):
        try:
            rerun_rollup(owner, now)
            summary.rollups += 1
        except Exception:
            summary.rollup_failures += 1
            logger.exception("{} Rollup failed for {} {}; continuing.".format(_LOG_PREFIX, owner[0], owner[1]))
    return summary


def plan_run(now: typing.Optional[datetime.datetime] = None) -> typing.Dict[str, typing.Any]:
    """What a run would ask the carriers, without calling them or writing anything (``--dry-run`` with no number)."""
    now = now or timezone.now()
    boxes = select_due_boxes(now)
    numbers: typing.Dict[str, typing.Set[str]] = {}
    for pkg in boxes:
        numbers.setdefault(pkg.carrier_code, set()).add(pkg.tracking_number.strip())
    calls = {}
    for carrier_code, found in numbers.items():
        provider = registry.provider_for(carrier_code)
        size = provider.max_batch if provider else 1
        calls[carrier_code] = {"numbers": len(found), "requests": -(-len(found) // size)}
    return {"boxes": len(boxes), "carriers": calls}
