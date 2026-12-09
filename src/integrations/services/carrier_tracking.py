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

Schedule after a successful answer: label_created 6 h, in_transit 3 h, out_for_delivery 1 h, exception 3 h. A
not_found is NOT counted while the box is younger than 48 h (a label can be unknown to the carrier until its first
scan; retry in 12 h); from 48 h on each not_found counts and the retry is 24 h. Stop rules (``carrier_stopped_reason``):
``delivered``; ``expired`` (older than 30 days); ``not_found`` (three counted in a row); ``invalid`` (the number is not
8-40 letters/digits: never sent); ``not_in_plan`` (the company's plan has no order tracking; re-selected when it
upgrades, see ``reactivate_upgraded``). A stopped box keeps its last known data and still serializes (AC-14). A failed
call changes nothing but the next check (+1 h; AC-24) and the run continues, except that the carrier is left alone for
the rest of the run after an auth or rate-limit error, after 3 failures in a row, or when the run passed 15 minutes
(the lock is 20). At most 25 numbers per company per run, never-checked boxes first.
"""
import collections
import dataclasses
import datetime
import logging
import re
import time
import typing

from django.db import transaction
from django.db.models import F, Q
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
NOT_FOUND_GRACE = datetime.timedelta(hours=48)  # a not_found on a box younger than this is not counted
NOT_FOUND_YOUNG_RETRY = datetime.timedelta(hours=12)
MAX_NUMBERS_PER_COMPANY = 25  # per run; expected volume is a handful per company per 15 min
RUN_SECONDS = 900  # stop starting requests after this (the command lock is 1200 s)
MAX_CONSECUTIVE_FAILURES = 3
_NUMBER_RE = re.compile(r"^[A-Za-z0-9]{8,40}$")
FAILURE_RETRY = datetime.timedelta(hours=1)
NEXT_CHECK = {
    base.STATUS_LABEL_CREATED: datetime.timedelta(hours=6),
    base.STATUS_IN_TRANSIT: datetime.timedelta(hours=3),
    base.STATUS_OUT_FOR_DELIVERY: datetime.timedelta(hours=1),
    base.STATUS_EXCEPTION: datetime.timedelta(hours=3),
    base.STATUS_NOT_FOUND: datetime.timedelta(hours=24),
}
_EVENT_KIND = {
    base.STATUS_LABEL_CREATED: src_enums.OrderEventKind.LABEL_CREATED,
    base.STATUS_IN_TRANSIT: src_enums.OrderEventKind.IN_TRANSIT,
    base.STATUS_OUT_FOR_DELIVERY: src_enums.OrderEventKind.OUT_FOR_DELIVERY,
    base.STATUS_DELIVERED: src_enums.OrderEventKind.PACKAGE_DELIVERED,
    base.STATUS_EXCEPTION: src_enums.OrderEventKind.EXCEPTION,
}
_CARRIER_NAMES = {carriers.UPS: "UPS", carriers.FEDEX: "FedEx", carriers.USPS: "USPS", carriers.ONTRAC: "OnTrac"}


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
    invalid: int = 0
    deferred_by_cap: int = 0
    time_limit_hit: bool = False
    skipped_carriers: typing.List[str] = dataclasses.field(default_factory=list)
    budget_stopped: typing.List[str] = dataclasses.field(default_factory=list)
    carriers_stopped: typing.List[str] = dataclasses.field(default_factory=list)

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


def normalize_number(number: typing.Optional[str]) -> str:
    """The number as grouped, sent and keyed: all whitespace removed."""
    return "".join((number or "").split())


def valid_number(number: typing.Optional[str]) -> bool:
    return bool(_NUMBER_RE.match(normalize_number(number)))


def _number(pkg: src_models.OrderPackage) -> str:
    return normalize_number(pkg.tracking_number)


def _configured_carrier_codes() -> typing.List[str]:
    """Carriers with keys. A carrier without them (UPS before its keys exist) is never selected: its boxes would be
    skipped unchecked and, never-checked first, fill the per-company cap every run, starving the configured carrier."""
    codes = []
    for code in registry.tracked_carrier_codes():
        provider = registry.provider_for(code)
        if provider is not None and provider.is_configured():
            codes.append(code)
    return codes


def _candidates(now: datetime.datetime) -> typing.List[src_models.OrderPackage]:
    """Due UPS/FedEx boxes of tracked companies inside the 30-day window, never-checked first (distributor-delivered
    boxes are stopped by ``stop_delivered_boxes``; boxes of other companies by ``stop_not_in_plan``)."""
    candidates = (
        src_models.OrderPackage.objects.filter(
            carrier_code__in=_configured_carrier_codes(),
            carrier_stopped_at__isnull=True,
            tracking_number__isnull=False,
            distributor_delivered_at__isnull=True,
        )
        .exclude(distributor_status="delivered")
        .filter(Q(carrier_next_check_at__isnull=True) | Q(carrier_next_check_at__lte=now))
        .order_by(F("carrier_next_check_at").asc(nulls_first=True), "id")
    )
    boxes = [b for b in candidates if _number(b)]
    tracked = _tracked_company_ids(b.company_id for b in boxes)
    return [b for b in boxes if b.company_id in tracked and not _older_than_window(b, now)]


def select_due_boxes(now: datetime.datetime) -> typing.List[src_models.OrderPackage]:
    """The boxes a run would ask about: ``_candidates`` with a valid number and within the per-company cap."""
    boxes, _, _ = _split_candidates(_candidates(now))
    return boxes


def _split_candidates(
    boxes: typing.Sequence[src_models.OrderPackage],
) -> typing.Tuple[typing.List[src_models.OrderPackage], typing.List[src_models.OrderPackage], int]:
    """(boxes to ask about, boxes with an invalid number, boxes left for a later run by the per-company cap)."""
    valid: typing.List[src_models.OrderPackage] = []
    invalid: typing.List[src_models.OrderPackage] = []
    accepted: typing.Dict[int, typing.Set[typing.Tuple[str, str]]] = {}
    deferred = 0
    for pkg in boxes:
        if not valid_number(pkg.tracking_number):
            invalid.append(pkg)
            continue
        key = (pkg.carrier_code, _number(pkg))
        seen = accepted.setdefault(pkg.company_id, set())
        if key not in seen and len(seen) >= MAX_NUMBERS_PER_COMPANY:
            deferred += 1
            continue
        seen.add(key)
        valid.append(pkg)
    return valid, invalid, deferred


def _stop(pkg: src_models.OrderPackage, now: datetime.datetime, reason: str, changed: bool = False) -> None:
    """Stop polling a box. ``changed``: the stop changes the order's rollup (expired, invalid), so it is marked for a
    recompute that a failed rollup retries."""
    pkg.carrier_stopped_at, pkg.carrier_stopped_reason, pkg.carrier_next_check_at = now, reason, None
    fields = ["carrier_stopped_at", "carrier_stopped_reason", "carrier_next_check_at", "updated_at"]
    if changed:
        pkg.carrier_changed_at = now
        fields.append("carrier_changed_at")
    pkg.save(update_fields=fields)


def stop_delivered_boxes(now: datetime.datetime) -> int:
    """Stop (reason ``delivered``) UPS/FedEx boxes the distributor already reports delivered: nothing to poll."""
    boxes = src_models.OrderPackage.objects.filter(
        carrier_code__in=registry.tracked_carrier_codes(), carrier_stopped_at__isnull=True
    ).filter(Q(distributor_delivered_at__isnull=False) | Q(distributor_status="delivered"))
    count = 0
    for pkg in boxes:
        _stop(pkg, now, "delivered")
        count += 1
    return count


def stop_not_in_plan(now: datetime.datetime) -> int:
    """Stop (reason ``not_in_plan``) every polled-carrier box of a company without order tracking (Scout, Tracker), so
    the next runs do not load them again. The rollup ignores this stop (order_tracking._CARRIER_ENDED_REASONS)."""
    boxes = list(
        src_models.OrderPackage.objects.filter(
            carrier_code__in=registry.tracked_carrier_codes(), carrier_stopped_at__isnull=True
        )
    )
    tracked = _tracked_company_ids(b.company_id for b in boxes)
    count = 0
    for pkg in boxes:
        if pkg.company_id not in tracked:
            _stop(pkg, now, "not_in_plan")
            count += 1
    return count


def reactivate_upgraded(now: datetime.datetime) -> int:
    """A company that upgraded to a plan with order tracking: boxes stopped ``not_in_plan`` and still inside the 30-day
    window become due again (stop cleared). One query for the distinct companies, one plan check per company."""
    window = now - datetime.timedelta(days=MAX_AGE_DAYS)
    stopped = src_models.OrderPackage.objects.filter(
        carrier_stopped_reason="not_in_plan", carrier_stopped_at__isnull=False, created_at__gte=window
    )
    company_ids = set(stopped.values_list("company_id", flat=True))
    tracked = _tracked_company_ids(company_ids)
    if not tracked:
        return 0
    return stopped.filter(company_id__in=tracked).update(
        carrier_stopped_at=None, carrier_stopped_reason=None, carrier_next_check_at=None, updated_at=now
    )


def reactivate_undelivered(now: datetime.datetime) -> int:
    """Boxes stopped ``delivered`` on the distributor's word that the distributor no longer reports delivered (a wrong
    report it later corrected, e.g. Meyer's DeliveryDate "Unavailable") and the carrier never saw delivered: the stop
    is cleared, so they are polled again (``expire_old_boxes`` still stops them past the 30-day window)."""
    return (
        src_models.OrderPackage.objects.filter(
            carrier_code__in=registry.tracked_carrier_codes(),
            carrier_stopped_reason="delivered",
            carrier_stopped_at__isnull=False,
            distributor_delivered_at__isnull=True,
            carrier_delivered_at__isnull=True,
        )
        .exclude(distributor_status="delivered")
        .exclude(carrier_status="delivered")
        .update(carrier_stopped_at=None, carrier_stopped_reason=None, carrier_next_check_at=None, updated_at=now)
    )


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
        _stop(pkg, now, "expired", changed=True)
        owners.add(_owner(pkg))
        summary.stopped += 1
    return owners


def stop_invalid_boxes(
    boxes: typing.Sequence[src_models.OrderPackage], now: datetime.datetime, summary: RunSummary
) -> typing.Set[typing.Tuple[str, int]]:
    owners: typing.Set[typing.Tuple[str, int]] = set()
    for pkg in boxes:
        _stop(pkg, now, "invalid", changed=True)
        owners.add(_owner(pkg))
        summary.invalid += 1
        summary.stopped += 1
    return owners


def stale_rollup_owners(now: datetime.datetime) -> typing.Set[typing.Tuple[str, int]]:
    """Owners with a box a carrier answer CHANGED whose recompute did not complete (``carrier_changed_at`` is cleared
    by ``rerun_rollup``), looked at for the last 2 days, tracked companies only. Unchanged answers never queue one."""
    since = now - datetime.timedelta(days=2)
    boxes = list(
        src_models.OrderPackage.objects.filter(carrier_changed_at__gte=since).only(
            "company_id", "purchase_order_id", "external_purchase_order_id"
        )
    )
    tracked = _tracked_company_ids(b.company_id for b in boxes)
    return {_owner(b) for b in boxes if b.company_id in tracked}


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
        key = "{}:{}:{}:{}".format(pkg.carrier_code, _number(pkg), event.status, stamp)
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


_FORWARD_ORDER = (
    base.STATUS_LABEL_CREATED,
    base.STATUS_IN_TRANSIT,
    base.STATUS_OUT_FOR_DELIVERY,
    base.STATUS_DELIVERED,
)


def _stored_time(value: typing.Any) -> typing.Optional[datetime.datetime]:
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.datetime.fromisoformat(value.replace("Z", ""))
        except ValueError:
            return None
    return None


def _is_stale(pkg: src_models.OrderPackage, result: base.TrackingResult) -> bool:
    """True when the answer would move the box backwards: its newest scan is older than the stored latest scan, or
    (no comparable times) it goes back in the label_created < in_transit < out_for_delivery < delivered order.
    An exception may come and go; a delivered box never leaves delivered."""
    old = pkg.carrier_status
    if old == base.STATUS_DELIVERED and result.status != base.STATUS_DELIVERED:
        return True
    last = pkg.carrier_last_event if isinstance(pkg.carrier_last_event, dict) else {}
    old_at = _stored_time(last.get("occurred_at"))
    newest = next((e for e in result.events if e.occurred_at is not None), None)
    if old_at is not None and newest is not None:
        return _sort_at(newest.occurred_at, newest.time_basis) < _sort_at(old_at, last.get("time_basis") or "utc")
    if old in _FORWARD_ORDER and result.status in _FORWARD_ORDER:
        return _FORWARD_ORDER.index(result.status) < _FORWARD_ORDER.index(old)
    return False


def _box_age(pkg: src_models.OrderPackage, now: datetime.datetime) -> datetime.timedelta:
    first = pkg.created_at or now
    if pkg.ship_date is not None:
        first = min(first, datetime.datetime.combine(pkg.ship_date, datetime.time()))
    return now - first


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
        young = _box_age(pkg, now) < NOT_FOUND_GRACE
        count = pkg.carrier_not_found_count or 0
        if not young:
            count += 1
        pkg.carrier_not_found_count = count
        fields.add("carrier_not_found_count")
        if pkg.carrier_status is None:
            pkg.carrier_status = base.STATUS_NOT_FOUND
            fields.add("carrier_status")
        if count >= NOT_FOUND_STOP_AFTER:
            stopped_reason = "not_found"
        events_created = 0
        retry = NOT_FOUND_YOUNG_RETRY if young else NEXT_CHECK[base.STATUS_NOT_FOUND]
    else:
        retry = NEXT_CHECK.get(result.status, FAILURE_RETRY)  # delivered is stopped below; the default is unused
        pkg.carrier_not_found_count = 0
        fields.add("carrier_not_found_count")
        events_created = _record_events(pkg, result, now)  # idempotent; an old scan is still history
        if not _is_stale(pkg, result):
            pkg.carrier_status = result.status
            pkg.carrier_status_detail = result.status_detail
            pkg.carrier_eta = result.eta
            if result.events and result.events[0].status in _EVENT_KIND:
                first = result.events[0]
                pkg.carrier_last_event = {
                    "status": first.status,
                    "label": order_tracking._EVENT_LABELS[_EVENT_KIND[first.status]],
                    "occurred_at": first.occurred_at,
                    "time_basis": first.time_basis,
                    "detail": first.description,
                    "location": first.location,
                }
            pkg.carrier_tracking_raw = result.raw
            fields.update(
                {
                    "carrier_status",
                    "carrier_status_detail",
                    "carrier_eta",
                    "carrier_last_event",
                    "carrier_tracking_raw",
                }
            )
            # Delivered with no time: carrier_status says delivered, the time stays empty. The poll time is never
            # shown as the carrier's time.
            if result.delivered_at is not None:
                pkg.carrier_delivered_at = result.delivered_at
                fields.add("carrier_delivered_at")
            if result.status == base.STATUS_DELIVERED:
                stopped_reason = "delivered"
        if result.service and not pkg.service:
            pkg.service = result.service[:64]
            fields.add("service")

    if stopped_reason is None and _older_than_window(pkg, now):
        stopped_reason = "expired"
    if stopped_reason is not None:
        pkg.carrier_stopped_at, pkg.carrier_stopped_reason, pkg.carrier_next_check_at = now, stopped_reason, None
    else:
        pkg.carrier_next_check_at = now + retry
    after = (
        pkg.carrier_status,
        pkg.carrier_status_detail,
        pkg.carrier_eta,
        pkg.carrier_delivered_at,
        pkg.carrier_stopped_at,
    )
    changed = before != after or events_created > 0
    if changed:
        pkg.carrier_changed_at = now  # cleared by rerun_rollup; left set when the recompute fails
        fields.add("carrier_changed_at")
    fields.update({"carrier_stopped_at", "carrier_stopped_reason", "carrier_next_check_at", "updated_at"})
    pkg.save(update_fields=sorted(fields))
    return changed, events_created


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
        # None = the stored evidence says nothing (nothing to recompute): complete, never retried forever.
        if row.source == src_models.ExternalPurchaseOrder.SOURCE_EMAIL:
            order_tracking.apply_email_evidence(row, now)
        else:
            order_tracking.apply_external_evidence(row, row.company_provider.provider.kind, now, record_seen=False)
    owner_kw = {"purchase_order_id": owner_id} if kind == "po" else {"external_purchase_order_id": owner_id}
    src_models.OrderPackage.objects.filter(carrier_changed_at__isnull=False, **owner_kw).update(carrier_changed_at=None)


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------


def _chunks(items: typing.Sequence[str], size: int) -> typing.Iterator[typing.List[str]]:
    for i in range(0, len(items), size):
        yield list(items[i : i + size])


def _failure_status(exc: Exception) -> typing.Optional[int]:
    status = getattr(exc, "status_code", None)
    return status if isinstance(status, int) else None


def run(now: typing.Optional[datetime.datetime] = None, limit: typing.Optional[int] = None) -> RunSummary:
    now = now or timezone.now()
    started = time.monotonic()
    summary = RunSummary()
    owners_to_roll: typing.Set[typing.Tuple[str, int]] = set()
    for step in (stop_delivered_boxes, stop_not_in_plan, reactivate_upgraded, reactivate_undelivered):
        try:
            step(now)
        except Exception:
            logger.exception("{} {} failed; continuing.".format(_LOG_PREFIX, step.__name__))
    try:
        owners_to_roll |= expire_old_boxes(now, summary)
    except Exception:
        logger.exception("{} Expiring old boxes failed; continuing.".format(_LOG_PREFIX))
    try:
        owners_to_roll |= stale_rollup_owners(now)  # a box write that committed before its rollup did
    except Exception:
        logger.exception("{} Looking for unrolled orders failed; continuing.".format(_LOG_PREFIX))

    boxes, invalid, summary.deferred_by_cap = _split_candidates(_candidates(now))
    try:
        owners_to_roll |= stop_invalid_boxes(invalid, now, summary)
    except Exception:
        logger.exception("{} Stopping invalid numbers failed; continuing.".format(_LOG_PREFIX))
    summary.boxes_selected = len(boxes)
    groups: typing.Dict[typing.Tuple[str, str], typing.List[src_models.OrderPackage]] = {}
    for pkg in boxes:
        groups.setdefault((pkg.carrier_code, _number(pkg)), []).append(pkg)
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
        # (numbers, is a whole chunk, is one half of the first split)
        pending = collections.deque((chunk, True, False) for chunk in _chunks(numbers, provider.max_batch))
        consecutive_failures = 0
        rejected_chunks = 0  # whole chunks the carrier refused (4xx) since the last accepted request
        first_split_done = False
        first_halves_rejected = 0
        while pending:
            if calls_left is not None and calls_left <= 0:
                break
            if time.monotonic() - started > RUN_SECONDS:
                summary.time_limit_hit = True
                break
            batch, whole_chunk, first_half = pending.popleft()
            if calls_left is not None:
                calls_left -= 1
            batch_boxes = [pkg for number in batch for pkg in groups[(carrier_code, number)]]
            try:
                results = provider.track(batch)
                summary.calls += 1
                consecutive_failures = 0
                rejected_chunks = 0
            except RateBudgetExhausted as e:
                logger.warning(
                    "{} {} budget spent ({}); leaving its boxes due.".format(_LOG_PREFIX, carrier_code, e.scope)
                )
                summary.budget_stopped.append(carrier_code)
                break
            except base.CarrierNotConfigured:
                summary.skipped_carriers.append(carrier_code)
                break
            except Exception as e:
                if not getattr(e, "token_stage", False):  # a token failure made no Track call
                    summary.calls += 1
                status = _failure_status(e)
                logger.warning(
                    "{} {} call failed for {} number(s): {}".format(
                        _LOG_PREFIX, carrier_code, len(batch), type(e).__name__
                    )
                )
                if getattr(e, "stops_carrier", False):  # auth error or 429: leave the rest of its boxes for later
                    summary.failed += len(batch)
                    mark_failed(batch_boxes, now)
                    summary.carriers_stopped.append(carrier_code)
                    break
                rejected = provider.max_batch > 1 and status is not None and 400 <= status < 500
                if rejected and len(batch) > 1:
                    # The carrier refused the whole request: split it (breadth first) so one bad number cannot fail
                    # the others every hour. A carrier that refuses everything is left alone: stop when both halves
                    # of the first split are refused too, or after 3 whole chunks refused in a row.
                    mark_failed(batch_boxes, now)
                    if whole_chunk:
                        rejected_chunks += 1
                    if first_half:
                        first_halves_rejected += 1
                    if rejected_chunks >= MAX_CONSECUTIVE_FAILURES or first_halves_rejected >= 2:
                        summary.carriers_stopped.append(carrier_code)
                        break
                    half = len(batch) // 2
                    first = whole_chunk and not first_split_done
                    first_split_done = first_split_done or first
                    pending.append((batch[:half], False, first))
                    pending.append((batch[half:], False, first))
                    continue
                if rejected and any(
                    "TRACKINGNUMBER" in str(code).upper().replace(".", "").replace("_", "")
                    for code in getattr(e, "error_codes", ())
                ):
                    # One number, and the error names the tracking number: the carrier does not accept this number.
                    results = {batch[0]: base.TrackingResult(tracking_number=batch[0], status=base.STATUS_NOT_FOUND)}
                else:
                    # A transport failure, a refusal that does not name the number, or a lone refused request: a
                    # failure, never a not_found count.
                    summary.failed += len(batch)
                    mark_failed(batch_boxes, now)
                    consecutive_failures += 1
                    if first_half:
                        first_halves_rejected += 1 if rejected else 0
                    if consecutive_failures >= MAX_CONSECUTIVE_FAILURES or first_halves_rejected >= 2:
                        summary.carriers_stopped.append(carrier_code)
                        break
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
                    if changed or pkg.carrier_stopped_at is not None:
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
        numbers.setdefault(pkg.carrier_code, set()).add(_number(pkg))
    calls = {}
    for carrier_code, found in numbers.items():
        provider = registry.provider_for(carrier_code)
        size = provider.max_batch if provider else 1
        calls[carrier_code] = {"numbers": len(found), "requests": -(-len(found) // size)}
    return {"boxes": len(boxes), "carriers": calls}


def recompute_orders(apply: bool, batch_size: int = 100) -> typing.Dict[str, int]:
    """Re-run the rollup of every order of a tracked company that holds a UPS/FedEx box, with NO carrier call: what to
    run after switching ``CARRIER_TRACKING_ENABLED`` (the rollup reads the carrier fields only while it is on).
    ``apply`` False counts only and writes nothing. Owners go in batches of ``batch_size``, one rollup each; a failing
    one is logged and skipped."""
    now = timezone.now()
    boxes = src_models.OrderPackage.objects.filter(carrier_code__in=registry.tracked_carrier_codes()).only(
        "company_id", "purchase_order_id", "external_purchase_order_id"
    )
    rows = list(boxes)
    tracked = _tracked_company_ids(b.company_id for b in rows)
    owners = sorted(
        {_owner(b) for b in rows if b.company_id in tracked and (b.purchase_order_id or b.external_purchase_order_id)}
    )
    result = {"orders": len(owners), "recomputed": 0, "failed": 0}
    if not apply:
        return result
    for i in range(0, len(owners), batch_size):
        for owner in owners[i : i + batch_size]:
            try:
                rerun_rollup(owner, now)
                result["recomputed"] += 1
            except Exception:
                result["failed"] += 1
                logger.exception("{} Recompute failed for {} {}; continuing.".format(_LOG_PREFIX, owner[0], owner[1]))
    return result


CATCH_UP_REASONS = ("expired", "delivered")


def catch_up_candidates(
    company_id: int, days: int, now: typing.Optional[datetime.datetime] = None
) -> typing.List[src_models.OrderPackage]:
    """Stopped UPS/FedEx boxes of one tracked company that the carrier was never asked about: stopped ``expired``
    (older than the 30-day window) or ``delivered`` (by the distributor), first seen or shipped within ``days``."""
    now = now or timezone.now()
    if not _tracked_company_ids([company_id]):
        return []
    since = now - datetime.timedelta(days=days)
    boxes = src_models.OrderPackage.objects.filter(
        company_id=company_id,
        carrier_code__in=_configured_carrier_codes(),
        carrier_stopped_reason__in=CATCH_UP_REASONS,
        carrier_checked_at__isnull=True,
        tracking_number__isnull=False,
    ).filter(Q(ship_date__gte=since.date()) | Q(ship_date__isnull=True, created_at__gte=since))
    return [b for b in boxes.order_by("id") if valid_number(b.tracking_number)]


def catch_up(company_id: int, days: int, now: typing.Optional[datetime.datetime] = None) -> RunSummary:
    """One-off: ask the carrier ONCE about each ``catch_up_candidates`` box and write the answer (status, delivered
    time, scan events), then re-run the owners' rollups. The boxes stay stopped (``apply_result`` stops a delivered
    box as ``delivered`` and an old one as ``expired``), so the regular run never selects them again. A failed request
    leaves its boxes unchecked, so running it again retries them. No per-company cap; carrier budgets still apply."""
    now = now or timezone.now()
    summary = RunSummary()
    boxes = catch_up_candidates(company_id, days, now)
    summary.boxes_selected = len(boxes)
    groups: typing.Dict[typing.Tuple[str, str], typing.List[src_models.OrderPackage]] = {}
    for pkg in boxes:
        groups.setdefault((pkg.carrier_code, _number(pkg)), []).append(pkg)
    summary.numbers = len(groups)
    by_carrier: typing.Dict[str, typing.List[str]] = {}
    for carrier_code, number in groups:
        by_carrier.setdefault(carrier_code, []).append(number)

    owners_to_roll: typing.Set[typing.Tuple[str, int]] = set()
    for carrier_code, numbers in by_carrier.items():
        provider = registry.provider_for(carrier_code)
        if provider is None or not provider.is_configured():
            summary.skipped_carriers.append(carrier_code)
            continue
        for batch in _chunks(numbers, provider.max_batch):
            try:
                results = provider.track(batch)
                summary.calls += 1
            except RateBudgetExhausted as e:
                logger.warning("{} {} budget spent ({}); catch-up stops.".format(_LOG_PREFIX, carrier_code, e.scope))
                summary.budget_stopped.append(carrier_code)
                break
            except Exception as e:
                summary.failed += len(batch)
                logger.warning(
                    "{} catch-up {} call failed for {} number(s): {}".format(
                        _LOG_PREFIX, carrier_code, len(batch), type(e).__name__
                    )
                )
                if getattr(e, "stops_carrier", False):
                    summary.carriers_stopped.append(carrier_code)
                    break
                continue
            for number in batch:
                result = results.get(number)
                if result is None:
                    summary.failed += 1
                    continue
                if result.status == base.STATUS_NOT_FOUND:
                    summary.not_found += 1
                for pkg in groups[(carrier_code, number)]:
                    reason = pkg.carrier_stopped_reason
                    try:
                        with transaction.atomic():
                            changed, created = apply_result(pkg, provider.key, result, now)
                            if pkg.carrier_stopped_at is None:
                                # Distributor-delivered but recent and still moving per the carrier: keep it stopped
                                # as it was; the distributor's delivered stands.
                                _stop(pkg, now, reason)
                    except Exception:
                        summary.failed += 1
                        logger.exception("{} Could not store the answer for package_id={}".format(_LOG_PREFIX, pkg.id))
                        continue
                    summary.updated += 1
                    summary.events_created += created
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
