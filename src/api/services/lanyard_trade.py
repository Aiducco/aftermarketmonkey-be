"""Lanyard step 4: a shop's connections and trade history, and the trade proof for Level 3 (Verified trade).

Orders come from three places and each counts once:
- orders placed through AftermarketScout (PurchaseOrder, submitted or later, not cancelled or failed);
- orders the distributor reported (ExternalPurchaseOrder, from the order-history readers);
- order emails read from the shop's connected mailbox (LanyardTradeEvent), unless matched to one of the above.

Level 3 needs Level 2 plus any one proof (build plan "The checks for Levels 3 and 4"): a distributor account
connected 3 months or more, a direct brand's dealer approval, or orders in each of the last 3 months (6 or more). It
holds while there is an order in the last 90 days (LANYARD_TRADE_CURRENT_DAYS), or for 90 days after a dealer approval
(levels review CR-4). Brands only ever see the kind of proof, never suppliers or spend.
"""

import datetime
from decimal import Decimal

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.integrations.orders import history_registry

ACCOUNT_DAYS = 90  # "a distributor account, active for 3 months or more"
ORDER_MONTHS = 3  # "orders in each of the last 3 months"
ORDER_MIN = 6  # "at least 6 in total"
CURRENT_DAYS = settings.LANYARD_TRADE_CURRENT_DAYS  # "at least one order in the last 90 days"
DEALER_CURRENT_DAYS = 90  # a dealer approval keeps trade current this long on its own
HISTORY_MONTHS = 12

PROOF_DEALER = "dealer"
PROOF_ACCOUNT = "distributor_account"
PROOF_ORDERS = "orders"

SOURCE_APP = "aftermarketscout"
SOURCE_DISTRIBUTOR = "distributor"
SOURCE_EMAIL = "email"

HISTORY_AVAILABLE = "available"  # the distributor reports its order history to us
HISTORY_APP_ONLY = "app_only"  # only orders placed through AftermarketScout
HISTORY_NONE = "none"

_REAL_ORDER_STATUSES = [
    src_enums.PurchaseOrderStatus.SUBMITTED.value,
    src_enums.PurchaseOrderStatus.CONFIRMED.value,
    src_enums.PurchaseOrderStatus.PARTIALLY_FULFILLED.value,
    src_enums.PurchaseOrderStatus.FULFILLED.value,
]

# Combined 12-month spend as a range, never an amount.
SPEND_BANDS = [
    (Decimal("1000"), "Under $1k"),
    (Decimal("5000"), "$1k–5k"),
    (Decimal("25000"), "$5k–25k"),
    (Decimal("100000"), "$25k–100k"),
    (None, "$100k+"),
]


def _iso_date(value: datetime.date | None) -> str | None:
    return value.isoformat() if value else None


def spend_band(total: Decimal | None) -> str | None:
    if not total:
        return None
    for limit, label in SPEND_BANDS:
        if limit is None or total < limit:
            return label
    return None


def _today() -> datetime.date:
    return timezone.localdate() if timezone.is_aware(timezone.now()) else timezone.now().date()


# ---------------------------------------------------------------------------------------------------------------------
# Orders, each counted once


def orders(company_id: int, since: datetime.date | None = None) -> list[dict]:
    """[{supplier_key, supplier_name, provider_id, on, amount, source}], oldest first."""
    rows: list[dict] = []
    po_qs = src_models.PurchaseOrder.objects.filter(
        company_id=company_id, status__in=_REAL_ORDER_STATUSES, submitted_at__isnull=False
    ).select_related("company_provider__provider")
    if since:
        po_qs = po_qs.filter(submitted_at__date__gte=since)
    for po in po_qs:
        provider = po.company_provider.provider if po.company_provider_id else None
        rows.append(
            {
                "supplier_key": "p{}".format(provider.id) if provider else "po",
                "supplier_name": provider.name if provider else "Other",
                "provider_id": provider.id if provider else None,
                "on": po.submitted_at.date(),
                "amount": po.total,
                "source": SOURCE_APP,
            }
        )

    # Email orders are left out: Lanyard reads the mailbox itself (counted_email_events below).
    ext_qs = (
        src_models.ExternalPurchaseOrder.objects.filter(company_id=company_id, order_date__isnull=False)
        .exclude(source=src_models.ExternalPurchaseOrder.SOURCE_EMAIL)
        .select_related("company_provider__provider")
    )
    if since:
        ext_qs = ext_qs.filter(order_date__gte=since)
    for order in ext_qs:
        provider = order.company_provider.provider
        rows.append(
            {
                "supplier_key": "p{}".format(provider.id),
                "supplier_name": provider.name,
                "provider_id": provider.id,
                "on": order.order_date,
                "amount": order.total,
                "source": SOURCE_DISTRIBUTOR,
            }
        )

    for event in counted_email_events(company_id, since):
        rows.append(
            {
                "supplier_key": "p{}".format(event.provider_id) if event.provider_id else "d:" + event.sender_domain,
                "supplier_name": event.provider.name if event.provider_id else event.supplier_name,
                "provider_id": event.provider_id,
                "on": event.occurred_on,
                "amount": event.amount,
                "source": SOURCE_EMAIL,
            }
        )
    rows.sort(key=lambda row: row["on"])
    return rows


def counted_email_events(company_id: int, since: datetime.date | None = None) -> list:
    """The email events that count as orders: not matched to a known order, not excluded, not 'other', and only the
    first per order (a confirmation, a ship notice and an invoice for one order are one order)."""
    event_qs = (
        src_models.LanyardTradeEvent.objects.filter(profile__company_id=company_id, matched=False, excluded=False)
        .exclude(kind=src_models.LanyardTradeEvent.KIND_OTHER)
        .select_related("provider")
    )
    if since:
        event_qs = event_qs.filter(occurred_on__gte=since)
    seen: set[tuple] = set()
    counted = []
    for event in event_qs.order_by("occurred_on", "id"):
        key = event.provider_id or event.sender_domain
        dedupe = (key, (event.order_ref or "").strip().upper() or "msg:" + event.message_id)
        if dedupe not in seen:
            seen.add(dedupe)
            counted.append(event)
    return counted


def _month_windows(today: datetime.date, count: int) -> list[tuple[datetime.date, datetime.date]]:
    """Rolling 30-day windows going back from today, newest first: [(start, end_exclusive)]."""
    end = today + datetime.timedelta(days=1)
    windows = []
    for _ in range(count):
        start = end - datetime.timedelta(days=30)
        windows.append((start, end))
        end = start
    return windows


# ---------------------------------------------------------------------------------------------------------------------
# Connections


def _direct_brand_ids() -> set[int]:
    return set(src_models.DirectBrand.objects.values_list("provider_id", flat=True))


def connections(company_id: int) -> dict:
    """The Connections section: distributors, direct brands and the email connection."""
    direct_ids = _direct_brand_ids()
    connected = src_enums.CompanyProviderConnectionStatus.CONNECTED.value
    app_orders = set(
        src_models.PurchaseOrder.objects.filter(company_id=company_id, status__in=_REAL_ORDER_STATUSES).values_list(
            "company_provider_id", flat=True
        )
    )
    distributors = []
    for row in (
        src_models.CompanyProviders.objects.filter(company_id=company_id)
        .exclude(provider_id__in=direct_ids)
        .select_related("provider")
        .order_by("created_at")
    ):
        if history_registry.supports_order_discovery(row.provider.kind):
            history = HISTORY_AVAILABLE
        elif row.id in app_orders:
            history = HISTORY_APP_ONLY
        else:
            history = HISTORY_NONE
        distributors.append(
            {
                "provider_id": row.provider_id,
                "name": row.provider.name,
                "connected_since": row.created_at.isoformat() + "Z" if row.created_at else None,
                "active": bool(row.active and row.status == connected and not row.paused_at),
                "status": (row.status_name or "").lower() or None,
                "history": history,
            }
        )

    brands = []
    for request in (
        src_models.IntegrationRequest.objects.filter(company_id=company_id, provider_id__in=direct_ids)
        .exclude(status=None)
        .select_related("provider")
        .order_by("provider__name")
    ):
        brands.append(
            {
                "provider_id": request.provider_id,
                "name": request.provider.name,
                "status": request.status,
                "dealer_since": (
                    request.decided_at.isoformat() + "Z"
                    if request.status == src_models.IntegrationRequest.STATUS_APPROVED and request.decided_at
                    else None
                ),
            }
        )
    return {"distributors": distributors, "brands": brands}


# ---------------------------------------------------------------------------------------------------------------------
# Level 3


def level3_proof(company_id: int, today: datetime.date | None = None) -> dict:
    """What proves regular trade, if anything, and whether it is current:
    {proof, label, since, current, current_until, last_order_on, months_with_orders, orders_90d, missing}.
    proof is None when nothing qualifies. current (needed to hold Level 3): an order in the last CURRENT_DAYS, or a
    dealer approval less than DEALER_CURRENT_DAYS old; current_until is the last day it holds without a new order."""
    today = today or _today()
    recent = orders(company_id, since=today - datetime.timedelta(days=CURRENT_DAYS * 2))
    last_order_on = max((row["on"] for row in recent), default=None)
    if last_order_on is None:
        latest = orders(company_id)
        last_order_on = latest[-1]["on"] if latest else None
    current = bool(last_order_on and (today - last_order_on).days <= CURRENT_DAYS)

    windows = _month_windows(today, ORDER_MONTHS)
    in_windows = [sum(1 for row in recent if start <= row["on"] < end) for start, end in windows]
    months_with_orders = sum(1 for count in in_windows if count)
    orders_90d = sum(in_windows)

    proof = label = since = None
    direct_ids = _direct_brand_ids()
    dealer = (
        src_models.IntegrationRequest.objects.filter(
            company_id=company_id,
            provider_id__in=direct_ids,
            status=src_models.IntegrationRequest.STATUS_APPROVED,
        )
        .select_related("provider")
        .order_by("decided_at")
        .first()
    )
    cutoff = timezone.now() - datetime.timedelta(days=ACCOUNT_DAYS)
    account = (
        src_models.CompanyProviders.objects.filter(
            company_id=company_id,
            active=True,
            paused_at__isnull=True,
            status=src_enums.CompanyProviderConnectionStatus.CONNECTED.value,
            created_at__lte=cutoff,
        )
        .exclude(provider_id__in=direct_ids)
        .select_related("provider")
        .order_by("created_at")
        .first()
    )
    current_until = last_order_on + datetime.timedelta(days=CURRENT_DAYS) if last_order_on else None
    if dealer:
        proof, label = PROOF_DEALER, "Authorized {} dealer".format(dealer.provider.name)
        since = dealer.decided_at
        # The newest approval counts here: a brand approving the shop is itself recent trade.
        newest = (
            src_models.IntegrationRequest.objects.filter(
                company_id=company_id,
                provider_id__in=direct_ids,
                status=src_models.IntegrationRequest.STATUS_APPROVED,
                decided_at__isnull=False,
            )
            .order_by("-decided_at")
            .values_list("decided_at", flat=True)
            .first()
        )
        if newest:
            approval_until = newest.date() + datetime.timedelta(days=DEALER_CURRENT_DAYS)
            if approval_until >= today:
                current = True
            current_until = max(current_until, approval_until) if current_until else approval_until
    elif account:
        proof = PROOF_ACCOUNT
        label = "Distributor account since {}".format(account.created_at.strftime("%b %Y"))
        since = account.created_at
    elif months_with_orders == ORDER_MONTHS and orders_90d >= ORDER_MIN:
        proof, label = PROOF_ORDERS, "Regular orders, last 3 months"

    missing = []
    if proof is None:
        if months_with_orders < ORDER_MONTHS:
            missing.append(
                {
                    "key": "months",
                    "have": months_with_orders,
                    "need": ORDER_MONTHS,
                    "text": "orders in each of 3 months",
                }
            )
        if orders_90d < ORDER_MIN:
            missing.append({"key": "orders", "have": orders_90d, "need": ORDER_MIN, "text": "orders in 3 months"})
    return {
        "proof": proof,
        "label": label,
        "since": since.isoformat() + "Z" if since else None,
        "current": current,
        "current_until": _iso_date(current_until),
        "last_order_on": _iso_date(last_order_on),
        "months_with_orders": months_with_orders,
        "orders_90d": orders_90d,
        "missing": missing,
    }


# ---------------------------------------------------------------------------------------------------------------------
# Trade history


def history(company_id: int) -> dict:
    """Per supplier for the last 12 months: first and last order, orders per month (oldest first), the spend band
    and where the orders came from. The shop sees all of it; brands never do (step 4)."""
    today = _today()
    since = today - datetime.timedelta(days=30 * HISTORY_MONTHS)
    rows = orders(company_id, since=since)
    first_ever: dict[str, datetime.date] = {}
    for row in orders(company_id):
        first_ever.setdefault(row["supplier_key"], row["on"])
    windows = list(reversed(_month_windows(today, HISTORY_MONTHS)))
    suppliers: dict[str, dict] = {}
    for row in rows:
        entry = suppliers.setdefault(
            row["supplier_key"],
            {
                "key": row["supplier_key"],
                "name": row["supplier_name"],
                "provider_id": row["provider_id"],
                "orders": 0,
                "last_order_on": None,
                "by_month": [0] * HISTORY_MONTHS,
                "sources": set(),
                "_spend": Decimal("0"),
            },
        )
        entry["orders"] += 1
        entry["last_order_on"] = row["on"]
        entry["sources"].add(row["source"])
        entry["_spend"] += row["amount"] or Decimal("0")
        for index, (start, end) in enumerate(windows):
            if start <= row["on"] < end:
                entry["by_month"][index] += 1
                break
    result = []
    for key, entry in suppliers.items():
        result.append(
            {
                "key": key,
                "name": entry["name"],
                "provider_id": entry["provider_id"],
                "first_order_on": _iso_date(first_ever.get(key)),
                "last_order_on": _iso_date(entry["last_order_on"]),
                "orders": entry["orders"],
                "by_month": entry["by_month"],
                "spend_band": spend_band(entry["_spend"]),
                "sources": sorted(entry["sources"]),
            }
        )
    result.sort(key=lambda item: item["last_order_on"] or "", reverse=True)
    return {
        "suppliers": result,
        "months": [start.isoformat() for start, _ in windows],
        "level3": level3_proof(company_id, today),
    }


def trade_payload(company_id: int, user: auth_models.User) -> dict:
    """GET lanyard/trade/: any member of the shop can read it."""
    del user
    return history(company_id)
