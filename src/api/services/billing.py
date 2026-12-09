"""
Billing service for Stripe subscriptions, portal, checkout, and usage tracking.
"""
import logging
from datetime import datetime, timezone
from typing import Optional

import stripe
from django.conf import settings
from django.db.models import Q
from django.utils import timezone as django_tz

from src import models as src_models
from src.api.services import feature_flags

logger = logging.getLogger(__name__)

ACTIVE_STATUSES = {"active", "trialing"}
DISPLAYABLE_STATUSES = {"active", "trialing", "past_due"}

# Shared error code for every plan-tier gate (distributor connections, seats, PO checkout) so
# the frontend can branch on one constant regardless of which endpoint blocked the request.
# integrations.CONNECTION_ERROR_PLAN_LIMIT_REACHED references this same value.
PLAN_LIMIT_ERROR_CODE = "plan_limit_reached"


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _api_key() -> Optional[str]:
    key = getattr(settings, "STRIPE_SECRET_KEY", None)
    if not key:
        logger.error("STRIPE_SECRET_KEY not configured")
    return key


def _plan_key(company: src_models.Company) -> str:
    """Which PLANS key applies: the company's Stripe plan_id if actively subscribed, else
    "scout" (the free tier — replaces the old None-key convention on PLAN_LIMITS)."""
    plan_id = company.subscription_plan if company.subscription_status in ACTIVE_STATUSES else None
    return plan_id or "scout"


def _plan_entry(plan_key: str) -> dict:
    plans = getattr(settings, "PLANS", {})
    return plans.get(plan_key, plans.get("scout", {}))


def _plan_features(plan_key: str) -> dict:
    return _plan_entry(plan_key).get("features", {})


def _plan_name(plan_key: str) -> str:
    return _plan_entry(plan_key).get("name", plan_key.title())


def _product_to_plan_map() -> dict:
    plans = getattr(settings, "PLANS", {})
    return {entry["stripe_product_id"]: plan_id for plan_id, entry in plans.items() if entry.get("stripe_product_id")}


def _sync_company_subscription(company: src_models.Company, sub: dict) -> None:
    """Write Stripe subscription state to the Company record."""
    product_to_plan = _product_to_plan_map()
    items = sub.get("items", {}).get("data", [])
    plan_id = None
    if items:
        price_obj = items[0].get("price", {})
        product_ref = price_obj.get("product")
        product_id = product_ref if isinstance(product_ref, str) else getattr(product_ref, "id", None)
        plan_id = product_to_plan.get(product_id)

    period_end_ts = sub.get("current_period_end")
    period_end = None
    if period_end_ts:
        period_end = datetime.fromtimestamp(period_end_ts, tz=timezone.utc)

    # Captured BEFORE the overwrite below: it is how the restore hook tells "this payment just
    # upgraded a downgraded / comp'd-trial company" from "an ordinary renewal".
    previous_status = company.subscription_status

    company.subscription_id = sub.get("id")
    company.subscription_plan = plan_id
    company.subscription_status = sub.get("status")
    company.subscription_period_end = period_end
    # A real Stripe subscription is now the source of truth -- clear any comp'd-trial marker so
    # demote_expired_trials.py leaves this company alone.
    company.manual_trial_granted_at = None
    company.save(
        update_fields=[
            "subscription_id",
            "subscription_plan",
            "subscription_status",
            "subscription_period_end",
            "manual_trial_granted_at",
        ]
    )

    # Upgrade restore (see plan_lifecycle): a real subscription un-pauses every paused distributor
    # and suspended member. invoice.payment_succeeded re-syncs on EVERY renewal, so the guard keeps
    # the common case a no-op: only a company that was downgraded, was on a comp'd trial, or still
    # carries a kept-distributors choice has anything to restore (restore clears that choice, so
    # the guard goes false right after).
    if company.subscription_status in ACTIVE_STATUSES and (
        previous_status in ("downgraded", "trialing") or company.keep_integration_ids is not None
    ):
        # Imported here: plan_lifecycle imports this module for the plan limits.
        from src.api.services import plan_lifecycle

        try:
            plan_lifecycle.restore_company(company.id, notify_upgrade=previous_status == "downgraded")
        except Exception:
            # The subscription state above is already saved; a failed restore must not fail the
            # webhook (Stripe would retry a 500 against state that is already correct). The next
            # payment event or an admin override re-runs it -- restore_company is idempotent.
            logger.exception("Plan restore failed after subscription sync for company_id=%s", company.id)


def _is_comp_downgraded(company: src_models.Company) -> bool:
    """A company downgraded from a comp'd trial (plan_lifecycle): status "downgraded" and never had a
    Stripe subscription. Stripe's failure/deletion events must not overwrite that state."""
    return company.subscription_status == "downgraded" and not company.subscription_id


def _clear_company_subscription(company: src_models.Company) -> None:
    company.subscription_id = None
    company.subscription_plan = None
    company.subscription_status = "canceled"
    company.subscription_period_end = None
    company.manual_trial_granted_at = None
    company.additional_spaces = None
    company.save(
        update_fields=[
            "subscription_id",
            "subscription_plan",
            "subscription_status",
            "subscription_period_end",
            "manual_trial_granted_at",
            "additional_spaces",
        ]
    )


# ---------------------------------------------------------------------------
# Customer management
# ---------------------------------------------------------------------------


def get_or_create_stripe_customer(company_id: int, email: str, name: str) -> Optional[str]:
    company = src_models.Company.objects.filter(id=company_id).first()
    if not company:
        return None

    if company.stripe_customer_id:
        return company.stripe_customer_id

    if not email or not email.strip():
        logger.error("Email required to create Stripe customer")
        return None

    api_key = _api_key()
    if not api_key:
        return None

    try:
        customer = stripe.Customer.create(
            api_key=api_key,
            email=email,
            name=name or None,
            metadata={"company_id": str(company_id)},
        )
        company.stripe_customer_id = customer.id
        company.save(update_fields=["stripe_customer_id"])
        return customer.id
    except stripe.StripeError as e:
        logger.exception("Stripe customer creation failed: %s", e)
        return None


# ---------------------------------------------------------------------------
# Checkout / Portal
# ---------------------------------------------------------------------------


def create_portal_session(
    company_id: int,
    return_url: str,
    customer_email: str,
    customer_name: str = "",
) -> Optional[str]:
    api_key = _api_key()
    if not api_key:
        return None

    customer_id = get_or_create_stripe_customer(
        company_id=company_id,
        email=customer_email,
        name=customer_name,
    )
    if not customer_id:
        return None

    try:
        session = stripe.billing_portal.Session.create(
            api_key=api_key,
            customer=customer_id,
            return_url=return_url,
        )
        return session.url
    except stripe.StripeError as e:
        logger.exception("Stripe portal session creation failed: %s", e)
        return None


def create_checkout_session(
    company_id: int,
    plan_id: str,
    billing_period: str,
    success_url: str,
    cancel_url: str,
    customer_email: str,
    customer_name: str = "",
    quantity: int = 1,
) -> Optional[str]:
    """
    ``billing_period`` is "monthly" or "annual" — each paid plan has two pre-created Stripe
    Prices (see settings.PLANS), so checkout always references a real Price id rather than
    building price_data inline. ``quantity`` is only meaningful for plan_id="pack" (sold
    per-location via an adjustable-quantity line item); every other plan is always quantity 1.
    """
    api_key = _api_key()
    if not api_key:
        return None

    plans = getattr(settings, "PLANS", {})
    entry = plans.get(plan_id)
    if not entry:
        logger.error("Invalid plan_id: %s", plan_id)
        return None

    price_field = "stripe_price_id_monthly" if billing_period == "monthly" else "stripe_price_id_annual"
    price_id = entry.get(price_field)
    if not price_id:
        logger.error("No Stripe price configured for plan_id=%s billing_period=%s", plan_id, billing_period)
        return None

    customer_id = get_or_create_stripe_customer(
        company_id=company_id,
        email=customer_email,
        name=customer_name,
    )
    if not customer_id:
        return None

    # Only Pack is sold per-unit/location; every other plan is a fixed quantity-1 subscription.
    effective_quantity = quantity if plan_id == "pack" else 1
    line_item: dict = {"price": price_id, "quantity": effective_quantity}
    if plan_id == "pack":
        max_qty = getattr(settings, "PACK_LOCATION_MAX_QUANTITY", 20)
        line_item["adjustable_quantity"] = {"enabled": True, "minimum": 1, "maximum": max_qty}

    try:
        session = stripe.checkout.Session.create(
            api_key=api_key,
            customer=customer_id,
            mode="subscription",
            line_items=[line_item],
            success_url=success_url,
            cancel_url=cancel_url,
            metadata={
                "company_id": str(company_id),
                "plan_id": plan_id,
                "billing_period": billing_period,
            },
        )
        return session.url
    except stripe.StripeError as e:
        logger.exception("Stripe checkout session creation failed: %s", e)
        return None


def switch_comped_trial_plan(company_id: int, plan_id: str) -> tuple[Optional[dict], Optional[str]]:
    """
    Self-serve plan switch for a company on a manually-comp'd trial (``Company.
    manual_trial_granted_at`` set) -- there is no real Stripe subscription behind one of these
    (confirmed live 2026-10-19: zero Stripe subscriptions existed for a comp'd-trial customer who
    was sent to the Billing Portal to "downgrade" and found nothing there to change), so there is
    nothing for the Portal to manage. This changes only ``subscription_plan`` and leaves
    ``subscription_period_end``/``manual_trial_granted_at`` untouched -- picking a different plan
    does not grant or reset trial time, it only changes which plan the existing trial clock
    applies to.

    Refuses (does not silently no-op) when the company is not on a comp'd trial: a company with a
    real Stripe subscription must go through the Portal/Checkout instead, since only Stripe's own
    webhook is allowed to write ``subscription_plan`` for those (see ``_sync_company_subscription``)
    -- writing it here too would race with that and could stick on a stale value.

    Returns (result, error) -- result is None on failure, with error set.
    """
    try:
        company = src_models.Company.objects.get(id=company_id)
    except src_models.Company.DoesNotExist:
        return None, "Company not found"

    if not company.manual_trial_granted_at:
        return None, "This company is not on a comp'd trial -- use the billing portal to change plans."

    plans = getattr(settings, "PLANS", {})
    if plan_id not in plans:
        return None, "Invalid plan_id"

    company.subscription_plan = plan_id
    company.subscription_status = "trialing"
    company.save(update_fields=["subscription_plan", "subscription_status", "updated_at"])

    logger.info("Switched company_id=%s comp'd trial to plan=%s", company_id, plan_id)

    return {
        "company_id": company.id,
        "subscription_plan": company.subscription_plan,
        "subscription_status": company.subscription_status,
        "subscription_period_end": (
            company.subscription_period_end.isoformat() if company.subscription_period_end else None
        ),
    }, None


# ---------------------------------------------------------------------------
# Subscription state (local-first, Stripe as fallback)
# ---------------------------------------------------------------------------


def _space_base(company: src_models.Company) -> int:
    """The allowance before add-ons: the staff base if set, else 5 on a comp'd trial, else 1."""
    if company.space_base_override:
        return company.space_base_override
    # Imported here: plan_lifecycle imports this module for the plan limits.
    from src.api.services import plan_lifecycle

    if plan_lifecycle.plan_state(company) == plan_lifecycle.STATE_TRIALING:
        return settings.COMPED_TRIAL_SPACE_ALLOWANCE
    return 1


def space_allowance(company: src_models.Company) -> int:
    """How many spaces the company may have: its base plus the paid add-ons (null on Scout, comp'd
    trials and cancelled subscriptions, so those get the base only)."""
    return _space_base(company) + (company.additional_spaces or 0)


def spaces_in_use(company_id: int) -> int:
    """The main space counts even before its row exists (it is created on first use)."""
    return max(1, src_models.Space.objects.filter(company_id=company_id).count())


def _space_usage(company: src_models.Company) -> dict:
    return {
        "used": spaces_in_use(company.id),
        "limit": space_allowance(company),
        "base": _space_base(company),
    }


def _space_addon_info(company: src_models.Company, interval: Optional[str] = None) -> dict:
    addon = getattr(settings, "SPACE_ADDON", {})
    return {
        "amount_monthly": addon.get("amount_monthly"),
        "amount_annual": addon.get("amount_annual"),
        "currency": addon.get("currency", "usd"),
        "quantity": company.additional_spaces or 0,
        "interval": interval,
    }


def can_buy_space_addon(company: src_models.Company) -> bool:
    """Whether the company can buy the "additional space" add-on: the multi_spaces flag and an active Stripe
    Tracker or Hunter subscription (not Scout, not a comp'd trial)."""
    return bool(
        company.subscription_id
        and company.subscription_status in ACTIVE_STATUSES
        and _plan_key(company) in ("tracker", "hunter")
        and getattr(settings, "SPACE_ADDON", {}).get("stripe_product_id")
        and feature_flags.company_has_feature(company.id, feature_flags.FEATURE_MULTI_SPACES)
    )


def check_space_limit(company_id: int) -> tuple[bool, str]:
    """
    Check if company can add one more space. Run only when a space is created: spaces over the
    allowance (a converted comp'd trial, a lowered add-on) stay and keep working, only adding is refused.
    Returns (allowed: bool, reason: str).
    """
    company_id = billing_company_id(company_id)
    company = src_models.Company.objects.filter(id=company_id).first()
    if not company:
        return False, "Company not found"

    used = spaces_in_use(company_id)
    limit = space_allowance(company)
    if used >= limit:
        return False, f"Space limit reached ({used}/{limit}). Add more spaces to create another."
    return True, ""


def _live_price_display(company: src_models.Company, plan_key: str) -> tuple[str, Optional[str]]:
    """
    One extra live Stripe call to read the real current price/interval off the company's active
    subscription. Needed because each paid plan now has TWO Prices (monthly/annual) and Company
    doesn't locally cache which one a subscription is on — a static settings lookup alone can't
    tell "$40/mo" (annual, effective) from "$49/mo" (monthly). Not a hot path — this only runs on
    a billing-settings page load, unlike check_detail_view_limit. Falls back to the plan's listed
    monthly amount if the live call fails for any reason.
    Returns (price_display, billing_period) where billing_period is "monthly"/"annual"/None.
    """
    entry = _plan_entry(plan_key)
    currency = entry.get("currency", "usd")
    symbol = "€" if currency == "eur" else "$"
    fallback_amount = entry.get("amount_monthly")
    fallback = f"{symbol}{fallback_amount / 100:.2f}/mo" if fallback_amount else "—"

    api_key = _api_key()
    if not api_key or not company.subscription_id:
        return fallback, None

    try:
        sub = stripe.Subscription.retrieve(
            company.subscription_id,
            expand=["items.data.price"],
            api_key=api_key,
        )
        items = sub.get("items", {}).get("data", [])
        if not items:
            return fallback, None
        price_obj = items[0].get("price", {})
        unit_amount = price_obj.get("unit_amount")
        interval = (price_obj.get("recurring") or {}).get("interval")
        billing_period = {"month": "monthly", "year": "annual"}.get(interval)
        if unit_amount is None:
            return fallback, billing_period
        price_currency = price_obj.get("currency", currency)
        price_symbol = "€" if price_currency == "eur" else "$"
        suffix = {"month": "/mo", "year": "/yr"}.get(interval, "")
        return f"{price_symbol}{unit_amount / 100:.2f}{suffix}", billing_period
    except stripe.StripeError as e:
        logger.exception("Failed to fetch live price for company %s: %s", company.id, e)
        return fallback, None


def get_subscription(company_id: int) -> Optional[dict]:
    """
    Return subscription info for the company.
    Reads local DB first (fast); falls back to Stripe API if no local state.
    """
    company = src_models.Company.objects.filter(id=company_id).first()
    if not company:
        return None

    # Use locally cached state if available
    if company.subscription_status and company.subscription_status in DISPLAYABLE_STATUSES:
        plan_key = _plan_key(company)
        price_display, billing_period = (
            _live_price_display(company, plan_key) if plan_key != "scout" else ("Free", None)
        )
        renewal_date = company.subscription_period_end.strftime("%Y-%m-%d") if company.subscription_period_end else None
        result = {
            "plan_id": company.subscription_plan,
            "plan": _plan_name(plan_key),
            "price": price_display,
            "billing_period": billing_period,
            "renewal_date": renewal_date,
            "status": company.subscription_status,
            # Tells the frontend which action is even possible: a comp'd trial (manually granted,
            # no real Stripe subscription behind it -- see Company.manual_trial_granted_at) has
            # nothing for the Billing Portal to manage, so "change plan" must call
            # switch-trial-plan instead of create-portal-session for these. has_stripe_subscription
            # is the inverse check by subscription_id instead, for a company whose comp'd trial
            # already converted to a real one (manual_trial_granted_at is cleared on conversion,
            # see _sync_company_subscription) but this field makes the distinction explicit rather
            # than relying on the frontend inferring it from the trial flag alone.
            "is_comped_trial": bool(company.manual_trial_granted_at),
            "has_stripe_subscription": bool(company.subscription_id),
        }
        if feature_flags.company_has_feature(company.id, feature_flags.FEATURE_MULTI_SPACES):
            result["spaces"] = _space_usage(company)
            result["space_addon"] = _space_addon_info(company, billing_period)
        return result

    if not company.stripe_customer_id:
        return None

    # Fallback: fetch from Stripe and sync locally
    api_key = _api_key()
    if not api_key:
        return None

    try:
        subs = stripe.Subscription.list(
            api_key=api_key,
            customer=company.stripe_customer_id,
            status="all",
            limit=20,
            expand=["data.items.data.price"],
        )
        displayable = [s for s in subs.data if s.get("status") in DISPLAYABLE_STATUSES]
        if not displayable:
            return None

        sub = displayable[0]
        _sync_company_subscription(company, sub)

        # Re-read from updated company
        company.refresh_from_db()
        return get_subscription(company_id)
    except stripe.StripeError as e:
        logger.exception("Stripe subscription fetch failed: %s", e)
        return None


# ---------------------------------------------------------------------------
# Usage tracking
# ---------------------------------------------------------------------------


def _period_start(company: src_models.Company):
    """Return the start of the current billing period."""
    from datetime import timedelta

    now = django_tz.now()
    period_end = company.subscription_period_end
    if period_end and period_end > now:
        return period_end - timedelta(days=30)
    return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def billing_company_id(company_id: int) -> int:
    """The company that is billed for ``company_id``: the parent for a feed tenant (ADR 0002), else the id itself.
    Every plan check below resolves it first, so a caller holding a tenant's id (``connect_provider`` on a space's
    own feed) is judged by the parent's plan. Own feeds are not counted toward the connection limit (spec OQ-6)."""
    parent_id = src_models.Company.objects.values_list("parent_company_id", flat=True).filter(id=company_id).first()
    return parent_id or company_id


def _connected_distributor_count(company_id: int) -> int:
    """Count ACTIVE CompanyProviders rows whose credentials carry a truthy "feed" namespace — the same
    "connected" convention used at integrations.py:282,1553 and parts.py:275,581. Order-only rows
    (feed empty) don't count, and neither do connections paused for plan limits (paused_at set, see
    plan_lifecycle): a downgraded company with 9 paused connections and 2 active ones is at 2/2, so
    it is blocked from connecting more and is not shown as permanently over its cap."""
    creds_list = src_models.CompanyProviders.objects.filter(company_id=company_id, paused_at__isnull=True).values_list(
        "credentials", flat=True
    )
    return sum(1 for c in creds_list if (c or {}).get("feed"))


def _paused_distributor_count(company_id: int) -> int:
    """Feed-connected CompanyProviders rows paused for plan limits (see plan_lifecycle), across the whole family:
    the company's own and its feed tenants'."""
    creds_list = src_models.CompanyProviders.objects.filter(
        Q(company_id=company_id) | Q(company__parent_company_id=company_id), paused_at__isnull=False
    ).values_list("credentials", flat=True)
    return sum(1 for c in creds_list if (c or {}).get("feed"))


def _seat_count(company_id: int) -> int:
    """Active members only: a member suspended for plan limits (suspended_at set) does not count
    against the cap, so a downgraded Scout company with one active admin and five suspended members
    is 1/1 -- full, so a new invite is still blocked -- instead of 6/1."""
    return src_models.UserProfile.objects.filter(company_id=company_id, suspended_at__isnull=True).count()


def get_usage(company_id: int) -> dict:
    """
    Return current billing-period usage vs plan limits: product-view (usage-counted, resets
    monthly), distributor connections and seats (point-in-time counts, not usage-counted — plan
    tier just caps how many can exist, no reset window). Searches are always unlimited.
    """
    company_id = billing_company_id(company_id)
    company = src_models.Company.objects.filter(id=company_id).first()
    if not company:
        return {}

    plan_key = _plan_key(company)
    features = _plan_features(plan_key)
    period_start = _period_start(company)
    period_end = company.subscription_period_end

    detail_views_used = src_models.PartRequestAudit.objects.filter(
        company_id=company_id,
        action="detail",
        created_at__gte=period_start,
    ).count()

    usage = {
        "plan_id": company.subscription_plan,
        "plan": _plan_name(plan_key),
        "period_start": period_start.strftime("%Y-%m-%d"),
        "period_end": period_end.strftime("%Y-%m-%d") if period_end else None,
        # Full boolean/limit feature map for the current plan — lets the FE gate UI proactively
        # (e.g. disable "Add to PO" before the click) instead of only reacting to a 402/400 after
        # the fact, without hardcoding its own plan->feature map that would drift from PLANS.
        "features": features,
        "detail_views": {
            "used": detail_views_used,
            "limit": features.get("detail_views_per_month", 0),
        },
        "distributor_connections": {
            "used": _connected_distributor_count(company_id),
            "limit": features.get("distributor_connections", 0),
        },
        "seats": {
            "used": _seat_count(company_id),
            "limit": features.get("seats", 0),
        },
    }
    if feature_flags.company_has_feature(company_id, feature_flags.FEATURE_MULTI_SPACES):
        usage["spaces"] = _space_usage(company)
        usage["space_addon"] = _space_addon_info(company)
    return usage


def check_detail_view_limit(company_id: int) -> tuple[bool, str]:
    """
    Check if company can view a product detail page.
    Returns (allowed: bool, reason: str).
    -1 limit means unlimited.
    """
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only("subscription_plan", "subscription_status", "subscription_period_end")
        .first()
    )
    if not company:
        return False, "Company not found"

    plan_key = _plan_key(company)
    limit = _plan_features(plan_key).get("detail_views_per_month", 0)

    if limit == -1:
        return True, ""

    period_start = _period_start(company)
    used = src_models.PartRequestAudit.objects.filter(
        company_id=company_id,
        action="detail",
        created_at__gte=period_start,
    ).count()

    if used >= limit:
        return False, f"Monthly product view limit reached for {_plan_name(plan_key)} plan ({used}/{limit})"

    return True, ""


def check_distributor_connection_limit(company_id: int) -> tuple[bool, str]:
    """
    Check if company can connect one more distributor's product feed.
    Returns (allowed: bool, reason: str). -1 limit means unlimited.
    """
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False, "Company not found"

    plan_key = _plan_key(company)
    limit = _plan_features(plan_key).get("distributor_connections", 0)

    # No swapping after a downgrade: a downgraded company that has ANY paused connection has already
    # used its slots (the choice of which to keep is final, see plan_lifecycle), so disconnecting an
    # active distributor must not free a slot for a different one. Disconnecting itself stays allowed.
    if company.subscription_status == "downgraded" and _paused_distributor_count(company_id) > 0:
        return False, (
            "Your other distributors are paused on the {} plan, so connections can't be swapped. "
            "Upgrade to reactivate them or connect more distributors.".format(_plan_name(plan_key))
        )

    if limit == -1:
        return True, ""

    used = _connected_distributor_count(company_id)
    if used >= limit:
        return False, (
            f"Distributor connection limit reached for {_plan_name(plan_key)} plan "
            f"({used}/{limit}). Upgrade to connect more distributors."
        )
    return True, ""


def check_new_own_feed_allowed(company_id: int) -> tuple[bool, str]:
    """
    Whether a company with spaces may connect a NEW own feed (in any space; sharing an existing feed is not
    refused). Refused while the company is downgraded, has any paused connection in its family, or has more
    spaces than its allowance. Returns (allowed: bool, reason: str).
    """
    company_id = billing_company_id(company_id)
    company = src_models.Company.objects.filter(id=company_id).first()
    if not company:
        return False, "Company not found"
    if (
        company.subscription_status == "downgraded"
        or _paused_distributor_count(company_id) > 0
        or spaces_in_use(company_id) > space_allowance(company)
    ):
        return False, (
            "Your plan has paused distributors or has more spaces than it includes, so a new distributor feed "
            "can't be connected. Upgrade, or share a feed that is already connected."
        )
    return True, ""


def check_seat_limit(company_id: int) -> tuple[bool, str]:
    """
    Check if company can add one more user account.
    Returns (allowed: bool, reason: str). -1 limit means unlimited.
    """
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False, "Company not found"

    plan_key = _plan_key(company)
    limit = _plan_features(plan_key).get("seats", 1)
    if limit == -1:
        return True, ""

    used = _seat_count(company_id)
    if used >= limit:
        return False, (
            f"Seat limit reached for {_plan_name(plan_key)} plan ({used}/{limit}). "
            f"Upgrade your plan to add more team members."
        )
    return True, ""


def check_po_checkout_allowed(company_id: int) -> tuple[bool, str]:
    """
    Whether this company's plan allows placing purchase orders in-app at all (Hunter/Pack only).
    Unlike the other checks here, this isn't a usage counter — it's a binary feature gate.
    Returns (allowed: bool, reason: str).
    """
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False, "Company not found"

    plan_key = _plan_key(company)
    if _plan_features(plan_key).get("po_checkout_allowed", False):
        return True, ""
    return False, (
        f"Purchase order checkout isn't available on the {_plan_name(plan_key)} plan. "
        f"Upgrade to Hunter or Pack to place orders in-app."
    )


def has_multi_warehouse_visibility(company_id: Optional[int]) -> bool:
    """
    Whether this company's plan shows the full per-warehouse stock breakdown
    (warehouse_availability) vs only the aggregate warehouse_total_qty. Scout=False, all paid
    plans=True. Used by parts.get_part_detail's inventory block — a display toggle, never
    raises/blocks, so no (bool, str) tuple like the check_* functions above.
    """
    if company_id is None:
        return False
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False
    plan_key = _plan_key(company)
    return bool(_plan_features(plan_key).get("multi_warehouse_visibility", False))


def has_inventory_management(company_id: Optional[int]) -> bool:
    """Whether this company's plan includes Inventory Management (the ShopMonkey inventory sync). A binary plan
    gate; never raises. Callers wanting "may this company use it at all" should use
    src.api.services.inventory_access.company_has_inventory_access, which also honours the per-company flag."""
    if company_id is None:
        return False
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False
    return bool(_plan_features(_plan_key(company)).get("inventory_management", False))


def has_order_tracking(company_id: Optional[int]) -> bool:
    """Whether this company's plan includes order tracking (events, packages, tracking rollups, new response keys):
    Hunter, Pack and a Hunter trial (`_plan_key` counts trialing). The `order_tracking` key exists only in those PLANS
    entries, so Scout/Tracker read False. A binary plan gate; never raises."""
    if company_id is None:
        return False
    company_id = billing_company_id(company_id)
    company = (
        src_models.Company.objects.filter(id=company_id)
        .only(
            "subscription_plan",
            "subscription_status",
        )
        .first()
    )
    if not company:
        return False
    return bool(_plan_features(_plan_key(company)).get("order_tracking", False))


# ---------------------------------------------------------------------------
# Webhook event handlers
# ---------------------------------------------------------------------------


def handle_webhook_event(payload: bytes, sig_header: str) -> tuple[bool, str]:
    """
    Verify Stripe webhook signature and dispatch event to the right handler.
    Returns (success: bool, message: str).
    """
    webhook_secret = getattr(settings, "STRIPE_WEBHOOK_SECRET", None)
    api_key = _api_key()
    if not webhook_secret:
        logger.error("STRIPE_WEBHOOK_SECRET not configured")
        return False, "Webhook secret not configured"

    try:
        event = stripe.Webhook.construct_event(
            payload=payload,
            sig_header=sig_header,
            secret=webhook_secret,
        )
    except stripe.SignatureVerificationError as e:
        logger.warning("Stripe webhook signature verification failed: %s", e)
        return False, "Invalid signature"
    except Exception as e:
        logger.exception("Stripe webhook parsing failed: %s", e)
        return False, "Parse error"

    event_type = event.get("type")
    data_object = event.get("data", {}).get("object", {})

    handlers = {
        "checkout.session.completed": _handle_checkout_completed,
        "customer.subscription.created": _handle_subscription_upsert,
        "customer.subscription.updated": _handle_subscription_upsert,
        "customer.subscription.deleted": _handle_subscription_deleted,
        "invoice.payment_succeeded": _handle_invoice_payment_succeeded,
        "invoice.payment_failed": _handle_invoice_payment_failed,
    }

    handler = handlers.get(event_type)
    if handler:
        try:
            handler(data_object, api_key=api_key)
        except Exception as e:
            logger.exception("Error handling webhook event %s: %s", event_type, e)
            return False, f"Handler error: {e}"
    else:
        logger.debug("Unhandled Stripe event type: %s", event_type)

    return True, "ok"


def _company_by_customer(customer_id: str) -> Optional[src_models.Company]:
    return src_models.Company.objects.filter(stripe_customer_id=customer_id).first()


def _fetch_subscription(sub_id: str, api_key: str) -> Optional[dict]:
    try:
        return stripe.Subscription.retrieve(
            sub_id,
            expand=["items.data.price"],
            api_key=api_key,
        )
    except stripe.StripeError as e:
        logger.exception("Failed to retrieve subscription %s: %s", sub_id, e)
        return None


def _handle_checkout_completed(obj: dict, api_key: str) -> None:
    if obj.get("mode") != "subscription":
        return
    customer_id = obj.get("customer")
    sub_id = obj.get("subscription")
    if not customer_id or not sub_id:
        return

    company = _company_by_customer(customer_id)
    if not company:
        # Try metadata fallback
        meta_company_id = (obj.get("metadata") or {}).get("company_id")
        if meta_company_id:
            company = src_models.Company.objects.filter(id=meta_company_id).first()
            if company and not company.stripe_customer_id:
                company.stripe_customer_id = customer_id
                company.save(update_fields=["stripe_customer_id"])
    if not company:
        logger.warning("checkout.session.completed: no company for customer %s", customer_id)
        return

    sub = _fetch_subscription(sub_id, api_key)
    if sub:
        _sync_company_subscription(company, sub)
        logger.info(
            "checkout.session.completed: synced company %s → plan=%s status=%s",
            company.id,
            company.subscription_plan,
            company.subscription_status,
        )


def _handle_subscription_upsert(obj: dict, api_key: str) -> None:
    customer_id = obj.get("customer")
    company = _company_by_customer(customer_id)
    if not company:
        logger.warning("subscription event: no company for customer %s", customer_id)
        return
    _sync_company_subscription(company, obj)
    logger.info(
        "subscription upsert: company %s → plan=%s status=%s",
        company.id,
        company.subscription_plan,
        company.subscription_status,
    )


def _handle_subscription_deleted(obj: dict, api_key: str) -> None:
    customer_id = obj.get("customer")
    company = _company_by_customer(customer_id)
    if not company:
        logger.warning("subscription.deleted: no company for customer %s", customer_id)
        return
    if _is_comp_downgraded(company):
        # A downgraded comp-trial company has no Stripe subscription to clear; a stray event (e.g. an old
        # subscription of the same customer) must not rewrite its "downgraded" state to "canceled".
        logger.info("subscription.deleted: ignored for downgraded company %s (no subscription).", company.id)
        return
    _clear_company_subscription(company)
    logger.info("subscription.deleted: cleared subscription for company %s", company.id)


def _handle_invoice_payment_succeeded(obj: dict, api_key: str) -> None:
    customer_id = obj.get("customer")
    sub_id = obj.get("subscription")
    company = _company_by_customer(customer_id)
    if not company or not sub_id:
        return

    sub = _fetch_subscription(sub_id, api_key)
    if sub:
        _sync_company_subscription(company, sub)
        logger.info("invoice.payment_succeeded: refreshed subscription for company %s", company.id)


def _handle_invoice_payment_failed(obj: dict, api_key: str) -> None:
    customer_id = obj.get("customer")
    company = _company_by_customer(customer_id)
    if not company:
        return
    if _is_comp_downgraded(company):
        # Same reasoning as _handle_subscription_deleted: nothing to be past due on.
        return
    if company.subscription_status not in (None, "canceled"):
        company.subscription_status = "past_due"
        company.save(update_fields=["subscription_status"])
        logger.info("invoice.payment_failed: marked company %s as past_due", company.id)
