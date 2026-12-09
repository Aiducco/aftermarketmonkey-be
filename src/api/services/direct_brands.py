import datetime
import decimal
import logging
import typing

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.core import exceptions as django_exceptions
from django.core import validators as django_validators
from django.core.cache import cache
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from src import constants as src_constants
from src import enums as src_enums
from src import models as src_models
from src.api.services import billing as billing_services
from src.api.services import integrations as integrations_services
from src.api.services import lanyard as lanyard_services
from src.api.services import lanyard_certificates, lanyard_sharing
from src.domain import lanyard_lookups
from src.integrations.services import notifications as notifications_services

logger = logging.getLogger(__name__)

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_FOUND = "not_found"
ERROR_BRAND_ACCESS_DENIED = "brand_access_denied"
ERROR_INVALID_STATUS = "invalid_status"
ERROR_BRAND_NOT_CONFIGURED = "brand_not_configured"
ERROR_INVALID_RANGE = "invalid_range"
ERROR_INVALID_FIELD = "invalid_field"
ERROR_PLAN_LIMIT = billing_services.PLAN_LIMIT_ERROR_CODE
# Approval of a shop at its distributor cap: 400 with this code (the shop's own request at its cap is 402).
ERROR_SHOP_PLAN_LIMIT = "shop_plan_limit"

ERROR_ACCESS_REQUIRED = "direct_brand_access_required"
_HOUSE_COMPANY_CACHE_KEY = "direct_brand_house_company:{}"
_HOUSE_COMPANY_CACHE_SECONDS = 600
_BRAND_PROVIDER_CACHE_KEY = "direct_brand_provider_for_brand:{}"
_BRAND_PROVIDER_CACHE_SECONDS = 600
_NO_DIRECT_BRAND = 0

# The wire value of DirectBrandAccess.status when there is no request row and no connection.
ACCESS_NONE = "none"


class DirectBrandError(Exception):
    """A refused direct brand call. ``status`` is the HTTP status the view answers with."""

    def __init__(
        self, message: str, error_code: str, status: int, upgrade_required: bool = False, field: str | None = None
    ):
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.status = status
        self.upgrade_required = upgrade_required
        self.field = field


def _iso(value) -> str | None:
    return value.isoformat() if value else None


_POLICY_MONEY_FIELDS = ("free_shipping_threshold", "standard_shipping_fee", "expedited_shipping_fee")
_POLICY_TEXT_LIMITS = {"expedited_label": 100, "handling_time": 200, "transit_time": 200, "notes": 2000}
_POLICY_MAX_MONEY = decimal.Decimal("10000")
_ORDER_EMAIL_MAX_LENGTH = 255


def shipping_policy_payload(direct_brand: src_models.DirectBrand) -> dict:
    """ShippingPolicy for a direct brand: the stored JSON with defaults for every missing key (money null, text "",
    confirmed false, updated_at null). The one place the shape is built."""
    stored = direct_brand.shipping_policy if isinstance(direct_brand.shipping_policy, dict) else {}
    payload: dict = {name: stored.get(name) for name in _POLICY_MONEY_FIELDS}
    for name in _POLICY_TEXT_LIMITS:
        payload[name] = stored.get(name) or ""
    payload["confirmed"] = bool(stored.get("confirmed"))
    payload["updated_at"] = stored.get("updated_at") or None
    return payload


def _feed_connection(company_id: int, provider_id: int) -> src_models.CompanyProviders | None:
    """The company's active connection to the provider that carries a feed (house and brand companies have one
    without a request row, approved shops get one on approval)."""
    for cp in src_models.CompanyProviders.objects.filter(company_id=company_id, provider_id=provider_id, active=True):
        if (cp.credentials or {}).get("feed"):
            return cp
    return None


def is_direct_brand_connection(cp: src_models.CompanyProviders) -> bool:
    """Whether the connection's provider kind is a direct brand (catalog constants, no query when provider is loaded)."""
    return bool((src_constants.catalog_entry_for_kind(cp.provider.kind) or {}).get("direct_brand"))


def is_direct_brand_provider(provider_id: int) -> bool:
    """Same as is_direct_brand_connection, for a provider id (one query; for refusal paths only)."""
    kind = src_models.Providers.objects.filter(id=provider_id).values_list("kind", flat=True).first()
    return bool(kind is not None and (src_constants.catalog_entry_for_kind(kind) or {}).get("direct_brand"))


def _usable(cp: src_models.CompanyProviders) -> bool:
    return bool(cp.active and (cp.credentials or {}).get("feed") and cp.paused_at is None)


def _house_company_id(provider_id: int) -> int | None:
    """The house company that holds the brand's shared price rows (DirectBrand, cached 10 minutes); None if unset."""
    key = _HOUSE_COMPANY_CACHE_KEY.format(provider_id)
    try:
        house_id = cache.get(key)
    except Exception:
        logger.exception("house company cache read failed for provider %s", provider_id)
        house_id = None
    if house_id is None:
        # A savepoint, so a failing read cannot leave the caller's transaction aborted (fail closed, never a 500).
        with transaction.atomic():
            house_id = (
                src_models.DirectBrand.objects.filter(provider_id=provider_id)
                .values_list("house_company_id", flat=True)
                .first()
            )
        if house_id is not None:
            try:
                cache.set(key, house_id, _HOUSE_COMPANY_CACHE_SECONDS)
            except Exception:
                logger.exception("house company cache write failed for provider %s", provider_id)
    return house_id


def direct_brand_provider_id_for_brand(brand_id: int | None) -> int | None:
    """Providers.id of the direct brand the catalog brand is linked to (BrandProviders), cached 10 minutes; None when
    the brand is not a direct brand's or on any failure (the audit tag is then left NULL)."""
    if not brand_id:
        return None
    try:
        key = _BRAND_PROVIDER_CACHE_KEY.format(brand_id)
        cached = cache.get(key)
        if cached is not None:
            return cached or None
        # A savepoint, so a failing read cannot leave the caller's transaction aborted.
        with transaction.atomic():
            provider_id = (
                src_models.BrandProviders.objects.filter(
                    brand_id=brand_id, provider__kind__in=src_constants.direct_brand_kind_values()
                )
                .order_by("provider_id")
                .values_list("provider_id", flat=True)
                .first()
            )
        cache.set(key, provider_id or _NO_DIRECT_BRAND, _BRAND_PROVIDER_CACHE_SECONDS)
        return provider_id
    except Exception:
        logger.exception("direct_brand_provider_id_for_brand failed for brand %s", brand_id)
        return None


def direct_brand_provider_id_for_results(results: typing.Iterable[typing.Mapping] | None) -> int | None:
    """The first direct-brand provider id among the brands of search result rows (each carries ``brand_id``), else None."""
    try:
        for brand_id in dict.fromkeys(row.get("brand_id") for row in results or []):
            provider_id = direct_brand_provider_id_for_brand(brand_id)
            if provider_id:
                return provider_id
    except Exception:
        logger.exception("direct_brand_provider_id_for_results failed")
    return None


def pricing_company_id(cp: src_models.CompanyProviders) -> int | None:
    """The company whose ProviderPartCompanyPricing rows price this connection. A non-direct-brand connection: its
    own company (no query). A direct-brand one: the house company, only while the connection is active, feed-set and
    unpaused. Any failure or missing row is None, which callers treat as "no cost" (fail closed)."""
    try:
        if not is_direct_brand_connection(cp):
            return cp.company_id
        if not _usable(cp):
            return None
        return _house_company_id(cp.provider_id)
    except Exception:
        logger.exception("pricing_company_id failed for company_provider %s", getattr(cp, "id", None))
        return None


def order_recipient(cp: src_models.CompanyProviders) -> str:
    """The address a direct brand's purchase orders go to (DirectBrand.order_email, read at call time). Raises
    ValueError unless the connection is active, feed-set and unpaused and the address is set."""
    if not _usable(cp):
        raise ValueError("Access to this brand is not active for this connection.")
    try:
        with transaction.atomic():  # a savepoint: a failing read must not abort the caller's transaction
            order_email = (
                src_models.DirectBrand.objects.filter(provider_id=cp.provider_id)
                .values_list("order_email", flat=True)
                .first()
            )
    except Exception:
        logger.exception("order_recipient failed for company_provider %s", cp.id)
        raise ValueError("The brand's order email could not be read.")
    order_email = (order_email or "").strip()
    if not order_email:
        raise ValueError("The brand has no order email configured.")
    return order_email


def require_active_access(cp: src_models.CompanyProviders, master_part_id: int | None = None) -> None:
    """Gate for cart and ordering on a direct-brand connection: re-reads the row under a lock (inside the caller's
    transaction) and refuses unless it is active, feed-set, unpaused and, when ``master_part_id`` names a part the
    brand lists, the house price row exists. A no-op for every other kind."""
    from src.api.services import purchase_orders as purchase_orders_services

    if not is_direct_brand_connection(cp):
        return
    refusal = purchase_orders_services.PurchaseOrderServiceError(
        "Access to this brand is not active for your company.", error_code=ERROR_ACCESS_REQUIRED
    )
    with transaction.atomic():
        fresh = src_models.CompanyProviders.objects.select_for_update().filter(id=cp.id).first()
        if fresh is None or not _usable(fresh):
            raise refusal
        if master_part_id is not None:
            provider_part = (
                src_models.ProviderPart.objects.filter(master_part_id=master_part_id, provider_id=cp.provider_id)
                .values("id", "is_discontinued")
                .first()
            )
            if provider_part is not None:
                provider_part_id = provider_part["id"]
                house_id = _house_company_id(cp.provider_id)
                if (
                    provider_part["is_discontinued"]
                    or house_id is None
                    or not src_models.ProviderPartCompanyPricing.objects.filter(
                        provider_part_id=provider_part_id, company_id=house_id
                    ).exists()
                ):
                    raise refusal


def _access_payload(
    request_row: src_models.IntegrationRequest | None, connection: src_models.CompanyProviders | None
) -> dict:
    """DirectBrandAccess: approved whenever a feed-set connection exists, else from the request row, else none."""
    if connection is not None:
        status = src_models.IntegrationRequest.STATUS_APPROVED
    elif request_row is not None and request_row.status:
        status = request_row.status
    else:
        status = ACCESS_NONE
    # A legacy "notify me" row has no status and carries no request dates.
    has_request = request_row is not None and bool(request_row.status)
    return {
        "status": status,
        "requested_at": _iso(request_row.requested_at) if has_request else None,
        "decided_at": _iso(request_row.decided_at) if has_request else None,
        "decline_reason": request_row.decline_reason if has_request else None,
        # Only an approved shop sees the number its brand assigned it.
        "dealer_account_number": (
            request_row.dealer_account_number
            if request_row is not None and status == src_models.IntegrationRequest.STATUS_APPROVED
            else None
        ),
    }


def _empty_policy() -> dict:
    return shipping_policy_payload(src_models.DirectBrand())


def _direct_brand_providers() -> list[src_models.Providers]:
    kinds = [entry["kind"].value for entry in src_constants.PROVIDER_CATALOG if entry.get("direct_brand")]
    return list(src_models.Providers.objects.filter(kind__in=kinds).order_by("id"))


def catalog(company_id: int) -> list[dict]:
    """DirectBrandCatalogItem for every direct-brand provider with a Providers row, with the company's access."""
    items = []
    configs = {db.provider_id: db for db in src_models.DirectBrand.objects.all()}
    certificates = lanyard_certificates.certificate_status_by_provider(company_id)
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    shared = (
        set(profile.shares.filter(revoked_at__isnull=True).values_list("provider_id", flat=True)) if profile else set()
    )
    questions = lanyard_sharing.open_questions_by_provider(company_id)
    for provider in _direct_brand_providers():
        direct_brand = configs.get(provider.id)
        entry = integrations_services._get_catalog_entry_for_provider(provider.id) or {}
        request_row = src_models.IntegrationRequest.objects.filter(company_id=company_id, provider=provider).first()
        connection = _feed_connection(company_id, provider.id)
        items.append(
            {
                "provider_id": provider.id,
                "name": provider.name,
                "display_name": src_constants.PROVIDER_DISPLAY_NAMES.get(provider.kind_name or "")
                or provider.name
                or provider.kind_name,
                "description": entry.get("description", ""),
                "icon_url": entry.get("icon_url") or None,
                "brands": list((entry.get("product_lines") or {}).values()),
                "access": _access_payload(request_row, connection),
                "company_provider_id": connection.id if connection else None,
                "shipping_policy": shipping_policy_payload(direct_brand) if direct_brand else _empty_policy(),
                # Lanyard resale certificate to this brand: signed, more_states, awaiting_signed_copy, or none.
                "certificate_status": certificates.get(provider.id, "none"),
                # Lanyard: the level the brand asks for, whether the shop shares with it, and an unanswered question.
                "lanyard": {
                    "min_level": direct_brand.lanyard_min_level if direct_brand else 0,
                    "shared": provider.id in shared,
                    "open_question": provider.id in questions,
                },
            }
        )
    return items


def _require_company_admin(company_id: int, user: auth_models.User) -> None:
    """Admin check from the DB (never from the token)."""
    is_admin = src_models.UserProfile.objects.filter(
        user_id=user.id, company_id=company_id, is_company_admin=True, suspended_at__isnull=True
    ).exists()
    if not is_admin:
        raise DirectBrandError("Only a company admin can request access", ERROR_ADMIN_REQUIRED, 403)


def _send_request_received_email(
    direct_brand: src_models.DirectBrand | None,
    provider: src_models.Providers,
    company: src_models.Company,
    user: auth_models.User,
) -> None:
    context = {
        "shop_name": company.name,
        "brand_name": provider.name,
        "city": company.city or "-",
        "state": company.state_province or "-",
        "contact_name": user.get_full_name() or user.username,
        "contact_email": user.email,
        "app_url": "{}/brand-portal".format(settings.FRONTEND_BASE_URL.rstrip("/")),
    }
    try:
        if direct_brand is None:
            notifications_services.send_staff_notice(
                "Direct brand {}: access request without configuration".format(provider.name),
                ["{}: {}".format(k, v) for k, v in context.items()],
            )
        else:
            notifications_services.send_brand_users_email(
                direct_brand, src_enums.NotificationEmailType.DIRECT_BRAND_REQUEST_RECEIVED, context
            )
    except Exception:
        # The request is already saved; a mail failure must not surface as an error to the shop.
        logger.exception(
            "Could not send the access request email for company_id=%s provider=%s", company.id, provider.id
        )


def _lanyard_error(e: lanyard_certificates.LanyardError) -> DirectBrandError:
    return DirectBrandError(e.message, e.error_code, e.status, field=e.field)


def share_requirements(company_id: int, user: auth_models.User, provider_id: int) -> dict:
    """LanyardShareRequirements for asking this brand (its minimum, what is missing, the preview)."""
    try:
        return lanyard_sharing.requirements(company_id, user, provider_id)
    except lanyard_certificates.LanyardError as e:
        raise _lanyard_error(e)


def request_access(
    company_id: int, user: auth_models.User, provider_id: int, share: bool = False, message: str | None = None
) -> dict:
    """
    A shop admin asks a direct brand for access. none/declined/revoked -> pending (emails the brand after commit),
    pending stays pending and approved stays approved (no change, no email). Returns DirectBrandAccess.
    ``share``: the shop shares its Lanyard with the brand (with ``message``), in the same transaction; a shop already
    pending or approved can share this way too. A brand's minimum Lanyard level gates only new requests.
    Raises DirectBrandError: 403 admin_required, 404 not_found, 402 plan_limit_reached (shop at its distributor cap),
    409 lanyard_required (below the brand's minimum, or not sharing with a brand that has one), 409
    lanyard_not_submitted (sharing a Lanyard not yet submitted).
    """
    _require_company_admin(company_id, user)
    lanyard_on = bool(settings.LANYARD_ENABLED)  # off: a plain request, no sharing and no minimum
    share = share and lanyard_on

    provider = src_models.Providers.objects.filter(id=provider_id).first()
    if not provider or not integrations_services.is_direct_brand_provider(provider_id):
        raise DirectBrandError("Direct brand not found", ERROR_NOT_FOUND, 404)

    with transaction.atomic():
        request_row, _created = src_models.IntegrationRequest.objects.get_or_create(
            company_id=company_id, provider=provider
        )
        # Lock after get_or_create (it is safe under a race through the unique key): two concurrent requests
        # serialise here and the second one sees pending.
        request_row = src_models.IntegrationRequest.objects.select_for_update().get(pk=request_row.pk)
        connection = _feed_connection(company_id, provider_id)

        direct_brand = (
            src_models.DirectBrand.objects.select_related("provider", "brand_company").filter(provider=provider).first()
        )
        try:
            if share:
                lanyard_sharing.share(company_id, user, provider_id, message)
            if connection is not None or request_row.status in (
                src_models.IntegrationRequest.STATUS_PENDING,
                src_models.IntegrationRequest.STATUS_APPROVED,
            ):
                return _access_payload(request_row, connection)
            if lanyard_on:
                lanyard_sharing.check_minimum(company_id, user, direct_brand, shared=share)
        except lanyard_certificates.LanyardError as e:
            raise _lanyard_error(e)

        # Null (legacy "notify me" row), declined or revoked. A shop at its cap is refused with the upgrade
        # prompt; raising rolls back a row that get_or_create just made.
        allowed, reason = billing_services.check_distributor_connection_limit(company_id)
        if not allowed:
            raise DirectBrandError(reason, ERROR_PLAN_LIMIT, 402, upgrade_required=True)

        now = timezone.now()
        request_row.status = src_models.IntegrationRequest.STATUS_PENDING
        request_row.requested_by = user
        request_row.requested_at = now
        request_row.updated_at = now
        request_row.decided_at = None
        request_row.decided_by = None
        request_row.decline_reason = None
        request_row.save()

        company = src_models.Company.objects.get(id=company_id)
        transaction.on_commit(lambda: _send_request_received_email(direct_brand, provider, company, user))
        return _access_payload(request_row, None)


def _brand_for_caller(user: auth_models.User) -> src_models.DirectBrand:
    """
    The direct brand the caller works for: their ``UserProfile.company_id``, read from the DB on every call
    (never from the token), must be a ``DirectBrand.brand_company_id``. Any active user of that company passes
    (OQ-15). Raises 403 brand_access_denied.
    """
    company_id = (
        src_models.UserProfile.objects.filter(user_id=user.id, suspended_at__isnull=True)
        .values_list("company_id", flat=True)
        .first()
    )
    direct_brand = (
        src_models.DirectBrand.objects.select_related("provider", "brand_company")
        .filter(brand_company_id=company_id)
        .first()
        if company_id
        else None
    )
    if direct_brand is None:
        raise DirectBrandError("Brand access required", ERROR_BRAND_ACCESS_DENIED, 403)
    return direct_brand


def _settings_payload(direct_brand: src_models.DirectBrand) -> dict:
    updater = direct_brand.settings_updated_by
    return {
        "order_email": direct_brand.order_email or None,
        "shipping_policy": shipping_policy_payload(direct_brand),
        "updated_by": (
            {"name": (updater.get_full_name() or "").strip() or None, "email": updater.email or None}
            if updater
            else None
        ),
        # When any setting was last saved (the row's own timestamp); null until someone saves.
        "updated_at": direct_brand.updated_at.isoformat() if updater and direct_brand.updated_at else None,
        "needed_states": list(direct_brand.needed_states or []),
        "accepts_multistate": direct_brand.accepts_multistate,
        "lanyard_min_level": direct_brand.lanyard_min_level,
    }


def get_settings(user: auth_models.User) -> dict:
    """The caller's brand settings (order email, ShippingPolicy, who last saved). Raises 403 brand_access_denied."""
    direct_brand = _brand_for_caller(user)
    return _settings_payload(direct_brand)


def _invalid_field(field: str, message: str) -> DirectBrandError:
    return DirectBrandError(message, ERROR_INVALID_FIELD, 400, field=field)


def _clean_money(field: str, value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise _invalid_field(field, "Enter an amount")
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
    try:
        amount = decimal.Decimal(str(value))
    except decimal.InvalidOperation:
        raise _invalid_field(field, "Enter an amount")
    if not amount.is_finite() or amount < 0 or amount > _POLICY_MAX_MONEY:
        raise _invalid_field(field, "Enter an amount from 0 to 10000")
    return str(amount.quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP))


def _clean_policy_patch(patch) -> dict:
    if not isinstance(patch, dict):
        raise _invalid_field("shipping_policy", "shipping_policy must be an object")
    editable = set(_POLICY_MONEY_FIELDS) | set(_POLICY_TEXT_LIMITS)
    cleaned = {}
    for name, value in patch.items():
        if name not in editable:
            raise _invalid_field(name, "Unknown field")
        if name in _POLICY_MONEY_FIELDS:
            cleaned[name] = _clean_money(name, value)
            continue
        if value is None:
            value = ""
        if not isinstance(value, str):
            raise _invalid_field(name, "Enter text")
        value = value.strip()
        if len(value) > _POLICY_TEXT_LIMITS[name]:
            raise _invalid_field(name, "Use at most {} characters".format(_POLICY_TEXT_LIMITS[name]))
        cleaned[name] = value
    return cleaned


def _clean_order_email(value) -> str:
    email = value.strip() if isinstance(value, str) else ""
    if not email:
        raise _invalid_field("order_email", "Enter an order email")
    try:
        django_validators.validate_email(email)
    except django_exceptions.ValidationError:
        raise _invalid_field("order_email", "Enter a valid email address")
    if len(email) > _ORDER_EMAIL_MAX_LENGTH:
        raise _invalid_field("order_email", "Use at most {} characters".format(_ORDER_EMAIL_MAX_LENGTH))
    return email


def _clean_needed_states(value) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise _invalid_field("needed_states", "Pick states from the list")
    states = sorted({v.strip().upper() for v in value if v.strip()})
    unknown = [s for s in states if s not in lanyard_lookups.STATE_NAMES]
    if unknown:
        raise _invalid_field("needed_states", "Unknown state: {}".format(", ".join(unknown)))
    return states


def update_settings(user: auth_models.User, body: dict) -> dict:
    """
    Saves the caller's brand settings. ``body`` may hold ``order_email`` and/or ``shipping_policy`` (the editable
    fields only). Saving ``shipping_policy`` marks it confirmed and records who and when. Returns what
    ``get_settings`` returns. Raises DirectBrandError: 403 brand_access_denied, 400 invalid_field (with ``field``).
    """
    direct_brand = _brand_for_caller(user)
    if not isinstance(body, dict):
        raise _invalid_field("body", "Expected an object")
    for key in body:
        if key not in ("order_email", "shipping_policy", "needed_states", "accepts_multistate", "lanyard_min_level"):
            raise _invalid_field(key, "Unknown field")
    order_email = _clean_order_email(body["order_email"]) if "order_email" in body else None
    patch = _clean_policy_patch(body["shipping_policy"]) if "shipping_policy" in body else None
    needed_states = _clean_needed_states(body["needed_states"]) if "needed_states" in body else None
    multistate = body.get("accepts_multistate")
    if "accepts_multistate" in body and not isinstance(multistate, bool):
        raise _invalid_field("accepts_multistate", "Expected true or false")
    min_level = body.get("lanyard_min_level")
    if "lanyard_min_level" in body and (isinstance(min_level, bool) or min_level not in (0, 2, 3, 4)):
        # Brands see every shop below Level 2 as "Not verified yet", so a Level 1 minimum isn't offered.
        raise _invalid_field("lanyard_min_level", "Pick none, Level 2, Level 3 or Level 4")

    update_fields = []
    if needed_states is not None:
        direct_brand.needed_states = needed_states
        update_fields.append("needed_states")
    if multistate is not None:
        direct_brand.accepts_multistate = multistate
        update_fields.append("accepts_multistate")
    if min_level is not None:
        direct_brand.lanyard_min_level = min_level
        update_fields.append("lanyard_min_level")
    if order_email is not None:
        direct_brand.order_email = order_email
        update_fields.append("order_email")
    if update_fields:
        direct_brand.settings_updated_by = user
        update_fields.append("settings_updated_by")
    if patch is not None:
        policy = shipping_policy_payload(direct_brand)
        policy.update(patch)
        policy["confirmed"] = True
        policy["updated_at"] = timezone.now().isoformat()
        direct_brand.shipping_policy = policy
        direct_brand.settings_updated_by = user
        update_fields += ["shipping_policy", "settings_updated_by"]
    if update_fields:
        direct_brand.save(update_fields=update_fields + ["updated_at"])
    return _settings_payload(direct_brand)


def _request_payload(
    row: src_models.IntegrationRequest, certificates: list[dict] | None = None, lanyard: dict | None = None
) -> dict:
    """AccessRequest. ``certificates``: the shop's current resale certificates to this brand; ``lanyard``: whether
    the shop shares its Lanyard, at what level, and an open question (both looked up when not given; list_requests
    passes them in bulk)."""
    requester = row.requested_by
    if certificates is None:
        certificates = lanyard_certificates.brand_certificates_by_company(row.provider_id, [row.company_id]).get(
            row.company_id
        )
    if lanyard is None:
        lanyard = lanyard_sharing.request_summaries(row.provider_id, [row])[row.id]
    return {
        "id": row.id,
        "status": row.status,
        "company": {
            "id": row.company_id,
            "name": row.company.name,
            "city": row.company.city or None,
            "state": row.company.state_province or None,
        },
        "contact": {
            "name": (requester.get_full_name() or None) if requester else None,
            "email": (requester.email or None) if requester else None,
        },
        "requested_at": _iso(row.requested_at),
        "decided_at": _iso(row.decided_at),
        "decline_reason": row.decline_reason,
        "dealer_account_number": row.dealer_account_number,
        "certificates": certificates or [],
        "lanyard": lanyard,
    }


def _clean_account_number(value: str) -> str:
    cleaned = (value or "").strip()
    if not cleaned or len(cleaned) > 64:
        raise DirectBrandError(
            "Enter the shop's dealer account number (up to 64 characters).",
            ERROR_INVALID_FIELD,
            400,
            field="dealer_account_number",
        )
    return cleaned


def list_requests(user: auth_models.User) -> list[dict]:
    """AccessRequest[] of the caller's brand, newest first. Legacy "notify me" rows (no status) are not requests."""
    direct_brand = _brand_for_caller(user)
    rows = (
        src_models.IntegrationRequest.objects.filter(provider_id=direct_brand.provider_id, status__isnull=False)
        .select_related("company", "requested_by")
        .order_by("-requested_at", "-id")
    )
    rows = list(rows)
    certificates = lanyard_certificates.brand_certificates_by_company(
        direct_brand.provider_id, [row.company_id for row in rows]
    )
    summaries = lanyard_sharing.request_summaries(direct_brand.provider_id, rows)
    return [_request_payload(row, certificates.get(row.company_id), summaries[row.id]) for row in rows]


def request_lanyard(user: auth_models.User, request_id: int) -> dict:
    """BrandLanyardView of one request: the shop's shared Lanyard (or shared false) and the questions. Each open is
    logged on the shop's Lanyard. Another brand's request is 404."""
    direct_brand = _brand_for_caller(user)
    try:
        return lanyard_sharing.brand_request_lanyard(direct_brand.provider_id, user, request_id)
    except lanyard_certificates.LanyardError as e:
        raise _lanyard_error(e)


def ask_shop(user: auth_models.User, request_id: int, message: str) -> dict:
    """Ask for information on a pending request (one open question at a time). Returns BrandLanyardView."""
    direct_brand = _brand_for_caller(user)
    try:
        return lanyard_sharing.ask(direct_brand.provider_id, user, request_id, message)
    except lanyard_certificates.LanyardError as e:
        raise _lanyard_error(e)


def _certificate_error(e: lanyard_certificates.LanyardError) -> DirectBrandError:
    return DirectBrandError(e.message, e.error_code, e.status, field=e.field)


def list_certificates(user: auth_models.User, status: str = "current") -> list[dict]:
    """BrandCertificate[] made out to the caller's brand. ``status``: current, needs_resign, expired, revoked,
    replaced or all. Raises 403 brand_access_denied, 400 invalid_field."""
    direct_brand = _brand_for_caller(user)
    try:
        return lanyard_certificates.brand_certificates(direct_brand.provider_id, status)
    except lanyard_certificates.LanyardError as e:
        raise _certificate_error(e)


def certificate_pdf(user: auth_models.User, certificate_id: int) -> tuple[bytes, str, str]:
    """One certificate's file (logged as viewed). Another brand's id is 404."""
    direct_brand = _brand_for_caller(user)
    try:
        return lanyard_certificates.brand_certificate_pdf(direct_brand.provider_id, user, certificate_id)
    except lanyard_certificates.LanyardError as e:
        raise _certificate_error(e)


def certificates_zip(user: auth_models.User, status: str = "current") -> tuple[bytes, str]:
    """All certificates in the filter as a ZIP with index.csv (each logged as viewed)."""
    direct_brand = _brand_for_caller(user)
    try:
        return lanyard_certificates.brand_certificates_zip(direct_brand.provider_id, user, status)
    except lanyard_certificates.LanyardError as e:
        raise _certificate_error(e)


def _locked_request(
    direct_brand: src_models.DirectBrand, request_id: int, allowed_statuses: tuple[str, ...]
) -> src_models.IntegrationRequest:
    """The brand's own request row, locked (``select_for_update``; call inside ``transaction.atomic``). Another
    brand's or an unknown id is 404, so a brand cannot probe other brands' ids."""
    row = (
        src_models.IntegrationRequest.objects.select_for_update()
        .filter(id=request_id, provider_id=direct_brand.provider_id, status__isnull=False)
        .first()
    )
    if row is None:
        raise DirectBrandError("Request not found", ERROR_NOT_FOUND, 404)
    if row.status not in allowed_statuses:
        raise DirectBrandError("The request is {}".format(row.status), ERROR_INVALID_STATUS, 400)
    return row


def grant_connection(
    company_id: int, provider: src_models.Providers, request_id: int | None
) -> src_models.CompanyProviders:
    """
    Gives a company a usable connection to a direct brand: used by an approval (``request_id`` is the
    IntegrationRequest id) and by configure_direct_brand for the brand's own company (no request, ``None``).
    Creates or reactivates the connection (the feed marker makes it "connected"; initial_sync_completed and
    CONNECTED mean no "Ingesting data..." state; no pricing job: the shop reads the house company's price rows),
    writes the main space's SpaceProvider row explicitly (reactivation does not run the save() create hook and a
    revoke deleted the row), and ensures the default EMAIL order account. Call inside ``transaction.atomic``.
    """
    now = timezone.now()
    connection_fields = {
        "active": True,
        "credentials": {"feed": {"direct_brand_request_id": request_id}, "order": {}},
        "paused_at": None,
        "paused_reason": None,
        "initial_sync_completed": True,
        "status": src_enums.CompanyProviderConnectionStatus.CONNECTED.value,
        "status_name": src_enums.CompanyProviderConnectionStatus.CONNECTED.name,
        "status_reason": None,
        "status_checked_at": now,
        "status_consecutive_failures": 0,
        "status_next_check_at": None,
    }
    connection = (
        src_models.CompanyProviders.objects.select_for_update().filter(company_id=company_id, provider=provider).first()
    )
    if connection is None:
        connection = src_models.CompanyProviders.objects.create(
            company_id=company_id, provider=provider, **connection_fields
        )
    else:
        for field, value in connection_fields.items():
            setattr(connection, field, value)
        connection.save()

    src_models.SpaceProvider.objects.update_or_create(
        space=src_models.Space.objects.main_for(company_id),
        provider=provider,
        defaults={"company_provider": connection},
    )

    # Revoke keeps an order account that has purchase orders (inactive), and labels are unique per connection:
    # reuse it by label instead of inserting a second one.
    src_models.CompanyProviderOrderAccount.objects.update_or_create(
        company_provider=connection,
        label="{} orders".format(provider.name),
        defaults={
            "active": True,
            "is_default": True,
            "credentials": {},
            "order_method": src_enums.OrderMethod.EMAIL.value,
            "order_method_name": src_enums.OrderMethod.EMAIL.name,
        },
    )
    integrations_services._refresh_default_order_status(connection)
    return connection


def _send_decision_email(
    email_type: src_enums.NotificationEmailType,
    provider: src_models.Providers,
    company: src_models.Company,
    reason: str | None = None,
) -> None:
    context = {
        "shop_name": company.name,
        "brand_name": provider.name,
        "app_url": "{}/parts".format(settings.FRONTEND_BASE_URL.rstrip("/")),
        "reason": reason,
    }
    try:
        notifications_services.send_company_users_email(company, email_type, context, admins_only=True)
    except Exception:
        # The decision is already saved; a mail failure must not surface as an error to the brand.
        logger.exception("Could not send %s email for company_id=%s", email_type.name, company.id)


def approve_request(user: auth_models.User, request_id: int, dealer_account_number: str) -> dict:
    """
    A brand user approves a pending or declined request: one transaction that locks the request and the shop's
    existing connection, refuses a shop at its distributor cap, then grants the connection (see
    ``grant_connection``) and stores the shop's dealer account number. Emails the shop's admins after commit.
    Returns AccessRequest.
    Raises DirectBrandError: 403 brand_access_denied, 404 not_found, 400 invalid_status, invalid_field,
    brand_not_configured, shop_plan_limit.
    """
    account_number = _clean_account_number(dealer_account_number)
    direct_brand = _brand_for_caller(user)
    with transaction.atomic():
        row = _locked_request(
            direct_brand,
            request_id,
            (src_models.IntegrationRequest.STATUS_PENDING, src_models.IntegrationRequest.STATUS_DECLINED),
        )
        if not (direct_brand.order_email or "").strip():
            raise DirectBrandError(
                "Set your order email in Settings before approving shops.", ERROR_BRAND_NOT_CONFIGURED, 400
            )
        allowed, reason = billing_services.check_distributor_connection_limit(row.company_id)
        if not allowed:
            raise DirectBrandError(reason, ERROR_SHOP_PLAN_LIMIT, 400)

        grant_connection(row.company_id, direct_brand.provider, row.id)

        now = timezone.now()
        row.status = src_models.IntegrationRequest.STATUS_APPROVED
        row.decided_at = now
        row.decided_by = user
        row.decline_reason = None
        row.dealer_account_number = account_number
        row.updated_at = now
        row.save()
        lanyard_sharing.close_questions(row)
        company = src_models.Company.objects.get(id=row.company_id)
        provider = direct_brand.provider
        transaction.on_commit(
            lambda: _send_decision_email(src_enums.NotificationEmailType.DIRECT_BRAND_APPROVED, provider, company)
        )
        # An approved dealer is a Level 3 proof (Verified trade).
        transaction.on_commit(lambda: lanyard_services.refresh_trade_for_company(company.id))
        return _request_payload(row)


def update_dealer_account_number(user: auth_models.User, request_id: int, dealer_account_number: str) -> dict:
    """A brand user changes an approved shop's dealer account number. Returns AccessRequest.
    Raises DirectBrandError: 403 brand_access_denied, 404 not_found, 400 invalid_status, invalid_field."""
    account_number = _clean_account_number(dealer_account_number)
    direct_brand = _brand_for_caller(user)
    with transaction.atomic():
        row = _locked_request(direct_brand, request_id, (src_models.IntegrationRequest.STATUS_APPROVED,))
        row.dealer_account_number = account_number
        row.updated_at = timezone.now()
        row.save(update_fields=["dealer_account_number", "updated_at"])
        return _request_payload(row)


def decline_request(user: auth_models.User, request_id: int, reason: str | None) -> dict:
    """A brand user declines a pending request (reason <= 500, validated by the view). Emails the shop's admins
    after commit. Returns AccessRequest. Raises DirectBrandError: 403 brand_access_denied, 404 not_found,
    400 invalid_status."""
    direct_brand = _brand_for_caller(user)
    with transaction.atomic():
        row = _locked_request(direct_brand, request_id, (src_models.IntegrationRequest.STATUS_PENDING,))
        now = timezone.now()
        row.status = src_models.IntegrationRequest.STATUS_DECLINED
        row.decided_at = now
        row.decided_by = user
        row.decline_reason = (reason or "").strip() or None
        row.updated_at = now
        row.save()
        lanyard_sharing.close_questions(row)
        company = src_models.Company.objects.get(id=row.company_id)
        provider = direct_brand.provider
        decline_reason = row.decline_reason
        transaction.on_commit(
            lambda: _send_decision_email(
                src_enums.NotificationEmailType.DIRECT_BRAND_DECLINED, provider, company, decline_reason
            )
        )
        return _request_payload(row)


def revoke_request(user: auth_models.User, request_id: int, reason: str | None) -> dict:
    """
    A brand user removes an approved shop's access: one transaction that locks the request and the shop's
    connection, discards the shop's open Demon carts (DRAFT, QUOTED, FAILED purchase orders become DISCARDED; a PO
    already SUBMITTING is left to finish sending, the revoke email says so), and deactivates the connection like a
    feed tenant's (credentials cleared, accounts without orders deleted and those with orders kept inactive, main
    space row deleted), then marks the request revoked. The shop can request again (revoked -> pending). Emails the
    shop's admins after commit. Returns AccessRequest.
    Raises DirectBrandError: 403 brand_access_denied, 404 not_found, 400 invalid_status.
    """
    direct_brand = _brand_for_caller(user)
    with transaction.atomic():
        row = _locked_request(direct_brand, request_id, (src_models.IntegrationRequest.STATUS_APPROVED,))
        provider = direct_brand.provider
        connection = (
            src_models.CompanyProviders.objects.select_for_update()
            .filter(company_id=row.company_id, provider=provider)
            .first()
        )
        if connection is not None:
            src_models.PurchaseOrder.objects.filter(
                company_provider=connection,
                status__in=[
                    src_enums.PurchaseOrderStatus.DRAFT.value,
                    src_enums.PurchaseOrderStatus.QUOTED.value,
                    src_enums.PurchaseOrderStatus.FAILED.value,
                ],
            ).update(
                status=src_enums.PurchaseOrderStatus.DISCARDED.value,
                status_name=src_enums.PurchaseOrderStatus.DISCARDED.name,
                updated_at=timezone.now(),
            )
            integrations_services._deactivate_tenant_connection(connection)

        now = timezone.now()
        row.status = src_models.IntegrationRequest.STATUS_REVOKED
        row.decided_at = now
        row.decided_by = user
        row.decline_reason = (reason or "").strip() or None
        row.updated_at = now
        row.save()
        company = src_models.Company.objects.get(id=row.company_id)
        transaction.on_commit(
            lambda: _send_decision_email(src_enums.NotificationEmailType.DIRECT_BRAND_REVOKED, provider, company)
        )
        return _request_payload(row)


ACTIVITY_DEFAULT_DAYS = 30
ACTIVITY_MAX_DAYS = 366
# A search that extends the previous one by the same user within this many seconds is the same typing burst.
_KEYSTROKE_WINDOW_SECONDS = 60
_ORDER_STATUSES = [
    src_enums.PurchaseOrderStatus.SUBMITTED.value,
    src_enums.PurchaseOrderStatus.CONFIRMED.value,
    src_enums.PurchaseOrderStatus.PARTIALLY_FULFILLED.value,
    src_enums.PurchaseOrderStatus.FULFILLED.value,
    src_enums.PurchaseOrderStatus.CANCELLED.value,
]


def _activity_range(
    from_date: datetime.date | None, to_date: datetime.date | None
) -> tuple[datetime.date, datetime.date]:
    """Inclusive UTC dates. Defaults: to = today, from = the 30 days ending on ``to``. 400 invalid_range when
    from > to or the range spans more than 366 days."""
    to_date = to_date or datetime.datetime.now(datetime.timezone.utc).date()
    from_date = from_date or to_date - datetime.timedelta(days=ACTIVITY_DEFAULT_DAYS - 1)
    if from_date > to_date or (to_date - from_date).days + 1 > ACTIVITY_MAX_DAYS:
        raise DirectBrandError(
            f"Date range must be from <= to and at most {ACTIVITY_MAX_DAYS} days", ERROR_INVALID_RANGE, 400
        )
    return from_date, to_date


def _collapse_keystrokes(rows: list[tuple[int | None, datetime.datetime, str]]) -> list[tuple[datetime.datetime, str]]:
    """rows: (user_id, at, query), any order. Per user, a query that extends the previous one (startswith, case
    insensitive) within 60 s of it replaces it, so a typing burst keeps its longest query. Returns (at, query)."""
    kept: list[tuple[datetime.datetime, str]] = []
    by_user: dict[int | None, list[tuple[datetime.datetime, str]]] = {}
    for user_id, at, query in sorted(rows, key=lambda r: r[1]):
        by_user.setdefault(user_id, []).append((at, query))
    for user_rows in by_user.values():
        burst: list[tuple[datetime.datetime, str]] = []
        for at, query in user_rows:
            if burst:
                prev_at, prev_query = burst[-1]
                if (at - prev_at).total_seconds() <= _KEYSTROKE_WINDOW_SECONDS and query.lower().startswith(
                    prev_query.lower()
                ):
                    burst[-1] = (at, query)
                    continue
            burst.append((at, query))
        kept.extend(burst)
    return sorted(kept, key=lambda r: r[0])


def activity(user: auth_models.User, from_date: datetime.date | None, to_date: datetime.date | None) -> dict:
    """
    ActivityResponse data for the caller's brand: only shops whose access is currently approved, only events since that
    approval (``decided_at``, so a revoke and re-approval resets it) and inside the UTC date range. Per shop: detail
    views of the brand's parts, searches (``returned`` = tagged /search/ rows, ``opened`` = tagged detail rows that
    carry the search text; keystroke prefixes collapsed) and the brand-direct purchase orders by ``submitted_at``.
    A fixed number of queries whatever the number of views. Shops without any event are omitted.
    Raises DirectBrandError: 403 brand_access_denied, 400 invalid_range.
    """
    direct_brand = _brand_for_caller(user)
    from_date, to_date = _activity_range(from_date, to_date)
    # The project runs with USE_TZ = False, TIME_ZONE = "UTC": stored datetimes are naive UTC.
    start = datetime.datetime.combine(from_date, datetime.time.min)
    end = datetime.datetime.combine(to_date + datetime.timedelta(days=1), datetime.time.min)
    provider_id = direct_brand.provider_id

    approvals = {
        row.company_id: (row.company, max(row.decided_at or start, start))
        for row in src_models.IntegrationRequest.objects.filter(
            provider_id=provider_id, status=src_models.IntegrationRequest.STATUS_APPROVED
        ).select_related("company")
    }
    shops: dict[int, dict] = {}
    if approvals:
        since = Q()
        for company_id, (_company, company_start) in approvals.items():
            since |= Q(company_id=company_id, created_at__gte=company_start)

        audits = list(
            src_models.PartRequestAudit.objects.filter(
                since, direct_brand_provider_id=provider_id, created_at__lt=end, action__in=("search", "detail")
            )
            .select_related("user")
            .order_by("created_at", "id")
        )
        master_ids = {a.master_part_id for a in audits if a.action == "detail" and a.master_part_id}
        masters = {m.id: m for m in src_models.MasterPart.objects.filter(id__in=master_ids).select_related("brand")}
        # The line comes through the brand's own ProviderPart (its external id is the SKU); a part the brand does not
        # offer has no row there, so its line is None.
        sku_lines = {
            (sku): line
            for sku, line in src_models.DirectBrandPart.objects.filter(provider_id=provider_id).values_list(
                "sku", "line"
            )
        }
        line_by_master = {
            master_id: sku_lines.get(sku) or None
            for master_id, sku in src_models.ProviderPart.objects.filter(
                provider_id=provider_id, master_part_id__in=master_ids
            ).values_list("master_part_id", "provider_external_id")
        }

        def shop(company_id: int) -> dict:
            if company_id not in shops:
                company = approvals[company_id][0]
                shops[company_id] = {
                    "company": {
                        "id": company.id,
                        "name": company.name,
                        "city": company.city or None,
                        "state": company.state_province or None,
                    },
                    "part_views": [],
                    "searches": [],
                    "orders": [],
                }
            return shops[company_id]

        searches: dict[tuple[int, str], list[tuple[int | None, datetime.datetime, str]]] = {}
        for a in audits:
            if a.action == "detail":
                master = masters.get(a.master_part_id)
                shop(a.company_id)["part_views"].append(
                    {
                        "at": _iso(a.created_at),
                        "user": {
                            "name": (a.user.get_full_name() or None) if a.user else None,
                            "email": (a.user.email or None) if a.user else None,
                        },
                        "part_number": master.part_number if master else None,
                        "brand": master.brand.name if master else None,
                        "line": line_by_master.get(a.master_part_id),
                        "master_part_id": a.master_part_id,
                        "search_query": a.search_query,
                    }
                )
            if a.search_query:
                kind = "opened" if a.action == "detail" else "returned"
                searches.setdefault((a.company_id, kind), []).append((a.user_id, a.created_at, a.search_query))
        for (company_id, kind), rows in searches.items():
            shop(company_id)["searches"].extend(
                {"at": _iso(at), "query": query, "kind": kind} for at, query in _collapse_keystrokes(rows)
            )

        orders = (
            src_models.PurchaseOrder.objects.filter(
                company_id__in=list(approvals),
                company_provider__provider_id=provider_id,
                status__in=_ORDER_STATUSES,
                submitted_at__gte=start,
                submitted_at__lt=end,
            )
            .prefetch_related("line_items__provider_part__master_part__brand")
            .order_by("submitted_at", "id")
        )
        for po in orders:
            if po.submitted_at < approvals[po.company_id][1]:
                continue
            shop(po.company_id)["orders"].append(
                {
                    "submitted_at": _iso(po.submitted_at),
                    "po_number": po.po_number,
                    "status_name": po.status_name,
                    "total": po.total,
                    "lines": [
                        {
                            "part_number": li.provider_part.master_part.part_number,
                            "brand": li.provider_part.master_part.brand.name,
                            "quantity": li.quantity,
                            "unit_cost": li.unit_cost,
                            "line_total": li.line_total,
                        }
                        for li in po.line_items.all()
                    ],
                }
            )
        for entry in shops.values():
            entry["searches"].sort(key=lambda s: s["at"])
    return {
        "from": from_date.isoformat(),
        "to": to_date.isoformat(),
        "timezone": "UTC",
        "shops": sorted(shops.values(), key=lambda s: (s["company"]["name"] or "").lower()),
    }
