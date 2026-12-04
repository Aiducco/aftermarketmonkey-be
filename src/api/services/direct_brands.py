import logging
import typing

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import constants as src_constants
from src import enums as src_enums
from src import models as src_models
from src.api.services import billing as billing_services
from src.api.services import integrations as integrations_services
from src.integrations.services import notifications as notifications_services

logger = logging.getLogger(__name__)

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_FOUND = "not_found"
ERROR_PLAN_LIMIT = billing_services.PLAN_LIMIT_ERROR_CODE

# The wire value of DirectBrandAccess.status when there is no request row and no connection.
ACCESS_NONE = "none"


class DirectBrandError(Exception):
    """A refused direct brand call. ``status`` is the HTTP status the view answers with."""

    def __init__(self, message: str, error_code: str, status: int, upgrade_required: bool = False):
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.status = status
        self.upgrade_required = upgrade_required


def _iso(value) -> str | None:
    return value.isoformat() if value else None


def _feed_connection(company_id: int, provider_id: int) -> src_models.CompanyProviders | None:
    """The company's active connection to the provider that carries a feed (house and brand companies have one
    without a request row, approved shops get one on approval)."""
    for cp in src_models.CompanyProviders.objects.filter(company_id=company_id, provider_id=provider_id, active=True):
        if (cp.credentials or {}).get("feed"):
            return cp
    return None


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
    }


def _direct_brand_providers() -> list[src_models.Providers]:
    kinds = [entry["kind"].value for entry in src_constants.PROVIDER_CATALOG if entry.get("direct_brand")]
    return list(src_models.Providers.objects.filter(kind__in=kinds).order_by("id"))


def catalog(company_id: int) -> list[dict]:
    """DirectBrandCatalogItem for every direct-brand provider with a Providers row, with the company's access."""
    items = []
    for provider in _direct_brand_providers():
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


def request_access(company_id: int, user: auth_models.User, provider_id: int) -> dict:
    """
    A shop admin asks a direct brand for access. none/declined/revoked -> pending (emails the brand after commit),
    pending stays pending and approved stays approved (no change, no email). Returns DirectBrandAccess.
    Raises DirectBrandError: 403 admin_required, 404 not_found, 402 plan_limit_reached (shop at its distributor cap).
    """
    _require_company_admin(company_id, user)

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

        if connection is not None or request_row.status in (
            src_models.IntegrationRequest.STATUS_PENDING,
            src_models.IntegrationRequest.STATUS_APPROVED,
        ):
            return _access_payload(request_row, connection)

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
        direct_brand = (
            src_models.DirectBrand.objects.select_related("provider", "brand_company").filter(provider=provider).first()
        )
        transaction.on_commit(lambda: _send_request_received_email(direct_brand, provider, company, user))
        return _access_payload(request_row, None)
