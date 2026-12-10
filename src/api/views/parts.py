import logging
import typing

import simplejson
from django import http, views

from src.api.services import billing as billing_services
from src.api.services import company_settings as company_settings_services
from src.api.services import direct_brands as direct_brands_services
from src.api.services import feature_flags as feature_flags_services
from src.api.services import parts as parts_services
from src.api.services import spaces as spaces_services
from src.audit import parts as audit_parts

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[PARTS-API]"


def _auth_check(request: http.HttpRequest) -> typing.Tuple[typing.Optional[http.HttpResponse], typing.Optional[int]]:
    """Returns (error_response, company_id) or (None, company_id)."""
    if not request.user or not request.user.is_authenticated:
        return (
            http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            ),
            None,
        )
    company_id = getattr(request, "company_id", None)
    return None, company_id


def _space_scope(request: http.HttpRequest, company_id: int) -> typing.Optional[spaces_services.SpaceScope]:
    """The caller's space scope for a company with the multi_spaces flag, else None: an unflagged company is not
    scoped at all (and no main space is created on a read), so its prices and stock are exactly as before."""
    if not feature_flags_services.company_has_feature(company_id, feature_flags_services.FEATURE_MULTI_SPACES):
        return None
    return spaces_services.resolve_scope(request)


class PartsSearchView(views.View):
    """GET /parts/search/?sku=xxx - Search parts by part_number."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err

        sku = request.GET.get("sku", "").strip()
        if not sku:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Missing required parameter: sku", "data": []}),
                status=400,
            )

        try:
            limit = min(int(request.GET.get("limit", 50)), 100)
        except ValueError:
            limit = 50

        try:
            result = parts_services.get_parts_search(sku=sku, limit=limit)
        except Exception as e:
            logger.exception("{} Search error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error searching parts"}),
                status=500,
            )

        if company_id is not None:
            audit_parts.record_part_request(
                company_id=company_id,
                user_id=request.user.id if request.user else None,
                action="search",
                search_query=sku[:512] if sku else None,
                direct_brand_provider_id=direct_brands_services.direct_brand_provider_id_for_results(result["data"]),
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(
                {
                    "data": result["data"],
                    "provider_image_urls": result["provider_image_urls"],
                }
            ),
            status=200,
        )


class PartAuditMyHistoryView(views.View):
    """GET /parts/audit/me/ — current user's part detail audit rows with Meilisearch-shaped part payloads."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err
        if company_id is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Company context required"}),
                status=400,
            )

        try:
            limit = min(int(request.GET.get("limit", 50)), 100)
        except ValueError:
            limit = 50
        try:
            offset = max(int(request.GET.get("offset", 0)), 0)
        except ValueError:
            offset = 0

        try:
            result = parts_services.list_part_detail_audit_history(
                company_id=company_id,
                user_id=request.user.id,
                limit=limit,
                offset=offset,
            )
        except Exception as e:
            logger.exception("{} Part audit history error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching part audit history"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(result),
            status=200,
        )


class PartAuditCompanyHistoryView(views.View):
    """GET /parts/audit/company/ — company-wide part detail audit (company admin only)."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err
        if company_id is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Company context required"}),
                status=400,
            )

        ok, admin_err = company_settings_services._is_company_admin(request.user, company_id)
        if not ok:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": admin_err or "Company admin access required"}),
                status=403,
            )

        try:
            limit = min(int(request.GET.get("limit", 50)), 100)
        except ValueError:
            limit = 50
        try:
            offset = max(int(request.GET.get("offset", 0)), 0)
        except ValueError:
            offset = 0

        try:
            result = parts_services.list_part_detail_audit_history(
                company_id=company_id,
                user_id=None,
                limit=limit,
                offset=offset,
            )
        except Exception as e:
            logger.exception("{} Company part audit history error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching part audit history"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(result),
            status=200,
        )


class PartsBulkPricingView(views.View):
    """
    POST /parts/bulk-pricing/ - price-by-provider plus best cost/provider for up to 50
    MasterParts at once, to hydrate a search-results table right after a page of Meilisearch
    hits (which carries no pricing itself). Body: {"master_part_ids": [123, 456, ...]}.
    Does NOT count against the detail_views_per_month billing limit -- see
    parts_services.get_parts_bulk_pricing's docstring.
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            body = simplejson.loads(request.body) if request.body else {}
        except simplejson.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )
        if not isinstance(body, dict):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        master_part_ids = body.get("master_part_ids")
        if not isinstance(master_part_ids, list) or not all(isinstance(mpid, int) for mpid in master_part_ids):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "master_part_ids must be a list of integers"}),
                status=400,
            )

        try:
            data = parts_services.get_parts_bulk_pricing(
                master_part_ids=master_part_ids, company_id=company_id, scope=_space_scope(request, company_id)
            )
        except parts_services.PartsServiceError as e:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": e.message}),
                status=e.status,
            )
        except Exception as e:
            logger.exception("{} Bulk pricing error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching bulk pricing"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class PartsFitmentConditionsView(views.View):
    """
    POST /parts/fitment-conditions/ - for a page of search results and the selected vehicle, the direct brand's
    (Demon) position and note per part, so the results list can tell a stock axle from a lift-kit one. Body:
    {"master_part_ids": [...], "year": 2019, "make": "Polaris", "model": "Ranger Crew XP 1000 EPS"}. Read-only, does
    not count detail views. See parts_services.get_fitment_conditions.
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            body = simplejson.loads(request.body) if request.body else {}
        except simplejson.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )
        if not isinstance(body, dict):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        master_part_ids = body.get("master_part_ids")
        if not isinstance(master_part_ids, list) or not all(
            isinstance(mpid, int) and not isinstance(mpid, bool) for mpid in master_part_ids
        ):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "master_part_ids must be a list of integers"}),
                status=400,
            )

        try:
            data = parts_services.get_fitment_conditions(
                master_part_ids=master_part_ids,
                year=body.get("year"),
                make=body.get("make"),
                model=body.get("model"),
            )
        except parts_services.PartsServiceError as e:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": e.message}),
                status=e.status,
            )
        except Exception as e:
            logger.exception("{} Fitment conditions error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching fitment conditions"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class PartDetailView(views.View):
    """GET /parts/<id>/ - MasterPart plus per-provider rows; inventory/pricing only if company integrates that provider."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err

        part_id = kwargs.get("id")
        if part_id is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Part ID required"}),
                status=400,
            )

        allowed, reason = billing_services.check_detail_view_limit(company_id)
        if not allowed:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(
                    {
                        "message": reason,
                        "upgrade_required": True,
                        "error_code": billing_services.PLAN_LIMIT_ERROR_CODE,
                        "limit_type": "detail_views",
                    }
                ),
                status=402,
            )

        try:
            data = parts_services.get_part_detail(
                master_part_id=part_id,
                company_id=company_id,
                scope=_space_scope(request, company_id) if company_id else None,
            )
        except Exception as e:
            logger.exception("{} Part detail error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching part detail"}),
                status=500,
            )

        if data is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Part not found"}),
                status=404,
            )

        if company_id is not None:
            audit_parts.record_part_request(
                company_id=company_id,
                user_id=request.user.id if request.user else None,
                action="detail",
                search_query=(request.GET.get("q") or "").strip()[:512] or None,
                master_part_id=part_id,
                direct_brand_provider_id=direct_brands_services.direct_brand_provider_id_for_brand(
                    data.get("brand_id")
                ),
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class PartProviderRefreshInventoryView(views.View):
    """
    POST /parts/<id>/providers/<provider_id>/refresh-inventory/ - on-demand live inventory
    pull from the distributor for one part/provider pair. Returns the same per-provider row
    shape as GET /parts/<id>/ (the matching entry from its "providers" list) so the frontend
    can replace just that distributor row.
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        err, company_id = _auth_check(request)
        if err:
            return err
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        part_id = kwargs.get("id")
        provider_id = kwargs.get("provider_id")

        try:
            data = parts_services.refresh_provider_live_inventory(
                master_part_id=part_id,
                provider_id=provider_id,
                company_id=company_id,
                scope=_space_scope(request, company_id),
            )
        except parts_services.PartsServiceError as e:
            body = {"message": e.message}
            if e.error_code:
                body.update({"error_code": e.error_code, "upgrade_required": True})
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(body),
                status=e.status,
            )
        except Exception as e:
            logger.exception("{} Live inventory refresh error: {}".format(_LOG_PREFIX, str(e)))
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error refreshing inventory"}),
                status=500,
            )

        if data is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Part or provider not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )
