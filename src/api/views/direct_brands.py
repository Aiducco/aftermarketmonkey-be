import json
import logging
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from common import exceptions as common_exceptions
from common import utils as common_utils
from src.api.schemas import direct_brands as direct_brands_schema
from src.api.services import direct_brands as direct_brands_service
from src.api.services import lanyard_alerts as lanyard_alerts_service

logger = logging.getLogger(__name__)


def _json_response(data: dict, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(data),
        status=status,
    )


def _auth_and_company(request) -> tuple[int | None, int | None, str | None]:
    """Returns (company_id, user_id, error_message)."""
    if not request.user or not request.user.is_authenticated:
        return None, None, "User not authenticated"
    company_id = getattr(request, "company_id", None)
    if not company_id:
        return None, None, "No company found in token"
    return company_id, request.user.id, None


def _auth_error(err: str) -> http.HttpResponse:
    return _json_response({"message": err}, status=401 if "authenticated" in err else 400)


def _not_implemented() -> http.HttpResponse:
    return _json_response({"message": "Not implemented"}, status=501)


def _error_response(e: "direct_brands_service.DirectBrandError") -> http.HttpResponse:
    body = {"message": e.message, "error_code": e.error_code}
    if e.upgrade_required:
        body["upgrade_required"] = True
    if e.field:
        body["field"] = e.field
    return _json_response(body, status=e.status)


def _validate_body(request: http.HttpRequest, schema) -> dict:
    body = json.loads(request.body) if request.body else {}
    return common_utils.validate_data_schema(data=body, schema=schema)


def _invalid_payload(e: Exception) -> http.HttpResponse:
    return _json_response(
        {"message": "Invalid payload parameters", "data": common_utils.get_exception_message(exception=e)},
        status=400,
    )


@method_decorator(csrf_exempt, name="dispatch")
class DirectBrandCatalogView(views.View):
    """GET /api/direct-brands/catalog/ — Direct-brand providers with the caller's access status"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        return _json_response({"data": direct_brands_service.catalog(company_id)})


@method_decorator(csrf_exempt, name="dispatch")
class DirectBrandRequestAccessView(views.View):
    """POST /api/direct-brands/<provider_id>/request-access/ — Shop admin requests access to a direct brand"""

    def post(self, request: http.HttpRequest, provider_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            body = _validate_body(request, direct_brands_schema.RequestAccessSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            access = direct_brands_service.request_access(
                company_id, request.user, provider_id, share=body.get("share", False), message=body.get("message")
            )
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": access})


@method_decorator(csrf_exempt, name="dispatch")
class DirectBrandShareView(views.View):
    """GET /api/direct-brands/<provider_id>/share/ — What asking this brand takes: its Lanyard minimum, what is missing,
    what would be shared and a preview of what the brand would see"""

    def get(self, request: http.HttpRequest, provider_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = direct_brands_service.share_requirements(company_id, request.user, provider_id)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalRequestsView(views.View):
    """GET /api/brand-portal/requests/ — Access requests for the caller's brand"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": direct_brands_service.list_requests(request.user)})
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalRequestActionView(views.View):
    """POST /api/brand-portal/requests/<request_id>/<action>/ — action is approve, decline or revoke (set by urls.py)"""

    def post(
        self, request: http.HttpRequest, request_id: int, action: str, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        if action not in ("approve", "decline", "revoke"):
            return _json_response({"message": "Not found", "error_code": "not_found"}, status=404)
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        schema = (
            direct_brands_schema.DealerAccountSchema()
            if action == "approve"
            else direct_brands_schema.DecisionReasonSchema()
        )
        try:
            body = _validate_body(request, schema)
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            if action == "approve":
                data = direct_brands_service.approve_request(request.user, request_id, body["dealer_account_number"])
            elif action == "revoke":
                data = direct_brands_service.revoke_request(request.user, request_id, body.get("reason"))
            else:
                data = direct_brands_service.decline_request(request.user, request_id, body.get("reason"))
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalRequestView(views.View):
    """PATCH /api/brand-portal/requests/<request_id>/ — Change an approved shop's dealer account number"""

    def patch(self, request: http.HttpRequest, request_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            body = _validate_body(request, direct_brands_schema.DealerAccountSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            data = direct_brands_service.update_dealer_account_number(
                request.user, request_id, body["dealer_account_number"]
            )
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalRequestLanyardView(views.View):
    """GET /api/brand-portal/requests/<request_id>/lanyard/ — The shop's shared Lanyard and the questions (logged as a
    view on the shop's Lanyard)"""

    def get(self, request: http.HttpRequest, request_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = direct_brands_service.request_lanyard(request.user, request_id)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalRequestAskView(views.View):
    """POST /api/brand-portal/requests/<request_id>/ask/ — Ask the shop for information (one open question at a time)"""

    def post(self, request: http.HttpRequest, request_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            body = _validate_body(request, direct_brands_schema.AskShopSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            data = direct_brands_service.ask_shop(request.user, request_id, body["message"])
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalActivityView(views.View):
    """GET /api/brand-portal/activity/?from=YYYY-MM-DD&to=YYYY-MM-DD — Approved shops' activity for the caller's brand"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            query = common_utils.validate_data_schema(
                data=request.GET.dict(),
                schema=direct_brands_schema.ActivityQuerySchema(),
            )
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        try:
            data = direct_brands_service.activity(request.user, query.get("from_date"), query.get("to_date"))
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalAlertsView(views.View):
    """GET /api/brand-portal/alerts/ — Lanyard alerts about shops that share with the caller's brand, and the unread count
    POST /api/brand-portal/alerts/read/ — Marks them all read"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = lanyard_alerts_service.list_alerts(request.user)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = lanyard_alerts_service.mark_alerts_read(request.user)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalSettingsView(views.View):
    """GET/PATCH /api/brand-portal/settings/ — The caller's brand order email and shipping policy"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = direct_brands_service.get_settings(request.user)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            body = json.loads(request.body) if request.body else {}
        except ValueError:
            return _json_response({"message": "Invalid JSON", "error_code": "invalid_field", "field": "body"}, 400)
        try:
            data = direct_brands_service.update_settings(request.user, body)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalCertificatesView(views.View):
    """GET /api/brand-portal/certificates/?status=current|needs_resign|expired|revoked|replaced|all — Resale
    certificates shops gave the caller's brand"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = direct_brands_service.list_certificates(request.user, request.GET.get("status") or "current")
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalCertificatesZipView(views.View):
    """GET /api/brand-portal/certificates/zip/?status= — Every certificate in the filter as a ZIP with index.csv"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data, file_name = direct_brands_service.certificates_zip(
                request.user, request.GET.get("status") or "current"
            )
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        response = http.HttpResponse(data, content_type="application/zip")
        response["Content-Disposition"] = 'attachment; filename="{}"'.format(file_name)
        return response


@method_decorator(csrf_exempt, name="dispatch")
class BrandPortalCertificatePdfView(views.View):
    """GET /api/brand-portal/certificates/<id>/pdf/ — One certificate's file; each view is logged for the shop"""

    def get(
        self, request: http.HttpRequest, certificate_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data, file_name, content_type = direct_brands_service.certificate_pdf(request.user, certificate_id)
        except direct_brands_service.DirectBrandError as e:
            return _error_response(e)
        response = http.HttpResponse(data, content_type=content_type)
        response["Content-Disposition"] = 'inline; filename="{}"'.format(file_name)
        return response
