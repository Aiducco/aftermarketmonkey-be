import json
import logging
import mimetypes
import typing

import simplejson
from django import http, views
from django.conf import settings
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from common import exceptions as common_exceptions
from common import utils as common_utils
from src.api.schemas import lanyard as lanyard_schema
from src.api.services import lanyard as lanyard_service
from src.integrations.services import lanyard_storage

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


def _error_response(e: "lanyard_service.LanyardError") -> http.HttpResponse:
    body = {"message": e.message, "error_code": e.error_code}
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
class LanyardProfileView(views.View):
    """GET /api/lanyard/ — The company's Lanyard (created as Draft on first call), with parts and pre-fills"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.get_profile(company_id, request.user)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardBusinessView(views.View):
    """PATCH /api/lanyard/business/ — Save the Business section (trade name, phone, website also update General Info)"""

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateBusinessSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.update_business(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardTaxDetailsView(views.View):
    """PATCH /api/lanyard/tax-details/ — the type of business and what it buys for resale, for its certificates"""

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateTaxDetailsSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.update_tax_details(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardPlacesAutocompleteView(views.View):
    """GET /api/lanyard/places/autocomplete/?q=&session_token= — Business search on Google, called from our server"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        query = request.GET.get("q", "")[:120]
        session_token = request.GET.get("session_token", "")[:64]
        try:
            return _json_response(
                {"data": lanyard_service.search_places(company_id, request.user, query, session_token)}
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationsView(views.View):
    """POST /api/lanyard/locations/ — Add a location (also in Shop Locations) from a Google listing and/or an address;
    runs its checks"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.CreateLocationSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.create_location(company_id, request.user, data)}, 201)
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationView(views.View):
    """PATCH /api/lanyard/locations/<id>/ — Save a location's address, name and shop type; runs the address check"""

    def patch(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateLocationSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.update_location(company_id, request.user, location_id, data)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationListingView(views.View):
    """
    POST   /api/lanyard/locations/<id>/listing/ — Link the location's Google listing and run its listing check
    DELETE /api/lanyard/locations/<id>/listing/ — Unlink it
    """

    def post(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.SetListingSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.set_listing(
                company_id, request.user, location_id, data["place_id"], data.get("session_token")
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})

    def delete(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.clear_listing(company_id, request.user, location_id)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentsView(views.View):
    """POST /api/lanyard/documents/ — Upload a photo or document (multipart: type, file; location_id for photos;
    state and form for certificates, which are then read in the background); returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            location_id = request.POST.get("location_id") or None
            profile = lanyard_service.upload_document(
                company_id,
                request.user,
                request.POST.get("type", ""),
                request.FILES.get("file"),
                int(location_id) if location_id and location_id.isdigit() else None,
                form=request.POST.get("form") or None,
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentView(views.View):
    """PATCH /api/lanyard/documents/<id>/ — Confirm (or correct) the fields read from a certificate"""

    def patch(self, request: http.HttpRequest, document_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.ConfirmCertificateSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.confirm_certificate(company_id, request.user, document_id, data)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentFileView(views.View):
    """GET /api/lanyard/documents/<id>/file/ — A fresh short-lived link to the file"""

    def get(self, request: http.HttpRequest, document_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.document_link(company_id, request.user, document_id)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardFileView(views.View):
    """GET /api/lanyard/files/<token>/ — Development storage only: streams a file behind a signed, short-lived link
    (no JWT, so an <img> can load it). With a bucket, links go straight to the bucket instead."""

    def get(self, request: http.HttpRequest, token: str, *args: typing.Any, **kwargs: typing.Any):
        if settings.LANYARD_S3_BUCKET or not settings.LANYARD_FILE_STORE:
            raise http.Http404()
        try:
            key = lanyard_storage.key_from_local_token(token)
            data = lanyard_storage.read(key)
        except (lanyard_storage.LanyardStorageError, FileNotFoundError):
            raise http.Http404()
        response = http.HttpResponse(data, content_type=mimetypes.guess_type(key)[0] or "application/octet-stream")
        response["Cache-Control"] = "private, max-age=300"
        response["X-Content-Type-Options"] = "nosniff"
        return response


@method_decorator(csrf_exempt, name="dispatch")
class LanyardSubmitView(views.View):
    """POST /api/lanyard/submit/ — Owner or Admin sends the Lanyard for review (every part done, attest true)"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.SubmitSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.submit_profile(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardRequestReplyView(views.View):
    """POST /api/lanyard/requests/<id>/reply/ — Owner or Admin answers something our reviewer asked"""

    def post(
        self, request: http.HttpRequest, request_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.ReplyRequestSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.reply_request(company_id, request.user, request_id, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)
