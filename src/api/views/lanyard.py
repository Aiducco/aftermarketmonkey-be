import json
import logging
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from common import exceptions as common_exceptions
from common import utils as common_utils
from src.api.schemas import lanyard as lanyard_schema
from src.api.services import lanyard as lanyard_service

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
class LanyardListingView(views.View):
    """
    POST   /api/lanyard/business/listing/ — Link the Google listing picked from the search, and run the listing check
    DELETE /api/lanyard/business/listing/ — Unlink it
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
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
            profile = lanyard_service.set_listing(company_id, request.user, data["place_id"], data.get("session_token"))
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})

    def delete(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.clear_listing(company_id, request.user)})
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
