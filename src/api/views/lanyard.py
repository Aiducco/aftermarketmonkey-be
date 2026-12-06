import logging
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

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
