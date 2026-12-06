"""Staff-only Lanyard review (build step 2): the queue, one case, and the reviewer's actions. Thin: staff check, parse
JSON, call src.api.services.lanyard_review, return JSON."""

import json
import typing

from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from common import exceptions as common_exceptions
from src.api.schemas import lanyard as lanyard_schema
from src.api.services import lanyard as lanyard_service
from src.api.services import lanyard_review
from src.api.views.admin import _require_staff
from src.api.views.lanyard import (
    _error_response,
    _invalid_payload,
    _json_response,
    _validate_body,
)


def _run(request: http.HttpRequest, schema, call: typing.Callable[[dict], dict]) -> http.HttpResponse:
    denied = _require_staff(request)
    if denied:
        return denied
    data: dict = {}
    if schema is not None:
        try:
            data = _validate_body(request, schema)
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
    try:
        return _json_response({"data": call(data)})
    except lanyard_service.LanyardError as e:
        return _error_response(e)


class AdminLanyardQueueView(views.View):
    """GET /api/admin/lanyard/?tab=in_review|needs_info|changed|verified|not_verified|all — the review queue. Staff only"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        tab = request.GET.get("tab") or lanyard_review.TAB_IN_REVIEW
        if tab not in lanyard_review.TABS:
            return _json_response({"message": "Unknown tab"}, status=400)
        return _run(request, None, lambda data: lanyard_review.list_queue(tab))


class AdminLanyardCaseView(views.View):
    """GET /api/admin/lanyard/<id>/ — one submitted Lanyard with every check, request and event. Staff only"""

    def get(
        self, request: http.HttpRequest, profile_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(request, None, lambda data: lanyard_review.get_case(profile_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardCheckView(views.View):
    """POST /api/admin/lanyard/<id>/checks/<check_id>/ — settle a check: verify, fail (with a reason) or reopen"""

    def post(
        self, request: http.HttpRequest, profile_id: int, check_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(
            request,
            lanyard_schema.SettleCheckSchema(),
            lambda data: lanyard_review.settle_check(profile_id, check_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardCheckRerunView(views.View):
    """POST /api/admin/lanyard/<id>/checks/<check_id>/rerun/ — run an open registry, EIN or sanctions check again"""

    def post(
        self, request: http.HttpRequest, profile_id: int, check_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(request, None, lambda data: lanyard_review.rerun_check(profile_id, check_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardRequestsView(views.View):
    """POST /api/admin/lanyard/<id>/requests/ — ask the shop for one thing (sets Needs info, emails the shop)"""

    def post(
        self, request: http.HttpRequest, profile_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(
            request,
            lanyard_schema.AskShopSchema(),
            lambda data: lanyard_review.ask_shop(profile_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardRequestCloseView(views.View):
    """POST /api/admin/lanyard/<id>/requests/<request_id>/close/ — we have what we needed"""

    def post(
        self, request: http.HttpRequest, profile_id: int, request_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(request, None, lambda data: lanyard_review.close_request(profile_id, request_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardNotVerifiedView(views.View):
    """POST /api/admin/lanyard/<id>/not-verified/ — a Level 2 check failed and was not fixed within 14 days"""

    def post(
        self, request: http.HttpRequest, profile_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(
            request,
            lanyard_schema.NotVerifiedSchema(),
            lambda data: lanyard_review.mark_not_verified(profile_id, request.user, data),
        )
