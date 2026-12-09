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
from src.api.services import lanyard_certificates, lanyard_channels, lanyard_review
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


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardFlagView(views.View):
    """POST /api/admin/lanyard/<id>/flags/<flag_id>/ — clear or confirm a risk flag (a note is required)"""

    def post(
        self, request: http.HttpRequest, profile_id: int, flag_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(
            request,
            lanyard_schema.DecideFlagSchema(),
            lambda data: lanyard_review.decide_flag(profile_id, flag_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardChannelView(views.View):
    """POST /api/admin/lanyard/<id>/channels/<channel_id>/ — verify, fail or reopen an online channel (CR-11)"""

    def post(
        self, request: http.HttpRequest, profile_id: int, channel_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        def run(data: dict) -> dict:
            lanyard_channels.staff_decide(profile_id, channel_id, request.user, data)
            return lanyard_review.get_case(profile_id, request.user)

        return _run(request, lanyard_schema.DecideChannelSchema(), run)


# ---------------------------------------------------------------------------------------------------------------------
# Resale certificate forms


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardTemplatesView(views.View):
    """GET /api/admin/lanyard/certificate-templates/ — every form and version, plus the value keys a field map can use.
    POST (multipart: code, name, covers_states, field_map, statement_text, validity_rule,
    accepts_electronic_signature, notes, file) — a new version, made active; without a file it reuses the last PDF.
    Staff only"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _run(request, None, lambda data: lanyard_certificates.list_templates())

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _run(
            request,
            None,
            lambda data: lanyard_certificates.create_version(
                request.user, request.POST.dict(), request.FILES.get("file")
            ),
        )


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardTemplateView(views.View):
    """GET /api/admin/lanyard/certificate-templates/<id>/ — one version with its field map and the PDF's fields.
    PATCH {name?, statement_text?, validity_rule?, accepts_electronic_signature?, active?, notes?}. Staff only"""

    def get(
        self, request: http.HttpRequest, template_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(request, None, lambda data: lanyard_certificates.get_template(template_id))

    def patch(
        self, request: http.HttpRequest, template_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _run(
            request,
            lanyard_schema.UpdateCertificateTemplateSchema(),
            lambda data: lanyard_certificates.update_template(template_id, data),
        )


class AdminLanyardTemplatePdfView(views.View):
    """GET /api/admin/lanyard/certificate-templates/<id>/pdf/?sample=1 — the blank form, or filled with made-up
    details to check the field map. Staff only"""

    def get(
        self, request: http.HttpRequest, template_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        denied = _require_staff(request)
        if denied:
            return denied
        try:
            pdf, file_name = lanyard_certificates.template_pdf(template_id, sample=request.GET.get("sample") == "1")
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        response = http.HttpResponse(pdf, content_type="application/pdf")
        response["Content-Disposition"] = 'inline; filename="{}"'.format(file_name.replace('"', ""))
        return response


@method_decorator(csrf_exempt, name="dispatch")
class AdminLanyardCertificatePdfView(views.View):
    """GET /api/admin/lanyard/certificates/<id>/pdf/ — a shop's issued certificate, for the case page. Staff only"""

    def get(
        self, request: http.HttpRequest, certificate_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        denied = _require_staff(request)
        if denied:
            return denied
        try:
            pdf, file_name = lanyard_certificates.admin_certificate_pdf(certificate_id)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        response = http.HttpResponse(pdf, content_type="application/pdf")
        response["Content-Disposition"] = 'inline; filename="{}"'.format(file_name)
        return response
