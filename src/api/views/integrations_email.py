import json
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from src.api.services import mailbox


def _json_response(data: dict, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(data),
        status=status,
    )


def _json_call(request: http.HttpRequest, call: typing.Callable[[int, dict], dict], read_body: bool = False):
    if not request.user or not request.user.is_authenticated:
        return _json_response({"message": "User not authenticated"}, status=401)
    company_id = getattr(request, "company_id", None)
    if not company_id:
        return _json_response({"message": "No company found in token"}, status=400)
    data: dict = {}
    if read_body:
        try:
            data = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        if not isinstance(data, dict) or not isinstance(data.get("delete_history", False), bool):
            return _json_response({"message": "Invalid payload parameters"}, status=400)
    try:
        return _json_response({"data": call(company_id, data)})
    except mailbox.MailboxError as e:
        return _json_response({"message": e.message, "error_code": e.error_code}, status=e.status)


class MailboxView(views.View):
    """GET /api/integrations/email/ — the connected mailbox (company admin, plan with order tracking)"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, lambda company_id, data: mailbox.mailbox_payload(company_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class MailboxConnectView(views.View):
    """POST /api/integrations/email/connect/ — the Google consent URL to connect Gmail (read-only)"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, lambda company_id, data: mailbox.start_connect(company_id, request.user))


class MailboxCallbackView(views.View):
    """GET /api/integrations/email/google/callback/ — Google's redirect after consent (no JWT: the signed state says
    who). Always redirects back to Settings > Integrations > Email with the outcome."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        target = mailbox.finish_connect(request.GET.get("code"), request.GET.get("state"), request.GET.get("error"))
        return http.HttpResponseRedirect(target)


@method_decorator(csrf_exempt, name="dispatch")
class MailboxDisconnectView(views.View):
    """POST /api/integrations/email/disconnect/ — disconnects the mailbox, revoking our Google access"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lambda company_id, data: mailbox.disconnect(company_id, request.user, data.get("delete_history", False)),
            read_body=True,
        )


@method_decorator(csrf_exempt, name="dispatch")
class MailboxSendersView(views.View):
    """GET /api/integrations/email/senders/ — the suppliers found in the mailbox; POST {key, included} includes or
    excludes one (exclude also removes what its emails added)."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, lambda company_id, data: mailbox.senders(company_id, request.user))

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, lambda company_id, data: mailbox.set_sender(company_id, request.user, data), True)
