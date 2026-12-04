import logging
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

logger = logging.getLogger(__name__)


def _json_response(data: dict, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(data),
        status=status,
    )


@method_decorator(csrf_exempt, name="dispatch")
class ResendInboundWebhookView(views.View):
    """
    POST /api/inbound-email/resend/ — Resend inbound email webhook (no auth; signature check comes with BE-13a)
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_response({"message": "Not implemented"}, status=501)
