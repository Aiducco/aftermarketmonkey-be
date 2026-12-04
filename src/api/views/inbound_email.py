import json
import logging
import typing

import simplejson
from django import http, views
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from src.api.services import inbound_email as inbound_email_services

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
    POST /api/inbound-email/resend/ — Resend inbound email webhook (no auth; Svix signature)
    """

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        body = request.body
        try:
            inbound_email_services.verify_svix_signature(
                body,
                request.headers.get("svix-id", ""),
                request.headers.get("svix-timestamp", ""),
                request.headers.get("svix-signature", ""),
            )
        except inbound_email_services.WebhookNotConfigured:
            logger.error("[inbound_email] webhook secret missing or invalid -- rejecting")
            return _json_response({"message": "Webhook not configured"}, status=503)
        except inbound_email_services.InvalidSignature as exc:
            logger.warning("[inbound_email] rejected webhook: %s", exc)
            return _json_response({"message": "Invalid signature"}, status=401)

        try:
            payload = json.loads(body)
        except (ValueError, UnicodeDecodeError):
            return _json_response({"message": "Invalid JSON body"}, status=400)

        status = inbound_email_services.record_event(request.headers["svix-id"], payload)
        return _json_response({"received": True, "status": status})
