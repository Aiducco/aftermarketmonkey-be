import base64
import binascii
import email.utils
import hashlib
import hmac
import logging
import time
import typing

from django.conf import settings

from src import models

logger = logging.getLogger(__name__)

_LOG_PREFIX = "[inbound_email]"
SIGNATURE_TOLERANCE_SECONDS = 5 * 60
EVENT_EMAIL_RECEIVED = "email.received"
# Recorded for events addressed to another environment's inbox; the processor never picks it up.
STATUS_IGNORED_WRONG_RECIPIENT = "ignored_wrong_recipient"
_DONE_STATUSES = (*models.InboundEmail.FINAL_STATUSES, STATUS_IGNORED_WRONG_RECIPIENT)


class WebhookNotConfigured(Exception):
    pass


class InvalidSignature(Exception):
    pass


def _signing_key() -> bytes:
    secret = str(getattr(settings, "RESEND_INBOUND_WEBHOOK_SECRET", "") or "").strip()
    if not secret:
        raise WebhookNotConfigured("RESEND_INBOUND_WEBHOOK_SECRET is unset")
    if secret.startswith("whsec_"):
        secret = secret[len("whsec_") :]
    try:
        return base64.b64decode(secret, validate=True)
    except (binascii.Error, ValueError):
        raise WebhookNotConfigured("RESEND_INBOUND_WEBHOOK_SECRET is not valid base64")


def verify_svix_signature(body: bytes, svix_id: str, svix_timestamp: str, svix_signature: str) -> None:
    """Raises WebhookNotConfigured (no secret) or InvalidSignature (missing, stale or wrong signature)."""
    key = _signing_key()
    if not (svix_id and svix_timestamp and svix_signature):
        raise InvalidSignature("missing svix headers")
    try:
        timestamp = int(svix_timestamp)
    except ValueError:
        raise InvalidSignature("bad timestamp")
    if abs(time.time() - timestamp) > SIGNATURE_TOLERANCE_SECONDS:
        raise InvalidSignature("timestamp outside tolerance")

    signed = f"{svix_id}.{svix_timestamp}.".encode() + body
    expected = base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()
    for part in svix_signature.split():
        version, _, value = part.partition(",")
        if version == "v1" and hmac.compare_digest(value.encode(), expected.encode()):
            return
    raise InvalidSignature("no matching signature")


def _address(value: typing.Any) -> str:
    """Bare lower-cased address from 'Name <a@b.c>' or 'a@b.c'."""
    return email.utils.parseaddr(str(value or ""))[1].strip().lower()


def record_event(svix_id: str, payload: typing.Any) -> str:
    """
    Records a verified Resend event and returns the webhook status:
    queued | duplicate | ignored_event | ignored_wrong_recipient. No network call.
    """
    if not isinstance(payload, dict) or payload.get("type") != EVENT_EMAIL_RECEIVED:
        return "ignored_event"
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}

    to_raw = data.get("to") or []
    if isinstance(to_raw, str):
        to_raw = [to_raw]
    to_emails = [str(t) for t in to_raw] if isinstance(to_raw, list) else []
    ours = str(getattr(settings, "DIRECT_BRANDS_INBOUND_ADDRESS", "") or "").strip().lower()
    addressed_to_us = bool(ours) and ours in {_address(t) for t in to_emails}

    row, created = models.InboundEmail.objects.get_or_create(
        event_id=svix_id,
        defaults={
            "email_id": str(data.get("email_id") or "")[:255],
            "from_email": _address(data.get("from"))[:255],
            "to_emails": to_emails,
            "subject": str(data.get("subject") or "")[:998],
            "status": models.InboundEmail.STATUS_RECEIVED if addressed_to_us else STATUS_IGNORED_WRONG_RECIPIENT,
        },
    )
    if not addressed_to_us:
        return "ignored_wrong_recipient"
    if not created and row.status in _DONE_STATUSES:
        return "duplicate"
    return "queued"
