"""Order emails, Part 1: a company's mailbox (Gmail, read-only) connected under Settings > Integrations > Email.

Owners and admins of a company on a plan with order tracking connect it with Google OAuth. This part only connects and
disconnects: nothing reads mail yet (Part 2). Independent of Lanyard: own model, own Fernet key, own redirect URI.
"""

import datetime
import logging

from cryptography import fernet
from django.conf import settings
from django.contrib.auth import models as auth_models
from django.core import signing
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import billing, company_settings
from src.integrations.clients.gmail import client as gmail

logger = logging.getLogger(__name__)

STATE_SALT = "mailbox-gmail-connect"
STATE_MAX_AGE = 15 * 60

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_IN_PLAN = "order_tracking_not_in_plan"
ERROR_NOT_CONFIGURED = "not_configured"
ERROR_NOT_CONNECTED = "not_connected"
ERROR_INVALID = "invalid_payload"

Connection = src_models.MailboxConnection


class MailboxError(Exception):
    def __init__(self, message: str, error_code: str, status: int = 400):
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.status = status


def _fernet() -> fernet.Fernet:
    key = settings.MAILBOX_FERNET_KEY
    if not key:
        raise MailboxError("Connecting a mailbox isn't available yet", ERROR_NOT_CONFIGURED, 503)
    return fernet.Fernet(key.encode() if isinstance(key, str) else key)


def _is_available() -> bool:
    return bool(gmail.is_configured() and settings.MAILBOX_GOOGLE_REDIRECT_URI and settings.MAILBOX_FERNET_KEY)


def _require_admin_and_plan(user, company_id: int) -> None:
    ok, err = company_settings._is_company_admin(user, company_id)
    if not ok:
        raise MailboxError(err or "Company admin access required", ERROR_ADMIN_REQUIRED, 403)
    _require_plan(company_id)


def _require_plan(company_id: int) -> None:
    if not billing.has_order_tracking(company_id):
        raise MailboxError("Your plan doesn't include order tracking", ERROR_NOT_IN_PLAN, 403)


def _iso(value: datetime.datetime | None) -> str | None:
    if value is None:
        return None
    if timezone.is_aware(value):
        value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value.isoformat() + "Z"


def _connected_by(user: auth_models.User | None) -> dict | None:
    if user is None:
        return None
    return {"name": user.get_full_name().strip() or None, "email": user.email or None}


def _connection_payload(connection: Connection | None) -> dict | None:
    if connection is None or connection.status == Connection.STATUS_DISCONNECTED:
        return None
    return {
        "kind": connection.kind,
        "email": connection.email,
        "status": connection.status,
        "connected_at": _iso(connection.connected_at),
        "connected_by": _connected_by(connection.connected_by),
        "last_sync_at": _iso(connection.last_sync_at),
        "backfill_done": connection.backfill_done_at is not None,
        "messages_read": connection.messages_read,
    }


def _payload(company_id: int) -> dict:
    connection = Connection.objects.select_related("connected_by").filter(company_id=company_id).first()
    return {"available": _is_available(), "connection": _connection_payload(connection)}


def mailbox_payload(company_id: int, user) -> dict:
    _require_admin_and_plan(user, company_id)
    return _payload(company_id)


def start_connect(company_id: int, user: auth_models.User) -> dict:
    """The Google consent URL. The state carries who asked (signed, 15 minutes): the callback has no JWT."""
    _require_admin_and_plan(user, company_id)
    if not _is_available():
        raise MailboxError("Connecting a mailbox isn't available yet", ERROR_NOT_CONFIGURED, 503)
    state = signing.dumps({"c": company_id, "u": user.id}, salt=STATE_SALT)
    url = gmail.auth_url(state, login_hint=user.email or None, redirect_uri=settings.MAILBOX_GOOGLE_REDIRECT_URI)
    return {"url": url}


def _return_path(result: str) -> str:
    return "{}/settings/integrations?tab=email&email={}".format(settings.FRONTEND_BASE_URL.rstrip("/"), result)


def finish_connect(code: str | None, state: str | None, error: str | None) -> str:
    """Google's redirect back. Returns where to send the browser: connected, denied, expired or failed."""
    try:
        data = signing.loads(state or "", salt=STATE_SALT, max_age=STATE_MAX_AGE)
    except signing.BadSignature:
        return _return_path("expired")
    if error or not code:
        return _return_path("denied")
    company_id = data["c"]
    user = auth_models.User.objects.filter(id=data["u"], is_active=True).first()
    if user is None:
        return _return_path("failed")
    try:
        _require_admin_and_plan(user, company_id)
        key = _fernet()
    except MailboxError:
        return _return_path("failed")
    try:
        tokens = gmail.exchange_code(code, redirect_uri=settings.MAILBOX_GOOGLE_REDIRECT_URI)
        refresh_token = tokens.get("refresh_token")
        if not refresh_token:
            return _return_path("failed")
        if "gmail.readonly" not in (tokens.get("scope") or ""):
            # The user unticked the Gmail box on Google's screen.
            gmail.revoke(refresh_token)
            return _return_path("denied")
        address = gmail.GmailClient(refresh_token).profile().get("emailAddress", "")
    except gmail.GmailError:
        logger.exception("Mailbox connect failed for company %s", company_id)
        return _return_path("failed")

    with transaction.atomic():
        connection, _ = Connection.objects.select_for_update().get_or_create(
            company_id=company_id, defaults={"email": address, "connected_at": timezone.now()}
        )
        changed_mailbox = connection.email.lower() != address.lower()
        connection.email = address
        connection.refresh_token_encrypted = key.encrypt(refresh_token.encode()).decode()
        connection.status = Connection.STATUS_CONNECTED
        connection.status_reason = None
        connection.connected_by = user
        connection.connected_at = timezone.now()
        connection.disconnected_at = None
        if changed_mailbox or connection.history_id is None:
            connection.history_id = None
            connection.backfill_done_at = None
            connection.messages_read = 0
        connection.save()
    return _return_path("connected")


def disconnect(company_id: int, user: auth_models.User, delete_history: bool) -> dict:
    """Stops reading the mailbox and revokes our Google access. delete_history: also delete what was read from it
    (order_emails.delete_history)."""
    _require_admin_and_plan(user, company_id)
    connection = Connection.objects.filter(company_id=company_id).exclude(status=Connection.STATUS_DISCONNECTED).first()
    if connection is None:
        raise MailboxError("No mailbox is connected", ERROR_NOT_CONNECTED, 404)
    token = _refresh_token(connection)
    with transaction.atomic():
        connection.status = Connection.STATUS_DISCONNECTED
        connection.status_reason = None
        connection.refresh_token_encrypted = None
        connection.history_id = None
        connection.backfill_done_at = None
        connection.last_sync_at = None
        connection.messages_read = 0
        connection.disconnected_at = timezone.now()
        connection.save()
        if delete_history:
            from src.api.services import order_emails

            order_emails.delete_history(company_id)
    if token:
        gmail.revoke(token)
    return _payload(company_id)


def senders(company_id: int, user) -> dict:
    """The suppliers found in the mailbox (order_emails.senders)."""
    _require_admin_and_plan(user, company_id)
    from src.api.services import order_emails

    return {"suppliers": [_serialize_supplier(r) for r in order_emails.senders(company_id)]}


def set_sender(company_id: int, user, data: dict) -> dict:
    """{"key": str, "included": bool}: include or exclude one supplier (order_emails.set_supplier_included)."""
    _require_admin_and_plan(user, company_id)
    key, included = data.get("key"), data.get("included")
    if not isinstance(key, str) or not key.strip() or len(key) > 128 or not isinstance(included, bool):
        raise MailboxError("Invalid payload parameters", ERROR_INVALID, 400)
    if not Connection.objects.filter(company_id=company_id).exclude(status=Connection.STATUS_DISCONNECTED).exists():
        raise MailboxError("No mailbox is connected", ERROR_NOT_CONNECTED, 404)
    from src.api.services import order_emails

    order_emails.set_supplier_included(company_id, key.strip(), included)
    return senders(company_id, user)


def _serialize_supplier(row: dict) -> dict:
    return {
        "key": row["key"],
        "name": row["name"],
        "emails": row["emails"],
        "orders": row["orders"],
        "last_email_at": _iso(row["last_email_at"]),
        "included": row["included"],
    }


def _refresh_token(connection: Connection) -> str | None:
    if not connection.refresh_token_encrypted:
        return None
    try:
        return _fernet().decrypt(connection.refresh_token_encrypted.encode()).decode()
    except Exception:
        logger.exception("Could not decrypt the mailbox token of company %s", connection.company_id)
        return None
