"""Lanyard step 4: a shop's mailbox (Gmail, read-only) as a source of trade history.

Owners and Admins connect it with Google OAuth. We only ever download mail from known supplier sender domains
(SupplierEmailDomain) that the shop hasn't excluded, read each into an order event with AI (lanyard_ai), and keep only
those fields and the message id (LanyardTradeEvent), never the email. Backfill reads the last 12 months; after that a
cron (sync_lanyard_email) reads what arrived since the last history id. Disconnecting revokes our access and, if the
shop asks, deletes what we found.
"""

import datetime
import html
import io
import logging
import re
import threading
from decimal import Decimal, InvalidOperation

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.core import signing
from django.db import IntegrityError, close_old_connections, transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard, lanyard_trade
from src.api.services.lanyard import LanyardError
from src.integrations.clients.gmail import client as gmail
from src.integrations.services import lanyard_ai

logger = logging.getLogger(__name__)

STATE_SALT = "lanyard-gmail-connect"
STATE_MAX_AGE = 15 * 60
BACKFILL_DAYS = 365
MAX_MESSAGES_PER_SYNC = 2000
_PDF_MAX_BYTES = 5 * 1024 * 1024
_PDF_MAX_PER_MESSAGE = 2

EVENT_EMAIL_CONNECTED = "email_connected"
EVENT_EMAIL_DISCONNECTED = "email_disconnected"
EVENT_SENDER_EXCLUDED = "email_sender_excluded"

ERROR_NOT_CONFIGURED = "not_configured"
ERROR_NOT_CONNECTED = "not_connected"

Connection = src_models.LanyardEmailConnection


def _iso(value: datetime.datetime | None) -> str | None:
    return value.isoformat() + "Z" if value else None


def _connection_payload(connection: Connection | None) -> dict | None:
    if connection is None or connection.status == Connection.STATUS_DISCONNECTED:
        return None
    return {
        "kind": connection.kind,
        "email": connection.email,
        "status": connection.status,
        "connected_at": _iso(connection.connected_at),
        "last_sync_at": _iso(connection.last_sync_at),
        "backfill_done": connection.backfill_done_at is not None,
        "messages_read": connection.messages_read,
        "orders_found": src_models.LanyardTradeEvent.objects.filter(
            profile__company_id=connection.company_id, excluded=False
        )
        .exclude(kind=src_models.LanyardTradeEvent.KIND_OTHER)
        .count(),
    }


def _supplier_names() -> list[str]:
    """The suppliers we read, by name, once each ("Keystone Automotive (LKQ)" counts as Keystone Automotive)."""
    names: list[str] = []
    for name in (
        src_models.SupplierEmailDomain.objects.filter(active=True)
        .order_by("id")
        .values_list("supplier_name", flat=True)
    ):
        base = re.sub(r"\s*\(.*\)$", "", name)
        if base not in names:
            names.append(base)
    return names


def email_payload(company_id: int) -> dict:
    connection = Connection.objects.filter(company_id=company_id).first()
    return {
        "available": gmail.is_configured(),
        "connection": _connection_payload(connection),
        "supplier_domains": _supplier_names(),
    }


# ---------------------------------------------------------------------------------------------------------------------
# Connect and disconnect


def start_connect(company_id: int, user: auth_models.User) -> dict:
    """The Google consent URL. The state carries who asked (signed, 15 minutes): the callback has no JWT."""
    lanyard.require_editor(user, company_id)
    if not gmail.is_configured():
        raise LanyardError("Connecting Gmail isn't available yet", ERROR_NOT_CONFIGURED, 503)
    state = signing.dumps({"c": company_id, "u": user.id}, salt=STATE_SALT)
    return {"url": gmail.auth_url(state, login_hint=user.email or None)}


def _return_path(result: str) -> str:
    return "{}/settings/lanyard?section=connections&gmail={}".format(settings.FRONTEND_BASE_URL.rstrip("/"), result)


def finish_connect(code: str | None, state: str | None, error: str | None) -> str:
    """Google's redirect back. Returns where to send the browser: connected, denied, expired or failed."""
    try:
        data = signing.loads(state or "", salt=STATE_SALT, max_age=STATE_MAX_AGE)
    except signing.BadSignature:
        return _return_path("expired")
    if error or not code:
        return _return_path("denied")
    company_id, user = data["c"], auth_models.User.objects.filter(id=data["u"], is_active=True).first()
    if user is None or not lanyard.can_edit(user, company_id):
        return _return_path("failed")
    try:
        tokens = gmail.exchange_code(code)
        refresh_token = tokens.get("refresh_token")
        if not refresh_token:
            return _return_path("failed")
        if "gmail.readonly" not in (tokens.get("scope") or ""):
            # The shop unticked the Gmail box on Google's screen.
            gmail.revoke(refresh_token)
            return _return_path("denied")
        address = gmail.GmailClient(refresh_token).profile().get("emailAddress", "")
    except gmail.GmailError:
        logger.exception("Gmail connect failed for company %s", company_id)
        return _return_path("failed")

    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        connection, _ = Connection.objects.select_for_update().get_or_create(
            company_id=company_id, defaults={"email": address, "connected_at": timezone.now()}
        )
        changed_mailbox = connection.email.lower() != address.lower()
        connection.email = address
        connection.refresh_token_encrypted = lanyard._fernet().encrypt(refresh_token.encode()).decode()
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
        lanyard.log_event(profile, user, EVENT_EMAIL_CONNECTED, email=address)
        connection_id = connection.id
        transaction.on_commit(lambda: sync_in_background(connection_id))
    return _return_path("connected")


def disconnect(company_id: int, user: auth_models.User, delete_history: bool) -> dict:
    lanyard.require_editor(user, company_id)
    connection = Connection.objects.filter(company_id=company_id).exclude(status=Connection.STATUS_DISCONNECTED).first()
    if connection is None:
        raise LanyardError("No mailbox is connected", ERROR_NOT_CONNECTED, 404)
    token = _refresh_token(connection)
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        connection.status = Connection.STATUS_DISCONNECTED
        connection.refresh_token_encrypted = None
        connection.history_id = None
        connection.backfill_done_at = None
        connection.messages_read = 0
        connection.disconnected_at = timezone.now()
        connection.save()
        deleted = 0
        if delete_history:
            deleted, _ = src_models.LanyardTradeEvent.objects.filter(profile=profile).delete()
        lanyard.log_event(profile, user, EVENT_EMAIL_DISCONNECTED, deleted=deleted)
    if deleted:
        lanyard.refresh_trade_for_company(company_id, user)
    if token:
        gmail.revoke(token)
    return email_payload(company_id)


def _refresh_token(connection: Connection) -> str | None:
    if not connection.refresh_token_encrypted:
        return None
    try:
        return lanyard._fernet().decrypt(connection.refresh_token_encrypted.encode()).decode()
    except Exception:
        logger.exception("Could not decrypt the Gmail token of company %s", connection.company_id)
        return None


# ---------------------------------------------------------------------------------------------------------------------
# Senders


def _domain_of(address: str) -> str:
    match = re.search(r"<([^>]+)>", address)
    email = (match.group(1) if match else address).strip().lower()
    return email.rsplit("@", 1)[-1] if "@" in email else ""


def _address_of(address: str) -> str:
    match = re.search(r"<([^>]+)>", address)
    return (match.group(1) if match else address).strip().lower()


def _supplier_for(domain: str) -> src_models.SupplierEmailDomain | None:
    """The supplier domain, also for a subdomain (orders.turn14.com -> turn14.com)."""
    candidates = [domain]
    pieces = domain.split(".")
    candidates += [".".join(pieces[i:]) for i in range(1, len(pieces) - 1)]
    found = {
        row.domain: row for row in src_models.SupplierEmailDomain.objects.filter(domain__in=candidates, active=True)
    }
    for candidate in candidates:
        if candidate in found:
            return found[candidate]
    return None


def _excluded(profile_id: int) -> set[str]:
    return set(src_models.LanyardExcludedSender.objects.filter(profile_id=profile_id).values_list("sender", flat=True))


def _is_excluded(sender: str, domain: str, excluded: set[str]) -> bool:
    return sender in excluded or domain in excluded


def senders(company_id: int) -> dict:
    """The senders we read mail from and what we found, plus the ones the shop excluded."""
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile is None:
        return {"senders": [], "excluded": []}
    counted = {event.id for event in lanyard_trade.counted_email_events(company_id)}
    rows: dict[str, dict] = {}
    for event in src_models.LanyardTradeEvent.objects.filter(profile=profile).order_by("-occurred_on", "-id"):
        entry = rows.setdefault(
            event.sender,
            {
                "sender": event.sender,
                "domain": event.sender_domain,
                "supplier_name": event.supplier_name,
                "messages": 0,
                "orders": 0,
                "last_on": event.occurred_on.isoformat(),
                "excluded": event.excluded,
                "recent": [],
            },
        )
        entry["messages"] += 1
        if event.kind != src_models.LanyardTradeEvent.KIND_OTHER:
            entry["orders"] += 1
        if len(entry["recent"]) < 5:
            entry["recent"].append(
                {
                    "subject": event.subject,
                    "kind": event.kind,
                    "on": event.occurred_on.isoformat(),
                    "order_ref": event.order_ref,
                    "counted": event.id in counted,
                    "matched": event.matched,
                }
            )
    excluded = list(
        src_models.LanyardExcludedSender.objects.filter(profile=profile)
        .order_by("-excluded_at")
        .values_list("sender", flat=True)
    )
    return {"senders": sorted(rows.values(), key=lambda row: row["last_on"], reverse=True), "excluded": excluded}


def exclude_sender(company_id: int, user: auth_models.User, sender: str) -> dict:
    """Stops reading an address or a whole domain; what we found from it no longer counts."""
    lanyard.require_editor(user, company_id)
    value = (sender or "").strip().lower()
    if not value or len(value) > 255:
        raise LanyardError("Choose a sender", lanyard.ERROR_INVALID_FIELD, 400, field="sender")
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        try:
            with transaction.atomic():
                src_models.LanyardExcludedSender.objects.create(profile=profile, sender=value, excluded_by=user)
        except IntegrityError:
            pass
        events = src_models.LanyardTradeEvent.objects.filter(profile=profile)
        field = "sender" if "@" in value else "sender_domain"
        events.filter(**{field: value}).update(excluded=True)
        lanyard.log_event(profile, user, EVENT_SENDER_EXCLUDED, sender=value)
    lanyard.refresh_trade_for_company(company_id, user)
    return senders(company_id)


def include_sender(company_id: int, user: auth_models.User, sender: str) -> dict:
    """Undo an exclusion: what we found from it counts again (new mail is read from the next sync)."""
    lanyard.require_editor(user, company_id)
    value = (sender or "").strip().lower()
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        src_models.LanyardExcludedSender.objects.filter(profile=profile, sender=value).delete()
        field = "sender" if "@" in value else "sender_domain"
        still = _excluded(profile.id)
        for event in src_models.LanyardTradeEvent.objects.filter(profile=profile, **{field: value}):
            if not _is_excluded(event.sender, event.sender_domain, still):
                event.excluded = False
                event.save(update_fields=["excluded"])
    lanyard.refresh_trade_for_company(company_id, user)
    return senders(company_id)


# ---------------------------------------------------------------------------------------------------------------------
# Sync


def sync_in_background(connection_id: int) -> None:
    thread = threading.Thread(target=_sync_thread, args=(connection_id,), daemon=True)
    thread.start()


def _sync_thread(connection_id: int) -> None:
    try:
        connection = Connection.objects.filter(id=connection_id).first()
        if connection is not None:
            sync(connection)
    except Exception:
        logger.exception("Lanyard email sync failed for connection %s", connection_id)
    finally:
        close_old_connections()


def _supplier_query(excluded: set[str], days: int) -> str:
    domains = sorted(src_models.SupplierEmailDomain.objects.filter(active=True).values_list("domain", flat=True))
    senders_part = " OR ".join("@" + d for d in domains if d not in excluded)
    minus = " ".join("-from:" + (s if "@" in s else "@" + s) for s in sorted(excluded))
    return "from:({}) newer_than:{}d {}".format(senders_part, days, minus).strip()


def sync(connection: Connection, limit: int = MAX_MESSAGES_PER_SYNC) -> dict:
    """Reads new supplier mail. The first run is the 12-month backfill. Returns {read, orders, skipped}."""
    if connection.status != Connection.STATUS_CONNECTED:
        return {"read": 0, "orders": 0, "skipped": 0}
    token = _refresh_token(connection)
    if not token:
        _mark_reconnect(connection, "No stored access")
        return {"read": 0, "orders": 0, "skipped": 0}
    profile = src_models.LanyardProfile.objects.get(company_id=connection.company_id)
    excluded = _excluded(profile.id)
    client = gmail.GmailClient(token)
    try:
        latest_history = client.profile().get("historyId")
        if connection.backfill_done_at is None or connection.history_id is None:
            ids = client.list_message_ids(_supplier_query(excluded, BACKFILL_DAYS), limit=limit)
        else:
            try:
                ids, latest_history = client.added_message_ids(connection.history_id)
            except gmail.GmailError as e:
                if e.status != 404:
                    raise
                ids = client.list_message_ids(_supplier_query(excluded, 30), limit=limit)
        known = set(
            src_models.LanyardTradeEvent.objects.filter(profile=profile, message_id__in=ids).values_list(
                "message_id", flat=True
            )
        )
        counts = {"read": 0, "orders": 0, "skipped": 0}
        for message_id in ids:
            if message_id in known:
                continue
            outcome = _read_message(client, profile, message_id, excluded)
            counts[outcome] += 1
    except gmail.GmailError as e:
        if e.revoked:
            _mark_reconnect(connection, "Google access was removed")
            return {"read": 0, "orders": 0, "skipped": 0}
        raise

    now = timezone.now()
    Connection.objects.filter(id=connection.id).update(
        history_id=latest_history or connection.history_id,
        backfill_done_at=connection.backfill_done_at or now,
        last_sync_at=now,
        messages_read=connection.messages_read + counts["read"] + counts["orders"],
    )
    lanyard.refresh_trade_for_company(connection.company_id)
    return counts


def _mark_reconnect(connection: Connection, reason: str) -> None:
    Connection.objects.filter(id=connection.id).update(status=Connection.STATUS_NEEDS_RECONNECT, status_reason=reason)


def _text_of(client: gmail.GmailClient, message: dict) -> str:
    """Plain text of the body (HTML stripped when there is no plain part) plus the text of up to 2 PDFs."""
    plain, rich, pdfs = [], [], []
    for part in gmail.parts(message.get("payload", {})):
        mime = (part.get("mimeType") or "").lower()
        body = part.get("body") or {}
        if mime == "text/plain" and body.get("data"):
            plain.append(gmail.decode_body(body["data"]).decode("utf-8", "replace"))
        elif mime == "text/html" and body.get("data"):
            rich.append(gmail.decode_body(body["data"]).decode("utf-8", "replace"))
        elif mime == "application/pdf" and body.get("attachmentId") and (body.get("size") or 0) <= _PDF_MAX_BYTES:
            pdfs.append(body["attachmentId"])
    if plain:
        text = "\n".join(plain)
    else:
        text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", "\n".join(rich), flags=re.S | re.I)
        text = html.unescape(re.sub(r"<[^>]+>", " ", text))
    text = re.sub(r"[ \t]+", " ", text)
    for attachment_id in pdfs[:_PDF_MAX_PER_MESSAGE]:
        try:
            from pypdf import PdfReader

            reader = PdfReader(io.BytesIO(client.attachment(message["id"], attachment_id)))
            text += "\n\n[PDF]\n" + "\n".join((page.extract_text() or "") for page in reader.pages[:5])
        except Exception:
            logger.warning("Could not read a PDF in message %s", message.get("id"))
    return text


def _parse_amount(value: str | None) -> Decimal | None:
    if not value:
        return None
    try:
        amount = Decimal(re.sub(r"[^0-9.]", "", value))
    except InvalidOperation:
        return None
    return amount if Decimal("0") < amount < Decimal("10000000") else None


def _parse_date(value: str | None, fallback: datetime.date) -> datetime.date:
    try:
        parsed = datetime.date.fromisoformat((value or "")[:10])
    except ValueError:
        return fallback
    # A date the email shows far from when it was sent is a misread (a due date, a part number).
    return parsed if abs((parsed - fallback).days) <= 120 else fallback


def _known_order(company_id: int, provider_id: int | None, order_ref: str | None) -> bool:
    if not order_ref:
        return False
    ref = order_ref.strip()
    pos = src_models.PurchaseOrderDistributorOrder.objects.filter(
        purchase_order__company_id=company_id, distributor_order_number__iexact=ref
    )
    external = src_models.ExternalPurchaseOrder.objects.filter(
        company_id=company_id, distributor_order_number__iexact=ref
    )
    if provider_id:
        pos = pos.filter(purchase_order__company_provider__provider_id=provider_id)
        external = external.filter(company_provider__provider_id=provider_id)
    return pos.exists() or external.exists()


def _read_message(client: gmail.GmailClient, profile, message_id: str, excluded: set[str]) -> str:
    """Reads one message into a LanyardTradeEvent. Returns 'orders' (an order event), 'read' (kept as other) or
    'skipped' (not a supplier, excluded, or not readable now: tried again next sync)."""
    message = client.message(message_id)
    from_header = gmail.header(message, "From")
    sender, domain = _address_of(from_header), _domain_of(from_header)
    supplier = _supplier_for(domain)
    if supplier is None or _is_excluded(sender, domain, excluded) or _is_excluded(sender, supplier.domain, excluded):
        return "skipped"
    sent_on = datetime.datetime.utcfromtimestamp(int(message.get("internalDate", "0")) / 1000).date()
    subject = gmail.header(message, "Subject")[:255]
    if not lanyard_ai.is_configured():
        return "skipped"
    try:
        read = lanyard_ai.read_supplier_email(from_header, subject, sent_on.isoformat(), _text_of(client, message))
    except lanyard_ai.LanyardAIError:
        return "skipped"
    order_ref = (read.get("order_ref") or "").strip()[:128] or None
    kind = read.get("kind") or src_models.LanyardTradeEvent.KIND_OTHER
    item_count = read.get("item_count")
    try:
        src_models.LanyardTradeEvent.objects.create(
            profile=profile,
            provider=supplier.provider,
            supplier_name=supplier.supplier_name,
            sender=sender,
            sender_domain=supplier.domain,
            message_id=message_id,
            subject=subject or None,
            kind=kind,
            order_ref=order_ref,
            occurred_on=_parse_date(read.get("order_date"), sent_on),
            amount=_parse_amount(read.get("total")),
            item_count=item_count if isinstance(item_count, int) and 0 <= item_count < 10000 else None,
            matched=_known_order(profile.company_id, supplier.provider_id, order_ref),
        )
    except IntegrityError:
        return "skipped"
    return "read" if kind == src_models.LanyardTradeEvent.KIND_OTHER else "orders"
