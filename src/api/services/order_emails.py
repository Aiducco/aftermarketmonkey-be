"""Order emails, Part 2: read a connected mailbox's supplier order emails and fill order tracking with them.

Two steps, both idempotent:

1. ``read_new`` downloads what arrived since the last run (the first run: the last ``BACKFILL_DAYS``) and keeps, per
   email, only what Claude read from it (``MailboxMessage.read``: order events, numbers, lines, amounts, tracking
   numbers; never the email). Which emails are read in full: mail from a known supplier domain
   (``SupplierEmailDomain``, or a domain this mailbox already had order emails from), mail the shop sent to one, and
   whatever a header-only shortlist (Haiku, sender and subject) picks among the other senders.
2. ``apply`` writes the stored reads to orders, oldest email first. Each order event in an email is matched to
   1. an order placed through the app (supplier order number, or the PO number we sent),
   2. an order a distributor's API reported (order number or customer PO),
   3. an order already found in email (any of its order, PO or invoice numbers, same supplier),
   4. else, with no number at all, the one order its Gmail thread already belongs to,
   and otherwise becomes a new email order (``ExternalPurchaseOrder`` with source "email"). On orders from 1 and 2 the
   email only adds: timeline events (source email), boxes from tracking numbers (polled by the carrier poller like
   the others) and invoices (app orders). Account numbers never link orders.

The cron (``sync_order_emails``) runs both steps for mailboxes whose first read was approved (``backfill_done_at``
set by ``apply(..., approve=True)``); a new mailbox is read, reviewed with a dry run, then approved by a person.
"""

import collections
import concurrent.futures
import dataclasses
import datetime
import html
import logging
import re
import typing
from decimal import Decimal, InvalidOperation

from django.db import transaction
from django.db.models import Count, Q
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import billing
from src.integrations.clients.gmail import client as gmail
from src.integrations.orders import base as order_base
from src.integrations.services import carrier_tracking, order_email_ai, order_tracking

logger = logging.getLogger(__name__)

BACKFILL_DAYS = 90
FALLBACK_DAYS = 30
MAX_MESSAGES_PER_RUN = 5000
MAX_READS_PER_RUN = 1500
# Headers looked at per run, newest first. A first read of a busy mailbox takes several runs; each run saves what it
# read, so the next one goes on where it stopped (and a crash loses at most the reads in flight).
MAX_NEW_PER_RUN = 400
MAX_READ_ATTEMPTS = 3
# An order from a connected distributor whose API can report it is not created from email until this long after the
# email: the API sync usually finds it first, and the email then only fills it in.
API_GRACE = datetime.timedelta(days=2)
_WORKERS = 6
_PDF_MAX_BYTES = 5 * 1024 * 1024
_PDF_MAX_PER_MESSAGE = 2
_DATE_WINDOW_DAYS = 120

Message = src_models.MailboxMessage
Connection = src_models.MailboxConnection
External = src_models.ExternalPurchaseOrder
_K = src_enums.OrderEventKind
_EMAIL = src_enums.OrderEventSource.EMAIL.value

# Bulk senders many suppliers send through: the domain says nothing about the supplier.
_RELAY_DOMAINS = (
    "netsuite.com",
    "amazonses.com",
    "sendgrid.net",
    "mailchimpapp.net",
    "mcsv.net",
    "hubspotemail.net",
    "salesforce.com",
    "shopifyemail.com",
    "myshopify.com",
    "zendesk.com",
    "intuit.com",
    "quickbooks.com",
)
_PERSONAL_DOMAINS = ("gmail.com", "yahoo.com", "outlook.com", "hotmail.com", "icloud.com", "aol.com", "live.com")
_NAME_STOPWORDS = {"inc", "llc", "ltd", "pty", "co", "corp", "company", "usa", "the", "holdings", "group"}

# Read kind -> (event kind, label). quote, paid and other never write an event; open_orders_report writes one
# "Listed as open" per order (email orders only).
_EVENT_FOR_KIND = {
    "placed": (_K.ORDERED, "Ordered"),
    "confirmed": (_K.CONFIRMED, "Confirmed"),
    "updated": (_K.CONFIRMED, "Order updated"),
    "backordered": (_K.BACKORDERED, "Backordered"),
    "invoiced": (_K.INVOICED, "Invoiced"),
    "shipped": (_K.PACKAGE_SHIPPED, "Shipped"),
    "out_for_delivery": (_K.OUT_FOR_DELIVERY, "Out for delivery"),
    "delivered": (_K.PACKAGE_DELIVERED, "Delivered"),
    "cancelled": (_K.CANCELLED, "Cancelled"),
    "returned": (_K.CREDITED, "Returned"),
    "credited": (_K.CREDITED, "Credited"),
}
# Kinds that may start a new email order (a quote, payment or "other" email never does).
_CREATING_KINDS = frozenset(_EVENT_FOR_KIND) | {"open_orders_report"}
_ORDER_KINDS_FOR_TOTALS = ("placed", "confirmed", "updated", "invoiced")


# ---------------------------------------------------------------------------------------------------------------------
# Small helpers


def norm(value: typing.Optional[str]) -> typing.Optional[str]:
    """An order, PO or invoice number for comparing: letters and digits, upper case, no leading zeros. A value with
    no digit ("N/A", "shop") or shorter than 3 is not a number."""
    v = re.sub(r"[^A-Z0-9]", "", (value or "").upper()).lstrip("0")
    return v if len(v) >= 3 and re.search(r"[0-9]", v) else None


def _clean(value: typing.Optional[str], size: int = 128) -> typing.Optional[str]:
    value = (value or "").strip()
    return value[:size] if value else None


def _address(header_value: str) -> str:
    match = re.search(r"<([^>]+)>", header_value or "")
    return (match.group(1) if match else (header_value or "")).strip().lower()


def _domain(address: str) -> str:
    return address.rsplit("@", 1)[-1] if "@" in address else ""


def _addresses(header_value: str) -> typing.List[str]:
    return [_address(part) for part in re.split(r",(?![^<]*>)", header_value or "") if "@" in part]


def _name_key(name: typing.Optional[str]) -> typing.Optional[str]:
    tokens = [t for t in re.split(r"[^a-z0-9]+", (name or "").lower()) if t and t not in _NAME_STOPWORDS]
    return "n:" + "".join(tokens) if tokens else None


def _supplier_domain(domain: str) -> typing.Optional[src_models.SupplierEmailDomain]:
    """The known supplier domain, also for a subdomain (orders.turn14.com -> turn14.com)."""
    pieces = domain.split(".")
    candidates = [".".join(pieces[i:]) for i in range(0, max(1, len(pieces) - 1))]
    found = {
        row.domain: row
        for row in src_models.SupplierEmailDomain.objects.filter(domain__in=candidates, active=True).select_related(
            "provider"
        )
    }
    for candidate in candidates:
        if candidate in found:
            return found[candidate]
    return None


def _base_domain(domain: str) -> str:
    pieces = domain.split(".")
    return ".".join(pieces[-2:]) if len(pieces) >= 2 else domain


def _amount(value: typing.Optional[str]) -> typing.Optional[Decimal]:
    if not value:
        return None
    text = re.sub(r"[^0-9.\-]", "", value.replace(",", ""))
    try:
        amount = abs(Decimal(text))
    except InvalidOperation:
        return None
    return amount.quantize(Decimal("0.01")) if Decimal("0") < amount < Decimal("10000000") else None


def _line_price(value: typing.Any) -> typing.Optional[float]:
    """A line's unit price as a number, like the distributors' lines (the read keeps the text as shown, e.g. "$650.00")."""
    if isinstance(value, (int, float)):
        return float(value)
    amount = _amount(value) if isinstance(value, str) else None
    return float(amount) if amount is not None else None


def _date(value: typing.Optional[str], sent_on: datetime.date) -> typing.Optional[datetime.date]:
    """A read date; one far from when the email was sent is a misread (a due date, a part number)."""
    try:
        parsed = datetime.date.fromisoformat((value or "")[:10])
    except ValueError:
        return None
    return parsed if abs((parsed - sent_on).days) <= _DATE_WINDOW_DAYS else None


def _parts(lines: typing.Any) -> typing.Optional[typing.FrozenSet[typing.Tuple[str, float]]]:
    """The (part number, quantity) pairs of a read's lines; None when a line has no part number."""
    pairs = set()
    for line in lines or []:
        part = re.sub(r"[^A-Z0-9]", "", str(line.get("part_number") or "").upper())
        if not part:
            return None
        try:
            quantity = float(line.get("quantity") or 1)
        except (TypeError, ValueError):
            quantity = 1.0
        pairs.add((part, quantity))
    return frozenset(pairs) or None


def _number_shape(number: str) -> typing.Tuple[int, str]:
    """Numbers of one kind from one supplier share their length and first two characters (13055734 / 2002926636)."""
    return len(number), number[:2]


def _naive(value: datetime.datetime) -> datetime.datetime:
    if timezone.is_aware(value):
        return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


# ---------------------------------------------------------------------------------------------------------------------
# Step 1: read new mail


@dataclasses.dataclass
class ReadSummary:
    listed: int = 0
    new: int = 0
    shortlisted: int = 0
    read: int = 0
    orders: int = 0
    not_orders: int = 0
    skipped: int = 0
    failed: int = 0
    deferred: int = 0
    input_tokens: int = 0
    output_tokens: int = 0


def _refresh_token(connection: Connection) -> typing.Optional[str]:
    from src.api.services import mailbox  # the Part 1 service owns the key

    return mailbox._refresh_token(connection)


def _query(days: int) -> str:
    return "newer_than:{}d -in:chats -category:promotions -category:social".format(days)


def _learned_domains(connection: Connection) -> typing.Set[str]:
    """Domains this mailbox already had supplier order emails from."""
    return set(
        Message.objects.filter(connection=connection, outcome=Message.OUTCOME_ORDER, direction="in")
        .exclude(supplier_key__startswith="n:")
        .exclude(supplier_key__isnull=True)
        .values_list("supplier_key", flat=True)
    )


@dataclasses.dataclass
class _Candidate:
    message_id: str
    thread_id: typing.Optional[str]
    sent_at: datetime.datetime
    direction: str
    sender: str
    recipients: str
    subject: str
    supplier_key: typing.Optional[str]
    supplier_name: typing.Optional[str]
    known: bool


def _candidate(meta: dict, mailbox_address: str, learned: typing.Set[str]) -> _Candidate:
    sender_header = gmail.header(meta, "From")
    to_header = ", ".join(v for v in (gmail.header(meta, "To"), gmail.header(meta, "Cc")) if v)
    sender = _address(sender_header)
    outgoing = sender == mailbox_address.lower()
    # Naive UTC, like every stored datetime here (USE_TZ is off).
    sent_at = _naive(
        datetime.datetime.fromtimestamp(int(meta.get("internalDate") or "0") / 1000, tz=datetime.timezone.utc)
    )
    if outgoing:
        own = _domain(mailbox_address.lower())
        domains = [_domain(a) for a in _addresses(to_header) if _domain(a) and _domain(a) != own]
    else:
        domains = [_domain(sender)]
    key, name, known = None, None, False
    for domain in domains:
        if not domain or any(domain == r or domain.endswith("." + r) for r in _RELAY_DOMAINS):
            continue
        row = _supplier_domain(domain)
        if row is not None:
            key, name, known = row.domain, row.supplier_name, True
            break
        base = _base_domain(domain)
        if domain in _PERSONAL_DOMAINS:
            base = sender if not outgoing else None
        if base and base in learned:
            key, known = base, True
            break
        key = key or base
    return _Candidate(
        message_id=meta["id"],
        thread_id=meta.get("threadId"),
        sent_at=sent_at,
        direction="out" if outgoing else "in",
        sender=sender_header[:255],
        recipients=to_header[:500],
        subject=gmail.header(meta, "Subject")[:255],
        supplier_key=key,
        supplier_name=name,
        known=known,
    )


def _body_and_pdfs(client: gmail.GmailClient, message: dict) -> typing.Tuple[str, typing.List[bytes]]:
    plain, rich, pdf_ids = [], [], []
    for part in gmail.parts(message.get("payload", {})):
        mime = (part.get("mimeType") or "").lower()
        filename = (part.get("filename") or "").lower()
        body = part.get("body") or {}
        if mime == "text/plain" and body.get("data"):
            plain.append(gmail.decode_body(body["data"]).decode("utf-8", "replace"))
        elif mime == "text/html" and body.get("data"):
            rich.append(gmail.decode_body(body["data"]).decode("utf-8", "replace"))
        elif (mime == "application/pdf" or filename.endswith(".pdf")) and body.get("attachmentId"):
            if (body.get("size") or 0) <= _PDF_MAX_BYTES:
                pdf_ids.append(body["attachmentId"])
    if plain:
        text = "\n".join(plain)
    else:
        text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", "\n".join(rich), flags=re.S | re.I)
        text = re.sub(r"<br\s*/?>|</(p|div|tr|li|h\d)>", "\n", text, flags=re.I)
        text = html.unescape(re.sub(r"<[^>]+>", " ", text))
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text).strip()
    pdfs = []
    for attachment_id in pdf_ids[:_PDF_MAX_PER_MESSAGE]:
        try:
            pdfs.append(client.attachment(message["id"], attachment_id))
        except gmail.GmailError:
            logger.warning("Order emails: a PDF of message %s could not be downloaded", message.get("id"))
    return text, pdfs


def _read_one(client: gmail.GmailClient, mailbox_address: str, candidate: _Candidate) -> typing.Dict:
    """Network only (runs in a worker): {read, usage} or {error}."""
    try:
        message = client.message(candidate.message_id)
        text, pdfs = _body_and_pdfs(client, message)
        read, usage = order_email_ai.read_email(
            mailbox_address,
            candidate.sender,
            candidate.recipients,
            candidate.subject,
            candidate.sent_at.date().isoformat(),
            text,
            pdfs,
        )
        return {"read": read, "usage": usage}
    except gmail.GmailError as e:
        if e.revoked:
            raise
        return {"error": str(e)}
    except order_email_ai.OrderEmailAIError as e:
        return {"error": str(e)}


def read_new(connection: Connection, max_reads: int = MAX_READS_PER_RUN, max_new: int = MAX_NEW_PER_RUN) -> ReadSummary:
    """Reads one batch of mail not read yet, newest first: on the first read the last BACKFILL_DAYS, after that what
    arrived since the last history id. Each email is stored as soon as it is read. ``summary.deferred`` counts what is
    left for the next run; the history id only moves once nothing is left. Writes no order. Raises nothing for a
    revoked mailbox: it is marked needs_reconnect."""
    summary = ReadSummary()
    if connection.status != Connection.STATUS_CONNECTED or not order_email_ai.is_configured():
        return summary
    token = _refresh_token(connection)
    if not token:
        _mark_reconnect(connection, "No stored access")
        return summary
    client = gmail.GmailClient(token)
    remaining = 0
    try:
        latest_history = client.profile().get("historyId")
        if connection.history_id is None:
            ids = client.list_message_ids(_query(BACKFILL_DAYS), limit=MAX_MESSAGES_PER_RUN)
        else:
            try:
                ids, latest_history = client.added_message_ids(connection.history_id)
            except gmail.GmailError as e:
                if e.status != 404:
                    raise
                ids = client.list_message_ids(_query(FALLBACK_DAYS), limit=MAX_MESSAGES_PER_RUN)
        summary.listed = len(ids)
        done = set()
        for start in range(0, len(ids), 1000):
            done.update(
                Message.objects.filter(connection=connection, message_id__in=ids[start : start + 1000])
                .exclude(outcome=Message.OUTCOME_FAILED, attempts__lt=MAX_READ_ATTEMPTS)
                .values_list("message_id", flat=True)
            )
        retry = list(
            Message.objects.filter(
                connection=connection, outcome=Message.OUTCOME_FAILED, attempts__lt=MAX_READ_ATTEMPTS
            ).values_list("message_id", flat=True)
        )
        new_ids = list(dict.fromkeys([i for i in ids if i not in done] + retry))
        summary.new = len(new_ids)
        batch, remaining = new_ids[:max_new], max(0, len(new_ids) - max_new)
        # One Gmail call at a time per mailbox (the client paces and serializes them anyway).
        metas = [client.message_headers(message_id) for message_id in batch]
        learned = _learned_domains(connection)
        candidates = [_candidate(meta, connection.email, learned) for meta in metas if meta.get("id")]

        to_read = [c for c in candidates if c.known]
        unknown = [c for c in candidates if not c.known and c.direction == "in"]
        skipped = [c for c in candidates if not c.known and c.direction == "out"]
        if unknown:
            picks, usage = order_email_ai.shortlist(
                [{"from": c.sender, "to": c.recipients, "subject": c.subject} for c in unknown]
            )
            summary.input_tokens += usage["input_tokens"]
            summary.output_tokens += usage["output_tokens"]
            for candidate, pick in zip(unknown, picks):
                if pick["shortlist"]:
                    candidate.supplier_name = _clean(pick["supplier"])
                    if candidate.supplier_key is None:
                        candidate.supplier_key = _name_key(candidate.supplier_name)
                    to_read.append(candidate)
                    summary.shortlisted += 1
                else:
                    skipped.append(candidate)
        excluded = set(connection.excluded_suppliers or [])
        skipped += [c for c in to_read if c.supplier_key in excluded]
        to_read = [c for c in to_read if c.supplier_key not in excluded]
        to_read.sort(key=lambda c: c.sent_at, reverse=True)  # newest first: the shop sees this week first
        deferred = to_read[max_reads:]
        to_read = to_read[:max_reads]
        summary.deferred = len(deferred) + remaining

        for candidate in skipped:
            _store(connection, candidate, Message.OUTCOME_SKIPPED)
        summary.skipped = len(skipped)
        with concurrent.futures.ThreadPoolExecutor(_WORKERS) as pool:
            futures = {pool.submit(_read_one, client, connection.email, c): c for c in to_read}
            for future in concurrent.futures.as_completed(futures):
                _store_result(connection, futures[future], future.result(), summary)
    except gmail.GmailError as e:
        if e.revoked:
            _mark_reconnect(connection, "Google access was removed")
            return summary
        raise

    # With mail left for the next run, keep the history id: the next run lists the same mail again and skips what
    # is stored.
    update = {"last_sync_at": timezone.now()}
    if not summary.deferred:
        update["history_id"] = latest_history or connection.history_id
    update["messages_read"] = Message.objects.filter(connection=connection, outcome=Message.OUTCOME_ORDER).count()
    Connection.objects.filter(id=connection.id).update(**update)
    for name, value in update.items():
        setattr(connection, name, value)
    return summary


def _store_result(connection: Connection, candidate: _Candidate, result: typing.Dict, summary: ReadSummary) -> None:
    """Stores one finished read (in the calling thread) and counts it."""
    if "error" in result:
        _store(connection, candidate, Message.OUTCOME_FAILED, failed=True)
        summary.failed += 1
        return
    read, usage = result["read"], result["usage"]
    summary.read += 1
    summary.input_tokens += usage["input_tokens"]
    summary.output_tokens += usage["output_tokens"]
    is_order = bool(read.get("is_supplier_purchase") and read.get("events"))
    if candidate.supplier_key is None or candidate.supplier_key.startswith("n:"):
        candidate.supplier_key = _name_key(read.get("supplier_name")) or candidate.supplier_key
    candidate.supplier_name = candidate.supplier_name or _clean(read.get("supplier_name"))
    _store(
        connection,
        candidate,
        Message.OUTCOME_ORDER if is_order else Message.OUTCOME_NOT_ORDER,
        read=read if is_order else None,
        usage=usage,
    )
    if is_order:
        summary.orders += 1
    else:
        summary.not_orders += 1


def _store(
    connection: Connection,
    candidate: _Candidate,
    outcome: str,
    read: typing.Optional[dict] = None,
    usage: typing.Optional[dict] = None,
    failed: bool = False,
) -> None:
    defaults = {
        "company_id": connection.company_id,
        "thread_id": candidate.thread_id,
        "sent_at": candidate.sent_at,
        "direction": candidate.direction,
        "supplier_key": _clean(candidate.supplier_key),
        "supplier_name": _clean(candidate.supplier_name),
        "outcome": outcome,
        "read": read,
        "model": order_email_ai.READ_MODEL if usage else None,
        "input_tokens": usage["input_tokens"] if usage else None,
        "output_tokens": usage["output_tokens"] if usage else None,
    }
    row, created = Message.objects.get_or_create(
        connection=connection, message_id=candidate.message_id, defaults={**defaults, "attempts": 1 if failed else 0}
    )
    if not created:
        for field, value in defaults.items():
            setattr(row, field, value)
        if failed:
            row.attempts += 1
        row.save()


def _mark_reconnect(connection: Connection, reason: str) -> None:
    Connection.objects.filter(id=connection.id).update(status=Connection.STATUS_NEEDS_RECONNECT, status_reason=reason)


# ---------------------------------------------------------------------------------------------------------------------
# Step 2: apply the reads to orders


@dataclasses.dataclass
class _Owner:
    kind: str  # "po" | "ext"
    po: typing.Optional[src_models.PurchaseOrder] = None
    pdo: typing.Optional[src_models.PurchaseOrderDistributorOrder] = None
    ext: typing.Optional[src_models.ExternalPurchaseOrder] = None

    @property
    def key(self) -> typing.Tuple[str, int]:
        return ("po", self.po.id) if self.kind == "po" else ("ext", self.ext.id)

    @property
    def is_email(self) -> bool:
        return self.kind == "ext" and self.ext.source == External.SOURCE_EMAIL


@dataclasses.dataclass
class ApplyReport:
    messages: int = 0
    deferred: int = 0
    events: int = 0
    packages: int = 0
    created: typing.List[typing.Dict] = dataclasses.field(default_factory=list)
    filled: typing.Dict[typing.Tuple[str, int], typing.Dict] = dataclasses.field(default_factory=dict)
    unmatched: int = 0


class _Applier:
    def __init__(self, company_id: int, now: datetime.datetime):
        self.company_id = company_id
        self.now = now
        self.report = ApplyReport()
        self.touched: typing.Set[typing.Tuple[str, int]] = set()
        self.providers: typing.Dict[int, src_models.CompanyProviders] = {
            cp.provider_id: cp
            for cp in src_models.CompanyProviders.objects.filter(company_id=company_id, active=True).select_related(
                "provider"
            )
        }
        self.domain_provider: typing.Dict[str, typing.Optional[int]] = {}
        self.email_rows: typing.Dict[int, src_models.ExternalPurchaseOrder] = {}
        self.index: typing.Dict[typing.Tuple[str, str], int] = {}
        self.facts: typing.Dict[int, typing.Dict[str, set]] = {}
        for row in External.objects.filter(company_id=company_id, source=External.SOURCE_EMAIL):
            self._index(row)
        accounts: typing.Dict[str, typing.Counter] = collections.defaultdict(collections.Counter)
        for key, read in Message.objects.filter(company_id=company_id, outcome=Message.OUTCOME_ORDER).values_list(
            "supplier_key", "read"
        ):
            value = norm((read or {}).get("shop_account_number"))
            if value:
                accounts[key or ""][value] += 1
        # A number the reader gave as the account number on 2+ emails is the account (once can be a misread PO).
        self.accounts = {key: {v for v, n in counts.items() if n >= 2} for key, counts in accounts.items()}

    def _index(self, row: src_models.ExternalPurchaseOrder) -> None:
        self.email_rows[row.id] = row
        for ref in row.email_refs or []:
            self.index[(row.supplier_key or "", ref)] = row.id

    def _provider_id(self, supplier_key: typing.Optional[str]) -> typing.Optional[int]:
        if not supplier_key or supplier_key.startswith("n:") or "@" in supplier_key:
            return None
        if supplier_key not in self.domain_provider:
            row = _supplier_domain(supplier_key)
            self.domain_provider[supplier_key] = row.provider_id if row else None
        return self.domain_provider[supplier_key]

    # -- matching -----------------------------------------------------------------------------------------------------

    def _match_placed(
        self, provider_id: typing.Optional[int], order_no: typing.Optional[str], po_no: typing.Optional[str]
    ) -> typing.Optional[_Owner]:
        pdos = src_models.PurchaseOrderDistributorOrder.objects.filter(
            purchase_order__company_id=self.company_id, purchase_order__submitted_at__isnull=False
        ).select_related("purchase_order")
        pos = src_models.PurchaseOrder.objects.filter(company_id=self.company_id, submitted_at__isnull=False)
        if provider_id:
            pdos = pdos.filter(purchase_order__company_provider__provider_id=provider_id)
            pos = pos.filter(company_provider__provider_id=provider_id)
        if order_no:
            variants = {order_no, order_no.lstrip("0"), re.sub(r"(?i)^SO-", "", order_no)} - {""}
            q = Q()
            for v in variants:
                q |= Q(distributor_order_number__iexact=v) | Q(distributor_internal_order_number__iexact=v)
            pdo = pdos.filter(q).first()
            if pdo is not None:
                return _Owner("po", po=pdo.purchase_order, pdo=pdo)
        if po_no:
            pdo = pdos.filter(po_number__iexact=po_no).first()
            if pdo is not None:
                return _Owner("po", po=pdo.purchase_order, pdo=pdo)
            po = pos.filter(Q(po_number__iexact=po_no) | Q(po_name__iexact=po_no)).first()
            if po is not None:
                return _Owner("po", po=po, pdo=po.distributor_orders.order_by("id").first())
        return None

    def _match_api(
        self, provider_id: typing.Optional[int], order_no: typing.Optional[str], po_no: typing.Optional[str]
    ) -> typing.Optional[_Owner]:
        rows = External.objects.filter(company_id=self.company_id).exclude(source=External.SOURCE_EMAIL)
        if provider_id:
            rows = rows.filter(company_provider__provider_id=provider_id)
        if order_no:
            variants = {order_no, order_no.lstrip("0"), re.sub(r"(?i)^SO-", "", order_no)} - {""}
            q = Q()
            for v in variants:
                q |= Q(distributor_order_number__iexact=v)
            row = rows.filter(q).first()
            if row is not None:
                return _Owner("ext", ext=row)
        if po_no:
            found = list(rows.filter(customer_po_number__iexact=po_no)[:2])
            if len(found) == 1:
                return _Owner("ext", ext=found[0])
        return None

    def _match_email(self, supplier_key: str, refs: typing.Sequence[str]) -> typing.Optional[_Owner]:
        for ref in refs:
            row_id = self.index.get((supplier_key, ref))
            if row_id is not None:
                return _Owner("ext", ext=self.email_rows[row_id])
        return None

    def _match_invoice(self, invoice_no: typing.Optional[str]) -> typing.Optional[_Owner]:
        if not invoice_no:
            return None
        invoice = (
            src_models.PurchaseOrderInvoice.objects.filter(
                purchase_order__company_id=self.company_id, invoice_number__iexact=invoice_no
            )
            .select_related("purchase_order")
            .first()
        )
        if invoice is None:
            return None
        po = invoice.purchase_order
        return _Owner("po", po=po, pdo=po.distributor_orders.order_by("id").first())

    def _match_thread(self, message: Message) -> typing.Optional[_Owner]:
        if not message.thread_id:
            return None
        owners = set()
        for applied in Message.objects.filter(
            connection_id=message.connection_id, thread_id=message.thread_id, applied_at__isnull=False
        ).values_list("applied", flat=True):
            for entry in applied or []:
                owners.add((entry["owner"], entry["id"]))
        if len(owners) != 1:
            return None
        kind, owner_id = owners.pop()
        if kind == "po":
            po = src_models.PurchaseOrder.objects.filter(id=owner_id, company_id=self.company_id).first()
            return _Owner("po", po=po, pdo=po.distributor_orders.order_by("id").first()) if po else None
        row = External.objects.filter(id=owner_id, company_id=self.company_id).first()
        return _Owner("ext", ext=row) if row else None

    def _match_tracking(self, event: dict) -> typing.Optional[_Owner]:
        """A tracking number already on one order of this company: the email is about that order."""
        numbers = [t for t in (re.sub(r"\s+", "", t or "")[:64] for t in event.get("tracking_numbers") or []) if t]
        if not numbers:
            return None
        owners = set(
            src_models.OrderPackage.objects.filter(company_id=self.company_id, tracking_number__in=numbers).values_list(
                "purchase_order_id", "external_purchase_order_id", "distributor_order_id"
            )
        )
        if len(owners) != 1:
            return None
        po_id, ext_id, pdo_id = owners.pop()
        if po_id:
            po = src_models.PurchaseOrder.objects.filter(id=po_id).first()
            if po is None:
                return None
            pdo = src_models.PurchaseOrderDistributorOrder.objects.filter(id=pdo_id).first() if pdo_id else None
            return _Owner("po", po=po, pdo=pdo or po.distributor_orders.order_by("id").first())
        row = self.email_rows.get(ext_id) or External.objects.filter(id=ext_id, company_id=self.company_id).first()
        return _Owner("ext", ext=row) if row else None

    def _facts(self, row: src_models.ExternalPurchaseOrder) -> typing.Dict[str, set]:
        """An email order's supplier order numbers and its (day, amount, parts) signatures, from its email events."""
        if row.id not in self.facts:
            facts: typing.Dict[str, set] = {"orders": set(), "signatures": set()}
            for occurred, data in row.events.filter(source=_EMAIL).values_list("occurred_at", "data"):
                self._add_facts(facts, occurred.date(), data or {})
            self.facts[row.id] = facts
        return self.facts[row.id]

    @staticmethod
    def _add_facts(facts: typing.Dict[str, set], day: datetime.date, data: dict) -> None:
        if norm(data.get("order")):
            facts["orders"].add(norm(data["order"]))
        amount, parts = _amount(data.get("amount")), _parts(data.get("lines"))
        if amount is not None and parts and data.get("read_kind") in _ORDER_KINDS_FOR_TOTALS:
            facts["signatures"].add((day, amount, parts))

    def _match_twin(
        self, supplier_key: str, event: dict, nums: typing.Dict[str, typing.Optional[str]], sent_on: datetime.date
    ) -> typing.Optional[_Owner]:
        """Some suppliers send two emails per order, each with its own number (Rough Country: the order email with
        13xxxxxx and the shop's PO, and the website checkout email with 2002xxxxxx and no PO). Before a second order
        is created: an email order of the same supplier, placed within a day, with the same amount and parts, and no
        number of this kind yet, is the same order."""
        number = norm(nums["order"])
        amount = _amount(event.get("amount"))
        parts = _parts(event.get("lines"))
        if not number or amount is None or not parts or event.get("kind") not in _ORDER_KINDS_FOR_TOTALS:
            return None
        day = _date(event.get("event_date"), sent_on) or sent_on
        wanted = {(day + datetime.timedelta(days=d), amount, parts) for d in (-1, 0, 1)}
        candidates = []
        for row in self.email_rows.values():
            if row.supplier_key != supplier_key:
                continue
            facts = self._facts(row)
            if any(_number_shape(n) == _number_shape(number) for n in facts["orders"]):
                continue  # it already has a number of this kind: another order
            if facts["signatures"] & wanted:
                candidates.append(row)
        if not candidates:
            return None
        return _Owner("ext", ext=min(candidates, key=lambda r: r.id))

    # -- one message -------------------------------------------------------------------------------------------------

    def apply_message(self, message: Message) -> bool:
        """Writes the message's events. False = deferred (an order its distributor's API should report first)."""
        read = message.read or {}
        key = message.supplier_key or ""
        provider_id = self._provider_id(message.supplier_key)
        accounts = self.accounts.get(key, set())
        planned: typing.List[typing.Tuple[int, dict, typing.Optional[_Owner], typing.Dict[str, typing.Any]]] = []
        for index, event in enumerate(read.get("events") or []):
            nums = {
                "order": _clean(event.get("supplier_order_number")),
                "po": _clean(event.get("shop_po_number"), 64),
                "old_po": _clean(event.get("replaces_shop_po_number"), 64),
                "invoice": _clean(event.get("invoice_number")),
            }
            for field in list(nums):
                if norm(nums[field]) in accounts:
                    nums[field] = None
            refs = [
                r for r in (norm(nums["order"]), norm(nums["po"]), norm(nums["old_po"]), norm(nums["invoice"])) if r
            ]
            owner = None
            if nums["order"] or nums["po"] or nums["old_po"]:
                owner = (
                    self._match_placed(provider_id, nums["order"], nums["po"] or nums["old_po"])
                    or self._match_api(provider_id, nums["order"], nums["po"] or nums["old_po"])
                    or self._match_email(key, refs)
                )
            if owner is None and nums["invoice"]:
                owner = self._match_email(key, refs) or self._match_invoice(nums["invoice"])
            if owner is None and not refs:
                owner = self._match_thread(message)
            if owner is None:
                owner = self._match_tracking(event)
            if owner is None and refs:
                owner = self._match_twin(key, event, nums, message.sent_at.date())
            if owner is None and refs and event.get("kind") in _CREATING_KINDS:
                if message.direction == "out" and event.get("kind") != "placed":
                    continue
                cp = self.providers.get(provider_id) if provider_id else None
                if cp is not None and self.now - message.sent_at < API_GRACE:
                    return False
            planned.append((index, event, owner, nums))

        applied: typing.List[typing.Dict] = []
        for index, event, owner, nums in planned:
            if owner is None:
                if not (event.get("kind") in _CREATING_KINDS and any(nums.values())):
                    self.report.unmatched += 1
                    continue
                if message.direction == "out" and event.get("kind") != "placed":
                    continue
                owner = self._create(message, nums)
            written = self._write_event(message, index, event, owner, nums)
            applied.append({"owner": owner.key[0], "id": owner.key[1], "events": written})
            self.touched.add(owner.key)
            entry = self.report.filled.setdefault(owner.key, {"events": 0, "kinds": [], "label": self._label(owner)})
            entry["events"] += written
            entry["kinds"].append(event.get("kind"))
        Message.objects.filter(id=message.id).update(applied_at=self.now, applied=applied)
        message.applied_at, message.applied = self.now, applied
        return True

    def _label(self, owner: _Owner) -> str:
        if owner.kind == "po":
            return "placed PO {} ({})".format(
                owner.po.po_number or owner.po.id, owner.po.company_provider.provider.name
            )
        if owner.is_email:
            return "email order {} ({})".format(owner.ext.distributor_order_number, owner.ext.supplier_name)
        return "synced order {} ({})".format(
            owner.ext.distributor_order_number, owner.ext.company_provider.provider.name
        )

    def _create(self, message: Message, nums: typing.Dict[str, typing.Optional[str]]) -> _Owner:
        number = nums["order"] or nums["po"] or nums["invoice"] or nums["old_po"]
        key = message.supplier_key or ""
        row = External.objects.filter(
            company_id=self.company_id, source=External.SOURCE_EMAIL, supplier_key=key, distributor_order_number=number
        ).first()
        if row is None:
            row = External(
                company_id=self.company_id,
                source=External.SOURCE_EMAIL,
                supplier_key=key,
                supplier_name=message.supplier_name or (message.read or {}).get("supplier_name") or key,
                distributor_order_number=number,
                customer_po_number=nums["po"],
                origin_signal=src_enums.ExternalOrderOriginSignal.EMAIL.value,
                origin_signal_name=src_enums.ExternalOrderOriginSignal.EMAIL.name,
                order_date=message.sent_at.date(),
                email_refs=[],
            )
            row.save()
            self.report.created.append(
                {"id": row.id, "supplier": row.supplier_name, "number": number, "po": nums["po"]}
            )
        self._index(row)
        return _Owner("ext", ext=row)

    def _write_event(
        self, message: Message, index: int, event: dict, owner: _Owner, nums: typing.Dict[str, typing.Optional[str]]
    ) -> int:
        kind = event.get("kind")
        sent_on = message.sent_at.date()
        event_date = _date(event.get("event_date"), sent_on)
        amount = _amount(event.get("amount"))
        lines = [
            {
                "part_number": _clean(line.get("part_number"), 64),
                "description": _clean(line.get("description"), 200),
                "quantity": line.get("quantity"),
                "unit_price": _clean(line.get("unit_price"), 32),
            }
            for line in (event.get("lines") or [])[:100]
        ]
        tracking = [
            t for t in dict.fromkeys(re.sub(r"\s+", "", t or "") for t in event.get("tracking_numbers") or []) if t
        ]
        eta = _date(event.get("eta"), sent_on)

        if owner.is_email:
            refs = set(owner.ext.email_refs or [])
            refs.update(r for r in (norm(v) for v in nums.values()) if r)
            if sorted(refs) != sorted(owner.ext.email_refs or []):
                owner.ext.email_refs = sorted(refs)
                External.objects.filter(id=owner.ext.id).update(email_refs=owner.ext.email_refs)
                self._index(owner.ext)

        if kind == "delivered" and not tracking and self._can_box(owner):
            # "Your order was delivered" names no tracking number: it is about the one box still on its way, if there
            # is exactly one (with several, the email can't say which).
            open_boxes = [
                p
                for p in self._packages_of(owner)
                if p.tracking_number and p.distributor_status != "delivered" and p.carrier_status != "delivered"
            ]
            if len(open_boxes) == 1:
                tracking = [open_boxes[0].tracking_number]

        packages: typing.Dict[str, src_models.OrderPackage] = {}
        if tracking and kind in ("shipped", "out_for_delivery", "delivered", "invoiced") and self._can_box(owner):
            delivered = kind == "delivered"
            infos = [
                order_base.PackageInfo(
                    tracking_number=number[:64],
                    carrier_raw=_clean(event.get("carrier")),
                    ship_date=(event_date or sent_on) if kind in ("shipped", "invoiced") else None,
                    delivered_at=datetime.datetime.combine(event_date or sent_on, datetime.time(12, 0))
                    if delivered
                    else None,
                    delivery_status="delivered" if delivered else None,
                )
                for number in tracking
            ]
            before = set(self._packages_of(owner).values_list("package_key", flat=True))
            packages = order_tracking.upsert_packages(
                owner.po,
                owner.pdo,
                infos,
                message.supplier_name or "Supplier",
                external=owner.ext if owner.kind == "ext" else None,
            )
            self.report.packages += len(set(packages) - before)

        # An ETA the distributor didn't give (only adds; the email order's own ETA comes from refresh_email_order).
        if eta and not owner.is_email and kind not in ("delivered", "cancelled", "credited"):
            target = owner.pdo if owner.kind == "po" else owner.ext
            if target is not None and target.estimated_delivery_date is None:
                target.estimated_delivery_date = eta
                type(target).objects.filter(id=target.id).update(estimated_delivery_date=eta)

        if kind == "invoiced" and nums["invoice"] and owner.kind == "po":
            src_models.PurchaseOrderInvoice.objects.get_or_create(
                purchase_order=owner.po,
                invoice_number=nums["invoice"],
                defaults={
                    "invoice_date": event_date or sent_on,
                    "distributor_order_number": nums["order"],
                    "total_price": amount,
                    "tracking": [{"ship_method": event.get("carrier"), "tracking_number": t} for t in tracking],
                    "line_items": [
                        {
                            "part_number": line["part_number"],
                            "description": line["description"],
                            "quantity": line["quantity"],
                            "unit_price": line["unit_price"],
                        }
                        for line in lines
                    ],
                    "comments": "Read from the supplier's email",
                },
            )

        if kind == "open_orders_report":
            if not owner.is_email:
                return 0
            mapped = (_K.CONFIRMED, "Listed as open")
            dedup_stem = "CONFIRMED:{}:open".format(_EMAIL)
        elif kind in _EVENT_FOR_KIND:
            mapped = _EVENT_FOR_KIND[kind]
            dedup_stem = "{}:{}:{}:{}".format(mapped[0].name, _EMAIL, message.message_id, index)
        else:
            return 0
        event_kind, label = mapped
        if event_date and event_date != sent_on:
            occurred = datetime.datetime.combine(event_date, datetime.time(0, 0))
            sort_at = datetime.datetime.combine(event_date, datetime.time(23, 59))
            basis = "date"
        else:
            occurred = sort_at = _naive(message.sent_at)
            basis = "utc"
        detail_bits = []
        if amount is not None:
            detail_bits.append(("Credit ${:,.2f}" if event_kind == _K.CREDITED else "${:,.2f}").format(amount))
        if lines:
            detail_bits.append("{} line{}".format(len(lines), "" if len(lines) == 1 else "s"))
        if nums["old_po"] and nums["po"]:
            detail_bits.append("PO corrected from {} to {}".format(nums["old_po"], nums["po"]))
        if _clean(event.get("note"), 200):
            detail_bits.append(_clean(event.get("note"), 200))
        data = {
            "message_id": message.message_id,
            "read_kind": kind,
            "order": nums["order"],
            "po": nums["po"],
            "old_po": nums["old_po"],
            "invoice": nums["invoice"],
            "amount": str(amount) if amount is not None else None,
            "lines": lines,
            "eta": eta.isoformat() if eta else None,
            "ships_to": event.get("ships_to"),
            "carrier": _clean(event.get("carrier"), 64),
        }
        owner_kw = {"purchase_order": owner.po} if owner.kind == "po" else {"external_purchase_order": owner.ext}
        if owner.is_email and owner.ext.id in self.facts:
            self._add_facts(self.facts[owner.ext.id], occurred.date(), data)
        package_events = [
            (number, packages.get(number[:64]))
            for number in tracking
            if event_kind in (_K.PACKAGE_SHIPPED, _K.OUT_FOR_DELIVERY, _K.PACKAGE_DELIVERED)
        ]
        rows = []
        for number, package in package_events or [(None, None)]:
            dedup_key = dedup_stem + (":" + number if number else "")
            rows.append(
                src_models.OrderEvent(
                    company_id=self.company_id,
                    distributor_order=owner.pdo,
                    package=package,
                    kind=event_kind.value,
                    kind_name=event_kind.name,
                    source=_EMAIL,
                    source_name=(message.supplier_name or "")[:128] or None,
                    label=("Package " + label.lower() if package is not None else label)[:64],
                    detail=" · ".join(detail_bits) or None,
                    occurred_at=occurred,
                    time_basis=basis,
                    sort_at=sort_at,
                    seen=False,
                    dedup_key=dedup_key[:255],
                    data=data,
                    **owner_kw,
                )
            )
        existing = set(
            src_models.OrderEvent.objects.filter(dedup_key__in=[r.dedup_key for r in rows], **owner_kw).values_list(
                "dedup_key", flat=True
            )
        )
        new_rows = [r for r in rows if r.dedup_key not in existing]
        if new_rows:
            src_models.OrderEvent.objects.bulk_create(new_rows, ignore_conflicts=True)
        self.report.events += len(new_rows)
        return len(new_rows)

    def _can_box(self, owner: _Owner) -> bool:
        return owner.kind == "ext" or owner.pdo is not None

    def _packages_of(self, owner: _Owner):
        if owner.kind == "po":
            return src_models.OrderPackage.objects.filter(purchase_order=owner.po)
        return src_models.OrderPackage.objects.filter(external_purchase_order=owner.ext)

    # -- after the messages ----------------------------------------------------------------------------------------

    def finish(self) -> None:
        for kind, owner_id in sorted(self.touched):
            if kind == "ext" and owner_id in self.email_rows:
                refresh_email_order(self.email_rows[owner_id])
            carrier_tracking.rerun_rollup((kind, owner_id), self.now)


def refresh_email_order(row: src_models.ExternalPurchaseOrder) -> None:
    """The order fields of an email order, from its email events (oldest first; a later email wins)."""
    events = list(row.events.filter(source=_EMAIL).order_by("sort_at", "id"))
    if not events:
        return
    datas = [(e, e.data or {}) for e in events]
    # The number an email with the shop's PO gives comes first: of a supplier's two numbers for one order (Rough
    # Country's order no. and its website checkout no.), it is the one the shop knows.
    order_numbers = [d["order"] for _, d in datas if d.get("order") and d.get("po")] + [
        d["order"] for _, d in datas if d.get("order") and not d.get("po")
    ]
    pos = [d["po"] for _, d in datas if d.get("po")]
    totals = [d["amount"] for _, d in datas if d.get("amount") and d.get("read_kind") in _ORDER_KINDS_FOR_TOTALS]
    lines = [d["lines"] for _, d in datas if d.get("lines") and d.get("read_kind") in _ORDER_KINDS_FOR_TOTALS] or [
        d["lines"] for _, d in datas if d.get("lines")
    ]
    invoices: typing.Dict[str, typing.Dict] = {}
    for e, d in datas:
        if d.get("invoice") and d["invoice"] not in invoices:
            invoices[d["invoice"]] = {
                "invoice_number": d["invoice"],
                "invoice_date": e.occurred_at.date().isoformat(),
                "distributor_order_number": d.get("order"),
                "total_price": float(d["amount"]) if d.get("amount") and d.get("read_kind") == "invoiced" else None,
            }
    etas = [d["eta"] for _, d in datas if d.get("eta")]
    timeline = [e for e in events if e.dedup_key != "CONFIRMED:{}:open".format(_EMAIL)] or events
    update = {
        "order_date": min(e.occurred_at.date() for e in events),
        "customer_po_number": pos[-1] if pos else row.customer_po_number,
        "total": Decimal(totals[-1]) if totals else row.total,
        "line_items": [
            {
                "part_number": line.get("part_number"),
                "description": line.get("description"),
                "quantity": line.get("quantity"),
                "unit_price": _line_price(line.get("unit_price")),
            }
            for line in (lines[-1] if lines else [])
        ],
        "distributor_invoice_numbers": list(invoices),
        "invoices": list(invoices.values()),
        "tracking": [
            {"tracking_number": p.tracking_number, "carrier": p.carrier_raw}
            for p in row.packages.order_by("id")
            if p.tracking_number
        ],
        "distributor_status": timeline[-1].label,
        "estimated_delivery_date": datetime.date.fromisoformat(etas[-1]) if etas else None,
        "status_history": [{"status": e.label, "occurred_at": e.occurred_at.date().isoformat()} for e in events],
    }
    # An order first known by its PO (or invoice) takes the supplier's order number once an email gives one.
    if order_numbers and row.distributor_order_number != order_numbers[0]:
        # Taken unless the row's number is already one of its order numbers from an email with the PO.
        with_po = {norm(n) for _, dd in datas if dd.get("po") for n in [dd.get("order")] if n}
        if norm(row.distributor_order_number) not in with_po:
            taken = External.objects.filter(
                company_id=row.company_id,
                source=External.SOURCE_EMAIL,
                supplier_key=row.supplier_key,
                distributor_order_number=order_numbers[0],
            ).exclude(id=row.id)
            if not taken.exists():
                update["distributor_order_number"] = order_numbers[0]
    External.objects.filter(id=row.id).update(**update)
    for name, value in update.items():
        setattr(row, name, value)


def apply(company_id: int, dry_run: bool = False, approve: bool = False) -> ApplyReport:
    """Writes the stored, not yet applied reads of a company's mailbox to orders, oldest email first. dry_run: the
    same writes in a transaction that is rolled back (the report says what would change). approve: also marks the
    mailbox's first read as approved, so the cron reads and applies it from now on."""
    now = timezone.now()
    with transaction.atomic():
        applier = _Applier(company_id, now)
        messages = (
            Message.objects.filter(company_id=company_id, outcome=Message.OUTCOME_ORDER, applied_at__isnull=True)
            .exclude(supplier_key__in=_excluded(company_id))
            .order_by("sent_at", "id")
        )
        for message in messages:
            applier.report.messages += 1
            if not applier.apply_message(message):
                applier.report.deferred += 1
        applier.finish()
        if approve and not dry_run:
            Connection.objects.filter(company_id=company_id, backfill_done_at__isnull=True).update(backfill_done_at=now)
        if dry_run:
            transaction.set_rollback(True)
    return applier.report


def sync(connection: Connection) -> typing.Tuple[ReadSummary, typing.Optional[ApplyReport]]:
    """The cron's run for one approved mailbox: read new mail, then apply it."""
    if connection.backfill_done_at is None or not billing.has_order_tracking(connection.company_id):
        return ReadSummary(), None
    summary = read_new(connection)
    return summary, apply(connection.company_id)


def delete_history(company_id: int) -> int:
    """What the mailbox gave us, for "Disconnect and delete what we read": the email orders, the email timeline events
    on other orders and the stored reads. Boxes added to app or distributor orders stay (real shipments)."""
    with transaction.atomic():
        orders, _ = External.objects.filter(company_id=company_id, source=External.SOURCE_EMAIL).delete()
        src_models.OrderEvent.objects.filter(company_id=company_id, source=_EMAIL).delete()
        Message.objects.filter(company_id=company_id).delete()
    return orders


# ---------------------------------------------------------------------------------------------------------------------
# Suppliers found in the mailbox (Settings > Integrations > Order tracking)


def _excluded(company_id: int) -> typing.List[str]:
    connection = Connection.objects.filter(company_id=company_id).first()
    return list(connection.excluded_suppliers or []) if connection else []


def senders(company_id: int) -> typing.List[typing.Dict]:
    """The suppliers this mailbox had order emails from, and the excluded ones, most emails first: {key, name, emails,
    orders, last_email_at, included}."""
    excluded = set(_excluded(company_id))
    rows: typing.Dict[str, typing.Dict] = {}
    messages = (
        Message.objects.filter(company_id=company_id, supplier_key__isnull=False)
        .filter(Q(outcome=Message.OUTCOME_ORDER) | Q(supplier_key__in=excluded))
        .order_by("sent_at", "id")
        .values_list("supplier_key", "supplier_name", "sent_at", "outcome")
    )
    for key, name, sent_at, outcome in messages:
        row = rows.setdefault(key, {"key": key, "name": None, "emails": 0, "orders": 0, "last_email_at": None})
        row["name"] = name or row["name"]
        row["emails"] += 1 if outcome == Message.OUTCOME_ORDER else 0
        row["last_email_at"] = sent_at
    for key in excluded:
        rows.setdefault(key, {"key": key, "name": None, "emails": 0, "orders": 0, "last_email_at": None})
    orders = (
        External.objects.filter(company_id=company_id, source=External.SOURCE_EMAIL, supplier_key__in=list(rows))
        .values("supplier_key")
        .annotate(n=Count("id"))
    )
    for entry in orders:
        rows[entry["supplier_key"]]["orders"] = entry["n"]
    for row in rows.values():
        row["included"] = row["key"] not in excluded
        row["name"] = row["name"] or row["key"].removeprefix("n:")
    return sorted(rows.values(), key=lambda r: (-r["emails"], r["name"].lower()))


def set_supplier_included(company_id: int, key: str, included: bool) -> None:
    """Exclude: stop reading the supplier, delete its email-only orders and the events its emails added to other
    orders (boxes stay: real shipments), and mark its reads unapplied. Include: apply those reads again now (mail that
    arrived while it was excluded was not read)."""
    now = timezone.now()
    with transaction.atomic():
        connection = Connection.objects.select_for_update().get(company_id=company_id)
        keys = [k for k in (connection.excluded_suppliers or []) if k != key]
        if not included:
            keys.append(key)
        connection.excluded_suppliers = keys
        connection.save(update_fields=["excluded_suppliers", "updated_at"])
        if not included:
            message_ids = list(
                Message.objects.filter(company_id=company_id, supplier_key=key).values_list("message_id", flat=True)
            )
            External.objects.filter(company_id=company_id, source=External.SOURCE_EMAIL, supplier_key=key).delete()
            events = src_models.OrderEvent.objects.filter(
                company_id=company_id, source=_EMAIL, data__message_id__in=message_ids
            )
            owners = {("po", e.purchase_order_id) for e in events if e.purchase_order_id} | {
                ("ext", e.external_purchase_order_id) for e in events if e.external_purchase_order_id
            }
            events.delete()
            Message.objects.filter(company_id=company_id, supplier_key=key).update(applied_at=None, applied=None)
            for owner in sorted(owners):
                carrier_tracking.rerun_rollup(owner, now)
    if included and connection.backfill_done_at is not None:
        apply(company_id)
