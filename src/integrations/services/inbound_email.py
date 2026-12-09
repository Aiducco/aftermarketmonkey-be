"""
Processes the inbound emails the Resend webhook recorded (``InboundEmail`` rows): fetches each message from Resend,
checks the sender (allowlist plus DKIM/SPF), checks every attachment and stores the good ones in the direct brand's
file store, where the brand's ingest picks them up. See ``src/api/services/inbound_email.py`` for the webhook side.

Rows move received/failed -> processing (claimed under ``select_for_update(skip_locked=True)``, attempts + 1) ->
a final status, or ``failed`` with a back-off (``next_attempt_at = now + 5 min x attempts``); the 5th failure is
``failed_final`` plus a staff notice. Work happens outside the claiming transaction.

Only Demon has a file store slug today (``demon.STORE_SLUG``), so every direct brand's files go there.
"""
import codecs
import datetime
import email.utils
import io
import logging
import re
import typing
import zipfile

import requests
from django.conf import settings
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from src import models
from src.integrations import credentials as credentials_helper
from src.integrations.clients.demon import file_store as file_store_module
from src.integrations.services import demon, notifications

logger = logging.getLogger(__name__)

_LOG_PREFIX = "[inbound_email]"

MAX_ATTEMPTS = 5
RETRY_BACKOFF = datetime.timedelta(minutes=5)
PROCESSING_STALE_AFTER = datetime.timedelta(minutes=30)
HTTP_TIMEOUT_SECONDS = 30

MAX_ATTACHMENTS = 10
MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024
ALLOWED_EXTENSIONS = (".xlsx", ".xls", ".csv")
CSV_SNIFF_BYTES = 64 * 1024
ZIP_MAX_MEMBERS = 1000
ZIP_MAX_TOTAL_BYTES = 200 * 1024 * 1024
ZIP_MAX_RATIO = 100
_XLS_MAGIC = bytes.fromhex("D0CF11E0A1B11AE1")
_XLSX_MAGIC = b"PK\x03\x04"
_XLSX_REQUIRED_MEMBERS = ("[Content_Types].xml", "xl/workbook.xml")
_DOWNLOAD_CHUNK = 64 * 1024

VERDICT_STORED = "stored"
VERDICT_SKIPPED_EXTENSION = "skipped extension"


# ---------------------------------------------------------------------------------------------------------------
# Resend received-email API (ASSUMED shapes, to be confirmed in H-3). Kept in these three functions only.
#   GET {base}/emails/receiving/{email_id}                  -> {"from", "to", "subject", "headers": {...}, ...}
#   GET {base}/emails/receiving/{email_id}/attachments      -> {"data": [{"id", "filename", "size", "content_type",
#                                                                         "download_url"}, ...]}
#   GET <download_url>   (signed URL, no Authorization header) -> the attachment bytes
# ---------------------------------------------------------------------------------------------------------------
class TransientError(Exception):
    """Network, Resend or file store problem worth retrying."""


def _api_url(path: str) -> str:
    base = str(getattr(settings, "RESEND_API_BASE_URL", "") or "").strip().rstrip("/")
    if not base:
        raise TransientError("RESEND_API_BASE_URL is not set")
    return "{}{}".format(base, path)


def _api_get_json(path: str) -> typing.Dict[str, typing.Any]:
    headers = {"Authorization": "Bearer {}".format(getattr(settings, "RESEND_API_KEY", "") or "")}
    try:
        response = requests.get(_api_url(path), headers=headers, timeout=HTTP_TIMEOUT_SECONDS)
        response.raise_for_status()
        data = response.json()
    except (requests.RequestException, ValueError) as e:
        raise TransientError("Resend request {} failed: {}".format(path, e))
    if not isinstance(data, dict):
        raise TransientError("Resend request {} returned an unexpected body".format(path))
    return data


def fetch_received_email(email_id: str) -> typing.Dict[str, typing.Any]:
    return _api_get_json("/emails/receiving/{}".format(requests.utils.quote(email_id, safe="")))


def list_attachments(email_id: str) -> typing.List[typing.Dict[str, typing.Any]]:
    data = _api_get_json("/emails/receiving/{}/attachments".format(requests.utils.quote(email_id, safe="")))
    items = data.get("data")
    return [a for a in items if isinstance(a, dict)] if isinstance(items, list) else []


def download_attachment(download_url: str, limit: int = MAX_ATTACHMENT_BYTES) -> typing.Optional[bytes]:
    """The attachment's bytes, or None when it is larger than ``limit`` (the download stops at ``limit`` + 1 byte)."""
    try:
        with requests.get(download_url, stream=True, timeout=HTTP_TIMEOUT_SECONDS) as response:
            response.raise_for_status()
            buffer = bytearray()
            while len(buffer) <= limit:
                chunk = response.raw.read(min(_DOWNLOAD_CHUNK, limit + 1 - len(buffer)), decode_content=True)
                if not chunk:
                    break
                buffer.extend(chunk)
    except (requests.RequestException, OSError) as e:
        raise TransientError("Attachment download failed: {}".format(e))
    return None if len(buffer) > limit else bytes(buffer)


# ---------------------------------------------------------------------------------------------------------------
# Sender check
# ---------------------------------------------------------------------------------------------------------------
def _address(value: typing.Any) -> str:
    return email.utils.parseaddr(str(value or ""))[1].strip().lower()


def _domain(address: str) -> str:
    return address.rpartition("@")[2].strip().lower().rstrip(".")


def _header_values(headers: typing.Any, name: str) -> typing.List[str]:
    """Values of a header (case-insensitive) from either a ``{name: value|[values]}`` dict or a ``[{name, value}]`` list."""
    values: typing.List[str] = []
    if isinstance(headers, dict):
        pairs = list(headers.items())
    elif isinstance(headers, list):
        pairs = [(h.get("name"), h.get("value")) for h in headers if isinstance(h, dict)]
    else:
        pairs = []
    for key, value in pairs:
        if str(key or "").strip().lower() != name:
            continue
        if isinstance(value, list):
            values.extend(str(v) for v in value)
        elif value is not None:
            values.append(str(value))
    return values


_DOMAIN_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$")
_UNSAFE_VALUE_CHARS = frozenset('"();')


def _split_resinfos(value: str) -> typing.Optional[typing.List[typing.List[str]]]:
    """
    RFC 8601 aware split of an Authentication-Results value: one list of whitespace-separated tokens per ``;``-separated
    part, splitting only on ``;`` outside quoted strings and (nested) comments. Comments are dropped (they separate
    tokens); quoted strings stay in their token with the quotes. None (fail closed) on an unterminated quote, an
    unbalanced comment, or a quote inside a comment (receivers disagree on whether ``)`` in it closes the comment).
    """
    segments: typing.List[typing.List[str]] = []
    tokens: typing.List[str] = []
    current: typing.List[str] = []

    def end_token() -> None:
        if current:
            tokens.append("".join(current))
            current.clear()

    i, n = 0, len(value)
    while i < n:
        c = value[i]
        if c == '"':
            current.append(c)
            i += 1
            while True:
                if i >= n:
                    return None
                c = value[i]
                current.append(c)
                i += 1
                if c == "\\":
                    if i >= n:
                        return None
                    current.append(value[i])
                    i += 1
                elif c == '"':
                    break
        elif c == "(":
            end_token()
            depth = 1
            i += 1
            while depth:
                if i >= n:
                    return None
                c = value[i]
                i += 1
                if c == "\\":
                    i += 1
                elif c == '"':
                    return None
                elif c == "(":
                    depth += 1
                elif c == ")":
                    depth -= 1
        elif c == ")":
            return None
        elif c == ";":
            end_token()
            segments.append(tokens[:])
            tokens.clear()
            i += 1
        elif c.isspace():
            end_token()
            i += 1
        else:
            current.append(c)
            i += 1
    end_token()
    segments.append(tokens[:])
    return segments


def _authserv_id(first_segment: typing.List[str]) -> typing.Optional[str]:
    """``authserv-id [CFWS authres-version]``; None when the segment has any other shape."""
    if not first_segment or len(first_segment) > 2:
        return None
    if len(first_segment) == 2 and not first_segment[1].isdigit():
        return None
    return first_segment[0].lower()


def _clean_domain(value: str) -> str:
    """The lower-cased domain when ``value`` is a plain dotted hostname, else an empty string."""
    value = value.lower()
    if value.endswith("."):
        value = value[:-1]
    return value if _DOMAIN_RE.match(value) else ""


def _plain_property(props: typing.Dict[str, typing.Optional[str]], key: str) -> str:
    """A property's value, or an empty string when it is missing, repeated, quoted or holds a delimiter."""
    value = props.get(key)
    if not value or any(ch in _UNSAFE_VALUE_CHARS for ch in value):
        return ""
    return value


def sender_authenticated(headers: typing.Any, from_address: str) -> bool:
    """
    True when the one ``Authentication-Results`` header added by our receiver (its authserv-id, the first token before
    the first top-level ``;``, equals ``settings.RESEND_INBOUND_AUTHSERV_ID``) shows ``dkim=pass`` with ``header.d``
    equal to or a parent of the From domain, or ``spf=pass`` with ``smtp.mailfrom`` in the From domain. A sender can
    forge such a header, so headers from any other authserv-id are ignored. Fails closed: the setting empty, zero or
    more than one header from our authserv-id, or any header that does not parse (RFC 8601 tokens, quotes, comments)
    -> False.
    """
    trusted_id = (settings.RESEND_INBOUND_AUTHSERV_ID or "").strip().lower()
    from_domain = _domain(from_address)
    if not trusted_id or not from_domain:
        return False
    trusted: typing.List[typing.List[typing.List[str]]] = []
    for raw in _header_values(headers, "authentication-results"):
        segments = _split_resinfos(raw)
        if segments is None:
            return False
        if _authserv_id(segments[0]) == trusted_id:
            trusted.append(segments)
    if len(trusted) != 1:
        return False
    for tokens in trusted[0][1:]:  # the first segment is the authserv-id
        if not tokens:
            continue
        method, _, result = tokens[0].lower().partition("=")
        if result != "pass":
            continue
        props: typing.Dict[str, typing.Optional[str]] = {}
        for token in tokens[1:]:
            key, _, val = token.partition("=")
            key = key.lower()
            props[key] = None if key in props else val  # a repeated property is ambiguous: unusable
        if method == "dkim":
            signer = _clean_domain(_plain_property(props, "header.d"))
            if signer and (from_domain == signer or from_domain.endswith("." + signer)):
                return True
        elif method == "spf":
            mail_from_domain = _clean_domain(_plain_property(props, "smtp.mailfrom").rpartition("@")[2])
            if mail_from_domain and (mail_from_domain == from_domain or mail_from_domain.endswith("." + from_domain)):
                return True
    return False


# ---------------------------------------------------------------------------------------------------------------
# Attachment checks. Each returns None when fine, else a short reason (the verdict is "rejected <reason>").
# ---------------------------------------------------------------------------------------------------------------
def _csv_problem(data: bytes) -> typing.Optional[str]:
    head = data[:CSV_SNIFF_BYTES]
    if b"\x00" in head:
        return "magic"
    try:
        codecs.getincrementaldecoder("utf-8")().decode(head, final=len(data) <= CSV_SNIFF_BYTES)  # may cut a character
        return None
    except UnicodeDecodeError:
        pass
    try:
        head.decode("cp1252")
        return None
    except UnicodeDecodeError:
        return "encoding"


def _xlsx_problem(data: bytes) -> typing.Optional[str]:
    """Reads only the zip's directory; nothing is ever extracted."""
    if not data.startswith(_XLSX_MAGIC):
        return "magic"
    try:
        archive = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        return "magic"
    members = archive.infolist()
    if len(members) > ZIP_MAX_MEMBERS:
        return "zip"
    if sum(m.file_size for m in members) > ZIP_MAX_TOTAL_BYTES:
        return "zip"
    for member in members:
        if member.file_size and (member.compress_size == 0 or member.file_size / member.compress_size > ZIP_MAX_RATIO):
            return "zip"
    names = {m.filename for m in members}
    if not all(required in names for required in _XLSX_REQUIRED_MEMBERS):
        return "magic"
    return None


def attachment_problem(extension: str, data: bytes) -> typing.Optional[str]:
    if extension == ".xlsx":
        return _xlsx_problem(data)
    if extension == ".xls":
        return None if data.startswith(_XLS_MAGIC) else "magic"
    return _csv_problem(data)


def _extension(name: str) -> str:
    lowered = str(name or "").strip().lower()
    return next((ext for ext in ALLOWED_EXTENSIONS if lowered.endswith(ext)), "")


# ---------------------------------------------------------------------------------------------------------------
# Row lifecycle
# ---------------------------------------------------------------------------------------------------------------
def _notice(subject: str, lines: typing.List[str]) -> None:
    try:
        notifications.send_staff_notice(subject, lines)
    except Exception:
        logger.exception("%s staff notice %r failed.", _LOG_PREFIX, subject)


def _row_lines(row: models.InboundEmail, *extra: str) -> typing.List[str]:
    return [
        "From: {}".format(row.from_email or "(unknown)"),
        "Subject: {}".format(row.subject or "(none)"),
        "Inbound email id: {} (event {})".format(row.id, row.event_id),
        *extra,
    ]


def recover_stale() -> int:
    """``processing`` rows older than 30 minutes (a crashed run) go back to ``failed`` (``failed_final`` after 5)."""
    cutoff = timezone.now() - PROCESSING_STALE_AFTER
    stale = models.InboundEmail.objects.filter(
        status=models.InboundEmail.STATUS_PROCESSING, processing_started_at__lt=cutoff
    )
    count = 0
    for row in stale:
        count += 1
        _record_failure(row, "processing timed out (run crashed?)")
    return count


def claim_rows(limit: typing.Optional[int] = None) -> typing.List[models.InboundEmail]:
    """Marks due rows ``processing`` (attempts + 1) in one short transaction and returns them."""
    now = timezone.now()
    with transaction.atomic():
        due = models.InboundEmail.objects.filter(
            status__in=(models.InboundEmail.STATUS_RECEIVED, models.InboundEmail.STATUS_FAILED),
            attempts__lt=MAX_ATTEMPTS,
        ).filter(Q(next_attempt_at__isnull=True) | Q(next_attempt_at__lte=now))
        due = due.order_by("id").select_for_update(skip_locked=True)
        if limit:
            due = due[:limit]
        rows = list(due)
        for row in rows:
            row.status = models.InboundEmail.STATUS_PROCESSING
            row.attempts += 1
            row.processing_started_at = now
            row.next_attempt_at = None
            row.save(update_fields=["status", "attempts", "processing_started_at", "next_attempt_at", "updated_at"])
    return rows


def _finish(row: models.InboundEmail, status: str, error: typing.Optional[str] = None) -> None:
    row.status = status
    row.error = error
    row.processing_started_at = None
    row.next_attempt_at = None
    row.save(update_fields=["status", "error", "processing_started_at", "next_attempt_at", "attachments", "updated_at"])


def _record_failure(row: models.InboundEmail, error: str) -> str:
    row.error = error[:2000]
    row.processing_started_at = None
    if row.attempts >= MAX_ATTEMPTS:
        row.status = models.InboundEmail.STATUS_FAILED_FINAL
        row.next_attempt_at = None
        _notice(
            "Inbound email failed {} times".format(MAX_ATTEMPTS),
            _row_lines(row, "Last error: {}".format(row.error), "It will not be retried."),
        )
    else:
        row.status = models.InboundEmail.STATUS_FAILED
        row.next_attempt_at = timezone.now() + RETRY_BACKOFF * row.attempts
    row.save(update_fields=["status", "error", "processing_started_at", "next_attempt_at", "updated_at"])
    return row.status


def _brand_for_sender(from_address: str) -> typing.Optional[models.DirectBrand]:
    for brand in models.DirectBrand.objects.select_related("provider"):
        allowed = {str(a).strip().lower() for a in (brand.inbound_sender_emails or [])}
        if from_address and from_address in allowed:
            return brand
    return None


def _file_store(brand: models.DirectBrand) -> file_store_module.FileStore:
    house_cp = models.CompanyProviders.objects.filter(
        company_id=brand.house_company_id, provider=brand.provider
    ).first()
    credentials = credentials_helper.get_feed_credentials(house_cp) if house_cp else None
    return file_store_module.get_file_store(demon.STORE_SLUG, credentials)


def _matches_known_pattern(stored_name: str) -> bool:
    return any(p and file_store_module.name_matches(stored_name, p) for p in demon.file_patterns().values())


def _handle_attachments(
    row: models.InboundEmail, brand: models.DirectBrand, items: typing.List[typing.Dict[str, typing.Any]]
) -> typing.Tuple[str, str]:
    """Checks and stores the attachments; returns (final status, one-line detail). Raises on transient errors."""
    previous = {a.get("id"): a for a in (row.attachments or []) if a.get("verdict") == VERDICT_STORED}
    results: typing.List[typing.Dict[str, typing.Any]] = []
    store: typing.Optional[file_store_module.FileStore] = None
    spreadsheets = 0

    for index, item in enumerate(items):
        name = str(item.get("filename") or "")
        att_id = str(item.get("id") or "")
        extension = _extension(name)
        record: typing.Dict[str, typing.Any] = {"id": att_id, "name": name[:200], "size": item.get("size")}
        results.append(record)
        if not extension:
            record["verdict"] = VERDICT_SKIPPED_EXTENSION
            continue
        spreadsheets += 1
        if att_id in previous:  # stored by an earlier attempt that failed later: do not store twice
            record.update(previous[att_id])
            continue
        if index >= MAX_ATTACHMENTS:
            record["verdict"] = "rejected count"
            continue
        declared = item.get("size")
        if isinstance(declared, (int, float)) and declared > MAX_ATTACHMENT_BYTES:
            record["verdict"] = "rejected size"
            continue
        data = download_attachment(str(item.get("download_url") or ""))
        if data is None:
            record["verdict"] = "rejected size"
            continue
        problem = attachment_problem(extension, data)
        if problem:
            record["verdict"] = "rejected {}".format(problem)
            continue
        if store is None:
            store = _file_store(brand)
        try:
            stored_name = store.put(name, data)
        except Exception as e:
            row.attachments = results
            row.save(update_fields=["attachments", "updated_at"])
            raise TransientError("File store write failed: {}".format(e))
        record["verdict"] = VERDICT_STORED
        record["stored"] = "{}/{}".format(demon.STORE_SLUG, stored_name)
        row.attachments = results
        row.save(update_fields=["attachments", "updated_at"])  # kept even if a later attachment fails

    row.attachments = results
    stored = [r for r in results if r.get("verdict") == VERDICT_STORED]
    rejected = [r for r in results if str(r.get("verdict", "")).startswith("rejected")]
    for record in rejected:
        _notice(
            "Inbound email attachment rejected",
            _row_lines(row, "Attachment: {}".format(record["name"]), "Verdict: {}".format(record["verdict"])),
        )
    for record in stored:
        stored_name = record["stored"].split("/", 1)[1]
        if not _matches_known_pattern(stored_name):
            _notice(
                "Inbound email file stored but not recognised",
                _row_lines(
                    row,
                    "Stored as: {}".format(record["stored"]),
                    "Its name matches none of the file name patterns the ingest looks for, so it is not used yet.",
                ),
            )

    if not spreadsheets:
        _notice("Inbound email had no spreadsheet", _row_lines(row, "Nothing was stored."))
        return models.InboundEmail.STATUS_IGNORED_NO_SPREADSHEET, "ignored_no_spreadsheet"
    detail = "; ".join(["stored {}".format(r["stored"]) for r in stored] + [str(r["verdict"]) for r in rejected])
    if stored:
        return models.InboundEmail.STATUS_STORED, detail
    return models.InboundEmail.STATUS_IGNORED_REJECTED_ATTACHMENT, detail


def process_row(row: models.InboundEmail) -> str:
    """Processes one claimed row; returns the line to print (status first). Never raises."""
    try:
        status, detail = _process(row)
    except Exception as e:
        if not isinstance(e, TransientError):
            logger.exception("%s row %s crashed.", _LOG_PREFIX, row.id)
        status = _record_failure(row, "{}: {}".format(type(e).__name__, e))
        if status == models.InboundEmail.STATUS_FAILED_FINAL:
            return "{} attempt={} ({})".format(status, row.attempts, row.error)
        return "failed attempt={} ({})".format(row.attempts, row.error)
    _finish(row, status)
    return detail if status != models.InboundEmail.STATUS_IGNORED_NO_SPREADSHEET else status


def _process(row: models.InboundEmail) -> typing.Tuple[str, str]:
    message = fetch_received_email(row.email_id)
    from_address = _address(message.get("from")) or row.from_email
    brand = _brand_for_sender(from_address)
    if brand is None:
        _notice("Inbound email from an unknown sender ignored", _row_lines(row))
        return models.InboundEmail.STATUS_IGNORED_UNKNOWN_SENDER, "ignored_unknown_sender"
    row.direct_brand = brand
    row.save(update_fields=["direct_brand", "updated_at"])
    if not sender_authenticated(message.get("headers"), from_address):
        reason = (
            "Authentication-Results: {}".format(
                _header_values(message.get("headers"), "authentication-results") or "missing"
            )
            if settings.RESEND_INBOUND_AUTHSERV_ID
            else "authserv-id not configured"
        )
        _notice("Inbound email failed sender authentication", _row_lines(row, reason))
        return models.InboundEmail.STATUS_IGNORED_AUTH_FAILED, "ignored_auth_failed"
    return _handle_attachments(row, brand, list_attachments(row.email_id))


def run(limit: typing.Optional[int] = None) -> typing.List[typing.Tuple[models.InboundEmail, str]]:
    """Recovers stale rows, claims due ones and processes them; returns (row, printable result) per row."""
    recover_stale()
    return [(row, process_row(row)) for row in claim_rows(limit)]
