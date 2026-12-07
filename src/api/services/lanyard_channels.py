"""
CR-11, where a business sells online: its website and its marketplace stores, one of them the main one.

The shop saves the whole list at once (PUT lanyard/channels/). A channel keeps its id while its link and seller are
the same; an edit to either sends it back to "not checked".

The checks run while LANYARD_TYPE_LEVELS is on (on save, on submit, and in lanyard_rechecks: websites every 30 days,
marketplaces every 90):
- A website: one plain GET of the page (public addresses only, a time and size cap, no scripts). We look for the
  business's legal, trade or DBA name, and its phone, address and an email. All four found: Passed. A page we can't
  read (an error, a bot check, a sign-in) goes to our team; we never get around a bot check or a sign-in. A page
  without the business's name goes to our team and opens a channel_mismatch risk flag. The domain's registration date
  (RDAP) is kept as a fact.
- A marketplace store: our team looks at the seller page (we don't read marketplaces), then Verify or Fail.
A re-check never fails a channel: a different result goes back to our team.

The main channel's state is mirrored into the online_channel check, which an online store needs for Level 2. The shop
and brands see each channel's status, date, source and result; the evidence stays with us.
"""

import datetime
import html as html_lib
import ipaddress
import logging
import re
import socket
import threading
import urllib.parse

import requests
from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import close_old_connections, transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard

logger = logging.getLogger(__name__)

LanyardError = lanyard.LanyardError
Channel = src_models.LanyardChannel

KINDS = [
    Channel.KIND_WEBSITE,
    Channel.KIND_AMAZON,
    Channel.KIND_EBAY,
    Channel.KIND_WALMART,
    Channel.KIND_FACEBOOK,
    Channel.KIND_OTHER,
]
MAX_CHANNELS = 10
STATUS_NOT_CHECKED = "not_checked"
EVENT_CHANNELS_SAVED = "channels_saved"

# Hosts a marketplace store must be on (a website can be anywhere).
_MARKETPLACE_HOSTS = {
    Channel.KIND_AMAZON: ("amazon.com",),
    Channel.KIND_EBAY: ("ebay.com",),
    Channel.KIND_WALMART: ("walmart.com",),
    Channel.KIND_FACEBOOK: ("facebook.com", "fb.com"),
}
_HOST = re.compile(r"^[a-z0-9.-]+\.[a-z]{2,}$")


def _clean_url(raw, index: int) -> str:
    """An http(s) link with a real host name; a bare domain gets https://."""
    value = (raw or "").strip() if isinstance(raw, str) else ""
    if value and "://" not in value:
        value = "https://" + value
    parsed = urllib.parse.urlparse(value)
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or not _HOST.match(host) or len(value) > 500:
        raise LanyardError(
            "Enter a full link, like https://yourstore.com",
            lanyard.ERROR_INVALID_FIELD,
            400,
            field="channels.{}.url".format(index),
        )
    return value


def host(url: str) -> str:
    return (urllib.parse.urlparse(url).hostname or "").lower().removeprefix("www.")


def _on_host(url: str, hosts: tuple[str, ...]) -> bool:
    name = host(url)
    return any(name == allowed or name.endswith("." + allowed) for allowed in hosts)


def _clean(items) -> list[dict]:
    if not isinstance(items, list):
        raise LanyardError("Send the list of channels", lanyard.ERROR_INVALID_FIELD, 400, field="channels")
    if len(items) > MAX_CHANNELS:
        raise LanyardError(
            "Add up to {} channels".format(MAX_CHANNELS), lanyard.ERROR_INVALID_FIELD, 400, field="channels"
        )
    cleaned, seen = [], set()
    for index, item in enumerate(items):
        item = item if isinstance(item, dict) else {}
        kind = item.get("kind")
        if kind not in KINDS:
            raise LanyardError(
                "Pick where this is", lanyard.ERROR_INVALID_FIELD, 400, field="channels.{}.kind".format(index)
            )
        url = _clean_url(item.get("url"), index)
        hosts = _MARKETPLACE_HOSTS.get(kind)
        if hosts and not _on_host(url, hosts):
            raise LanyardError(
                "That link isn't on {}".format(hosts[0]),
                lanyard.ERROR_INVALID_FIELD,
                400,
                field="channels.{}.url".format(index),
            )
        if url.lower().rstrip("/") in seen:
            raise LanyardError(
                "That link is in the list twice",
                lanyard.ERROR_INVALID_FIELD,
                400,
                field="channels.{}.url".format(index),
            )
        seen.add(url.lower().rstrip("/"))
        seller_name = (item.get("seller_name") or "").strip()[:200] or None
        seller_id = (item.get("seller_id") or "").strip()[:100] or None
        cleaned.append(
            {
                "id": item.get("id") if isinstance(item.get("id"), int) else None,
                "kind": kind,
                "url": url,
                "seller_name": seller_name,
                "seller_id": seller_id,
                "is_primary": bool(item.get("is_primary")),
            }
        )
    primaries = [entry for entry in cleaned if entry["is_primary"]]
    if len(primaries) > 1:
        raise LanyardError("Pick one main channel", lanyard.ERROR_INVALID_FIELD, 400, field="channels")
    if cleaned and not primaries:
        cleaned[0]["is_primary"] = True
    return cleaned


def payload(profile: src_models.LanyardProfile) -> list[dict]:
    return [
        {
            "id": channel.id,
            "kind": channel.kind,
            "url": channel.url,
            "host": host(channel.url),
            "seller_name": channel.seller_name,
            "seller_id": channel.seller_id,
            "is_primary": channel.is_primary,
            "status": channel.status,
            "checked_at": channel.checked_at.isoformat() if channel.checked_at else None,
            "source_label": channel.source_label,
            "result_summary": channel.result_summary,
        }
        for channel in profile.channels.order_by("sort_order", "id")
    ]


def primary(profile: src_models.LanyardProfile) -> src_models.LanyardChannel | None:
    return profile.channels.filter(is_primary=True).first()


def save_channels(company_id: int, user: auth_models.User, data: dict) -> dict:
    """PUT lanyard/channels/: the list replaces what was there. A kept channel (same id, link and seller) keeps its
    check; an edited one goes back to not checked."""
    lanyard.require_editor(user, company_id)
    cleaned = _clean(data.get("channels"))
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        existing = {channel.id: channel for channel in profile.channels.select_for_update()}
        kept, edited = set(), []
        for order, entry in enumerate(cleaned):
            channel = existing.get(entry["id"]) if entry["id"] else None
            if channel is None:
                channel = Channel(profile=profile)
            same = (
                channel.pk is not None
                and channel.kind == entry["kind"]
                and channel.url == entry["url"]
                and channel.seller_name == entry["seller_name"]
                and channel.seller_id == entry["seller_id"]
            )
            if not same:
                if channel.pk is not None:
                    edited.append(channel.pk)
                channel.kind = entry["kind"]
                channel.url = entry["url"]
                channel.seller_name = entry["seller_name"]
                channel.seller_id = entry["seller_id"]
                channel.status = STATUS_NOT_CHECKED
                channel.checked_at = None
                channel.source_label = None
                channel.result_summary = None
                channel.evidence = None
            channel.is_primary = entry["is_primary"]
            channel.sort_order = order
            channel.save()
            kept.add(channel.pk)
        removed = [channel_id for channel_id in existing if channel_id not in kept]
        Channel.objects.filter(id__in=removed).delete()
        profile.save(update_fields=["updated_at"])
        lanyard.log_event(profile, user, EVENT_CHANNELS_SAVED, count=len(cleaned), edited=edited, removed=removed)
        from src.api.services import lanyard_control  # imports lanyard

        lanyard_control.sync_domain(profile)
        since = timezone.now()
        sync_primary_check(profile)
        lanyard._report_changes(profile, since, user)
        check_in_background(profile.id)
    return lanyard.profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Checks (CR-11, behind LANYARD_TYPE_LEVELS)

NOT_CHECKED = STATUS_NOT_CHECKED
PROVIDER_WEBSITE_READ = "website_read"
SOURCE_WEBSITE = "Your website, read by AftermarketScout"
SOURCE_MARKETPLACE = "Your seller page, looked at by our team"
WEBSITE_RECHECK_DAYS = 30
MARKETPLACE_RECHECK_DAYS = 90
MAX_BYTES = 1_000_000
TIMEOUT = (5, 10)
MAX_REDIRECTS = 4
USER_AGENT = "AftermarketScout-Lanyard/1.0 (+https://aftermarketscout.com)"
EVENT_CHANNEL_CHECKED = "channel_checked"
EVENT_CHANNEL_DECIDED = "channel_decided"
ACTION_VERIFY = "verify"
ACTION_FAIL = "fail"
ACTION_REOPEN = "reopen"
FACT_DOMAIN_REGISTERED = "domain_registered"
SOURCE_RDAP = "rdap"
# Words on a page that mean a person or a bot check stands in front of it: we don't go around either.
_BLOCKED = ("captcha", "cf-challenge", "verify you are human", "are you a robot", "attention required", "access denied")
_SIGN_IN = ("sign in to continue", "log in to continue", "password protected", "enter store using password")
_EMAIL = re.compile(r"[a-z0-9._%+-]+@([a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,})", re.I)
_PHONE = re.compile(r"(?:\+?1[\s.\-]?)?\(?(\d{3})\)?[\s.\-]?(\d{3})[\s.\-]?(\d{4})")
_IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg")


class Unreadable(Exception):
    """The page can't be read as it is: the reason is for our team."""


def _public(host: str) -> bool:
    """Every address the host resolves to is public (no reading inside our own network)."""
    if getattr(settings, "LANYARD_WEBSITE_ALLOW_PRIVATE", False):
        return True
    try:
        infos = socket.getaddrinfo(host, None)
    except OSError:
        return False
    return bool(infos) and all(ipaddress.ip_address(info[4][0]).is_global for info in infos)


def fetch(url: str) -> tuple[str, str]:
    """(final url, html) from one plain GET, following up to 4 redirects, each to a public address."""
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        parsed = urllib.parse.urlparse(current)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or not _public(parsed.hostname):
            raise Unreadable("Not a public web address")
        try:
            response = requests.get(
                current,
                timeout=TIMEOUT,
                allow_redirects=False,
                stream=True,
                headers={"User-Agent": USER_AGENT, "Accept": "text/html"},
            )
        except requests.RequestException as e:
            raise Unreadable("The site didn't answer ({})".format(type(e).__name__))
        with response:
            if response.status_code in (301, 302, 303, 307, 308) and response.headers.get("Location"):
                current = urllib.parse.urljoin(current, response.headers["Location"])
                continue
            if response.status_code in (401, 403):
                raise Unreadable("The site refused us (HTTP {})".format(response.status_code))
            if response.status_code != 200:
                raise Unreadable("The site answered HTTP {}".format(response.status_code))
            kind = response.headers.get("Content-Type", "")
            if "html" not in kind and "text" not in kind:
                raise Unreadable("Not a web page ({})".format(kind.split(";")[0] or "unknown type"))
            body = b""
            for chunk in response.iter_content(65536):
                body += chunk
                if len(body) >= MAX_BYTES:
                    break
            return current, body[:MAX_BYTES].decode(response.encoding or "utf-8", errors="replace")
    raise Unreadable("Too many redirects")


def _page_text(page: str) -> str:
    page = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", page)
    return html_lib.unescape(re.sub(r"(?s)<[^>]+>", " ", page))


def _street_key(address1: str | None) -> str | None:
    """ "1200 N. Main St" -> "1200 n main": the number and the next word, as the page would show them."""
    words = lanyard._name_key(address1).split()
    return " ".join(words[:2]) if len(words) >= 2 and words[0].isdigit() else None


def _found(profile: src_models.LanyardProfile, page: str) -> dict:
    """What the page shows of this business: its name, phone, address and an email."""
    company = profile.company
    text = _page_text(page)
    text_key = " {} ".format(lanyard._name_key(text))
    names = [profile.legal_name, company.name, *(profile.dba_names or [])]
    name = next((n for n in names if lanyard._name_key(n) and " {} ".format(lanyard._name_key(n)) in text_key), None)
    raw = html_lib.unescape(page)
    phones = {"".join(match) for match in _PHONE.findall(raw)}
    locations = lanyard.company_locations(profile.company_id)
    ours = {lanyard._phone_digits(company.phone)[-10:]} | {
        lanyard._phone_digits(location.phone)[-10:] for location in locations if location.phone
    }
    ours.discard("")
    address = any(
        location.postal_code
        and location.postal_code[:5] in text
        and _street_key(location.address1)
        and " {} ".format(_street_key(location.address1)) in text_key
        for location in locations
    )
    emails = sorted(
        {
            match.group(0).lower()
            for match in _EMAIL.finditer(raw)
            if not match.group(0).lower().endswith(_IMAGE_SUFFIXES)
        }
    )
    return {
        "name": bool(name),
        "name_matched": name,
        "phone": bool(ours & phones),
        "address": address,
        "email": bool(emails),
        "emails": emails[:3],
    }


def _blocked(text: str) -> str | None:
    lower = text.lower()
    if any(word in lower for word in _BLOCKED):
        return "A bot check stands in front of the page"
    if any(word in lower for word in _SIGN_IN):
        return "The page needs a sign-in or a password"
    return None


def _domain_registered(domain: str) -> str | None:
    """The domain's registration date from RDAP, or None."""
    base = getattr(settings, "LANYARD_RDAP_URL", "")
    if not base or not domain:
        return None
    try:
        response = requests.get(base.rstrip("/") + "/" + domain, timeout=5, headers={"Accept": "application/rdap+json"})
        if response.status_code != 200:
            return None
        for event in response.json().get("events") or []:
            if event.get("eventAction") == "registration" and event.get("eventDate"):
                return str(event["eventDate"])[:10]
    except (requests.RequestException, ValueError):
        return None
    return None


_LABELS = {"name": "name", "phone": "phone", "address": "address", "email": "email"}


def _summary(found: dict) -> str:
    have = [label for key, label in _LABELS.items() if found.get(key)]
    lacking = [label for key, label in _LABELS.items() if not found.get(key)]
    if not lacking:
        return "Name, phone, address and email found"
    if not found.get("name"):
        return "We didn't find your business name on the page"
    return "Found your {}; not your {}".format(", ".join(have), ", ".join(lacking))


def read_website(profile: src_models.LanyardProfile, channel: src_models.LanyardChannel) -> tuple[str, str, dict]:
    """(status, result for the shop, evidence) for one website."""
    now = timezone.now()
    evidence: dict = {"url": channel.url, "read_at": lanyard._iso(now)}
    try:
        final_url, page = fetch(channel.url)
    except Unreadable as e:
        return (
            lanyard.CHECK_NEEDS_REVIEW,
            "We couldn't read the page; our team will look",
            {**evidence, "unreadable": str(e)},
        )
    evidence["final_url"] = final_url
    blocked = _blocked(_page_text(page)[:20000])
    if blocked:
        return (
            lanyard.CHECK_NEEDS_REVIEW,
            "We couldn't read the page; our team will look",
            {**evidence, "unreadable": blocked},
        )
    found = _found(profile, page)
    evidence["found"] = found
    evidence["name_mismatch"] = not found["name"]
    registered = _domain_registered(host(final_url))
    if registered:
        evidence["domain_registered"] = registered
    ok = all(found[key] for key in _LABELS)
    return (lanyard.CHECK_PASSED if ok else lanyard.CHECK_NEEDS_REVIEW), _summary(found), evidence


def _write_domain_fact(profile: src_models.LanyardProfile, channel: src_models.LanyardChannel) -> None:
    registered = (channel.evidence or {}).get("domain_registered")
    if registered and channel.is_primary:
        from src.api.services import lanyard_facts  # imports lanyard

        lanyard_facts.write(profile, FACT_DOMAIN_REGISTERED, {"domain": host(channel.url), "registered_on": registered},
                            source=SOURCE_RDAP)  # fmt: skip


def _fingerprint(evidence: dict | None) -> tuple:
    evidence = evidence or {}
    found = evidence.get("found") or {}
    return (bool(evidence.get("unreadable")), *(bool(found.get(key)) for key in _LABELS))


def check_channel(profile: src_models.LanyardProfile, channel: src_models.LanyardChannel, recheck: bool = False) -> str:
    """Runs one channel's check and stores it on the channel. A re-check of a settled channel that finds the same thing
    only refreshes the date; anything else goes to our team (never Failed). Returns the new status."""
    now = timezone.now()
    settled = channel.status in lanyard.CHECK_OK
    if channel.kind == Channel.KIND_WEBSITE:
        status, summary, evidence = read_website(profile, channel)
        source = SOURCE_WEBSITE
        if recheck and settled and _fingerprint(evidence) == _fingerprint(channel.evidence):
            status, summary = channel.status, channel.result_summary
            evidence = {**evidence, "decided_by": (channel.evidence or {}).get("decided_by")}
    else:
        source = SOURCE_MARKETPLACE
        evidence = {**(channel.evidence or {}), "queued_at": lanyard._iso(now)}
        status, summary = lanyard.CHECK_NEEDS_REVIEW, "Our team will look at this seller page"
        if recheck:
            summary = "Due for a fresh look by our team"
    channel.status = status
    channel.checked_at = now
    channel.source_label = source
    channel.result_summary = summary[:200]
    channel.evidence = evidence
    channel.save(update_fields=["status", "checked_at", "source_label", "result_summary", "evidence", "updated_at"])
    _write_domain_fact(profile, channel)
    lanyard.log_event(profile, None, EVENT_CHANNEL_CHECKED, channel_id=channel.id, kind=channel.kind, status=status,
                      recheck=recheck)  # fmt: skip
    return status


def _note_for_shop(channel: src_models.LanyardChannel) -> str | None:
    if channel.status == lanyard.CHECK_NEEDS_REVIEW:
        return channel.result_summary
    if channel.status == lanyard.CHECK_FAILED:
        return (channel.evidence or {}).get("note_to_shop") or channel.result_summary
    return None


def sync_primary_check(profile: src_models.LanyardProfile, staff: auth_models.User | None = None) -> None:
    """Mirrors the main channel into the online_channel check (an online store's Level 2), while the setting is on."""
    if not lanyard.type_levels_on():
        return
    from src.api.services import lanyard_facts  # imports lanyard

    existing = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_ONLINE_CHANNEL).first()
    if lanyard_facts.business_type(profile) != lanyard_facts.TYPE_ONLINE and existing is None:
        return
    channel = primary(profile)
    if channel is None:
        status, value, fields = lanyard.CHECK_NOT_PROVIDED, {"channel_id": None}, {}
        fields = {"note_to_shop": "Add where you sell online in What you do", "evidence": None, "checked_at": None}
    else:
        status = lanyard.CHECK_PENDING if channel.status == NOT_CHECKED else channel.status
        value = {"channel_id": channel.id, "kind": channel.kind, "url": channel.url}
        fields = {
            "note_to_shop": _note_for_shop(channel),
            "evidence": channel.evidence,
            "checked_at": channel.checked_at if channel.status != NOT_CHECKED else None,
        }
    if existing is not None and existing.status == status and existing.value_checked == value:
        return
    check = lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_ONLINE_CHANNEL,
        {
            "level": 2,
            "status": status,
            "provider": PROVIDER_WEBSITE_READ
            if channel and channel.kind == Channel.KIND_WEBSITE
            else lanyard.PROVIDER_MANUAL,
            "value_checked": value,
            "checked_by": staff if status in (lanyard.CHECK_VERIFIED, lanyard.CHECK_FAILED) else None,
            "note_internal": (channel.evidence or {}).get("note_internal") if channel else None,
            **fields,
        },
    )
    if check.channel_id != (channel.id if channel else None):
        src_models.LanyardCheck.objects.filter(id=check.id).update(channel=channel)
    lanyard.log_event(profile, staff, lanyard.EVENT_CHECK, check_key=lanyard.CHECK_ONLINE_CHANNEL, status=status)


def run_checks(profile_id: int, only_unchecked: bool = True) -> None:
    """Checks the channels not checked yet (or all), mirrors the main one, refreshes flags and the level."""
    if not lanyard.type_levels_on():
        return
    profile = src_models.LanyardProfile.objects.select_related("company").get(id=profile_id)
    channels = list(profile.channels.order_by("sort_order", "id"))
    for channel in channels:
        if only_unchecked and channel.status != NOT_CHECKED:
            continue
        try:
            check_channel(profile, channel)
        except Exception:
            logger.exception("Lanyard channel check failed for channel %s", channel.id)
    with transaction.atomic():
        since = timezone.now()
        sync_primary_check(profile)
        lanyard._report_changes(profile, since, None)
        lanyard.compute_level(profile, None)
    lanyard._refresh_flags(profile)


def check_in_background(profile_id: int) -> None:
    """After the save commits: the reads happen off the request."""
    if not lanyard.type_levels_on():
        return

    def _run() -> None:
        close_old_connections()
        try:
            run_checks(profile_id)
        except Exception:
            logger.exception("Lanyard channel checks failed for profile %s", profile_id)
        finally:
            close_old_connections()

    def _go() -> None:
        if lanyard.SEND_IN_THREAD:
            threading.Thread(target=_run, daemon=True).start()
        else:
            _run()

    transaction.on_commit(_go)


# ---------------------------------------------------------------------------------------------------------------------
# Re-checks (lanyard_rechecks)


def due(now: datetime.datetime) -> list[src_models.LanyardChannel]:
    """Settled channels of submitted profiles whose last look is older than 30 days (a website) or 90 (a marketplace)."""
    rows = Channel.objects.filter(
        profile__submitted_at__isnull=False, status__in=lanyard.CHECK_OK, checked_at__isnull=False
    ).select_related("profile__company")
    out = []
    for channel in rows.order_by("checked_at"):
        days = WEBSITE_RECHECK_DAYS if channel.kind == Channel.KIND_WEBSITE else MARKETPLACE_RECHECK_DAYS
        if channel.checked_at <= now - datetime.timedelta(days=days):
            out.append(channel)
    return out


def recheck(channel: src_models.LanyardChannel) -> str:
    """ "same" or "changed" (back to our team)."""
    profile = channel.profile
    before = channel.status
    status = check_channel(profile, channel, recheck=True)
    if channel.is_primary:
        with transaction.atomic():
            sync_primary_check(profile)
            lanyard.compute_level(profile, None)
    lanyard._refresh_flags(profile)
    return "same" if status == before else "changed"


# ---------------------------------------------------------------------------------------------------------------------
# Our team


def staff_payload(profile: src_models.LanyardProfile) -> list[dict]:
    """Every channel with what the read found (staff only)."""
    return [
        {
            **row,
            "evidence": channel.evidence,
            "recheck_days": WEBSITE_RECHECK_DAYS if channel.kind == Channel.KIND_WEBSITE else MARKETPLACE_RECHECK_DAYS,
        }
        for row, channel in zip(payload(profile), profile.channels.order_by("sort_order", "id"))
    ]


def staff_decide(profile_id: int, channel_id: int, staff: auth_models.User, data: dict) -> None:
    """Verify, Fail (a reason the shop sees) or reopen one channel; the main one moves online_channel with it."""
    action = data.get("action")
    note_to_shop = (data.get("note_to_shop") or "").strip()[:200] or None
    note_internal = (data.get("note_internal") or "").strip() or None
    if action not in (ACTION_VERIFY, ACTION_FAIL, ACTION_REOPEN):
        raise LanyardError("Pick verify, fail or reopen", lanyard.ERROR_INVALID_FIELD, 400, field="action")
    if action == ACTION_FAIL and not note_to_shop:
        raise LanyardError("Say why it failed: the shop sees this", lanyard.ERROR_INVALID_FIELD, 400, "note_to_shop")
    with transaction.atomic():
        profile = src_models.LanyardProfile.objects.select_for_update().get(id=profile_id)
        channel = profile.channels.filter(id=channel_id).first()
        if channel is None:
            raise LanyardError("Channel not found", lanyard.ERROR_NOT_FOUND, 404)
        now = timezone.now()
        old = channel.status
        evidence = dict(channel.evidence or {})
        evidence.update(
            {
                "decided_by": staff.get_full_name() or staff.email,
                "decided_at": lanyard._iso(now),
                "note_to_shop": note_to_shop,
                "note_internal": note_internal or evidence.get("note_internal"),
            }
        )
        if action == ACTION_REOPEN:
            channel.status, summary = lanyard.CHECK_NEEDS_REVIEW, "Our team is taking another look"
        elif action == ACTION_VERIFY:
            channel.status = lanyard.CHECK_VERIFIED
            summary = "Our team matched this {} to the business".format(
                "website" if channel.kind == Channel.KIND_WEBSITE else "seller page"
            )
        else:
            channel.status, summary = lanyard.CHECK_FAILED, note_to_shop
        channel.checked_at = now
        if action != ACTION_REOPEN:
            channel.source_label = "Checked by our team"
        channel.result_summary = (summary or "")[:200] or None
        channel.evidence = evidence
        channel.save(update_fields=["status", "checked_at", "source_label", "result_summary", "evidence", "updated_at"])
        lanyard.log_event(profile, staff, EVENT_CHANNEL_DECIDED, channel_id=channel.id, status_from=old,
                          status_to=channel.status, note_to_shop=note_to_shop, note_internal=note_internal)  # fmt: skip
        if channel.is_primary:
            sync_primary_check(profile, staff)
            src_models.LanyardCheck.objects.filter(
                profile=profile, location__isnull=True, check_key=lanyard.CHECK_ONLINE_CHANNEL
            ).update(changed_at=None)
            lanyard.compute_level(profile, staff)


def mirror_from_check(check: src_models.LanyardCheck, staff: auth_models.User) -> None:
    """Our team settled online_channel on the case page: the main channel shows the same."""
    channel_id = (check.value_checked or {}).get("channel_id")
    channel = Channel.objects.filter(id=channel_id, profile_id=check.profile_id).first() if channel_id else None
    if channel is None:
        return
    channel.status = check.status
    channel.checked_at = check.checked_at or timezone.now()
    if check.status == lanyard.CHECK_VERIFIED:
        channel.source_label = "Checked by our team"
        channel.result_summary = "Our team matched this to the business"
    elif check.status == lanyard.CHECK_FAILED:
        channel.source_label = "Checked by our team"
        channel.result_summary = (check.note_to_shop or "Didn't pass")[:200]
    channel.save(update_fields=["status", "checked_at", "source_label", "result_summary", "updated_at"])
