"""
Lanyard step 6.5, Level 4 (Fully verified): the website and Street View checks, and starting the Level 4 checks once
a shop reaches Level 3. The rule itself is in lanyard.compute_level; the reputation report is lanyard_reputation and
People is lanyard_people.

- website_control: the shop gives an address on its own website's domain, we email a 6-digit code there and the shop
  enters it (Passed). Free mail domains are refused. A shop with no website goes to a person, who may confirm control
  another way (a call to the number on its Google listing, say). A new website sends the check back (Changed).
- streetview_match: the Street View image of the main location's address, kept next to its storefront photo for a
  person to compare. Always Needs review after a run; no coverage there is noted for the person, never failed.
  Written again only when the address or the storefront photo changes (the image is billed).
"""

import datetime
import hashlib
import hmac
import logging
import re
import secrets
import threading
import uuid

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import close_old_connections, transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard, lanyard_reputation
from src.integrations.services import google_streetview, lanyard_storage, notifications

logger = logging.getLogger(__name__)

LanyardError = lanyard.LanyardError

CODE_TTL_MINUTES = 30
MAX_ATTEMPTS = 5
MAX_SENDS_PER_DAY = 5
RESEND_AFTER_SECONDS = 60
PROVIDER_EMAIL_CODE = "email_code"
PROVIDER_STREETVIEW = "google_streetview"
EVENT_WEBSITE_CODE_SENT = "website_code_sent"
EVENT_WEBSITE_CONFIRMED = "website_confirmed"

# Mail anyone can sign up for proves nothing about owning a website (the list is in settings, shared with control).
FREE_MAIL_DOMAINS = set(getattr(settings, "LANYARD_FREE_MAIL_DOMAINS", []))
_EMAIL = re.compile(r"^[^@\s]+@([^@\s]+\.[^@\s]+)$")


def website_domain(website: str | None) -> str | None:
    """ "https://www.Shop.com/parts" -> "shop.com"."""
    text = (website or "").strip().lower()
    if not text:
        return None
    text = re.sub(r"^[a-z]+://", "", text).split("/")[0].split("?")[0].split(":")[0]
    text = text[4:] if text.startswith("www.") else text
    return text if "." in text else None


def _hash(profile_id: int, code: str) -> str:
    return hmac.new(settings.SECRET_KEY.encode(), "{}:{}".format(profile_id, code).encode(), hashlib.sha256).hexdigest()


def _no_change_after_first_write(check: src_models.LanyardCheck, existed: bool) -> None:
    """A Level 4 check written for the first time isn't a change the shop made: keep it out of the Changed tab."""
    if not existed and check.changed_at:
        src_models.LanyardCheck.objects.filter(id=check.id).update(changed_at=None)


# ---------------------------------------------------------------------------------------------------------------------
# Website control


def sync_website_check(profile: src_models.LanyardProfile, only_if_exists: bool = False) -> None:
    """Writes website_control for the website on file, unless it already stands for that website."""
    existing = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_WEBSITE_CONTROL).first()
    if existing is None and only_if_exists:
        return
    domain = website_domain(profile.company.website)
    if existing is not None and (existing.value_checked or {}).get("website") == domain:
        return
    if domain is None:
        defaults = {
            "status": lanyard.CHECK_NEEDS_REVIEW,
            "note_to_shop": "There's no website on your Lanyard, so we'll confirm this with you another way.",
            "note_internal": "No website: confirm control another way (e.g. call the number on the Google listing).",
        }
    else:
        defaults = {
            "status": lanyard.CHECK_PENDING,
            "note_to_shop": "Confirm you control {}: we email a code to an address there. Do it in Business.".format(
                domain
            ),
            "note_internal": None,
        }
    check = lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_WEBSITE_CONTROL,
        {
            **defaults,
            "level": 4,
            "provider": lanyard.PROVIDER_MANUAL,
            "value_checked": {"website": domain},
            "evidence": None,
            "checked_by": None,
            "checked_at": None,
        },
    )
    _no_change_after_first_write(check, existing is not None)


def website_payload(profile: src_models.LanyardProfile) -> dict:
    """For Business: the domain on file and the code we last sent (never the code itself)."""
    domain = website_domain(profile.company.website)
    code = profile.website_codes.order_by("-created_at").first()
    live = code if code and not code.confirmed_at and code.expires_at > timezone.now() else None
    return {
        "domain": domain,
        "code_sent_to": live.email if live else None,
        "code_expires_at": lanyard._iso(live.expires_at) if live else None,
    }


@transaction.atomic
def send_code(company_id: int, user: auth_models.User, data: dict) -> dict:
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    domain = website_domain(profile.company.website)
    if not domain:
        raise LanyardError("Add your website first", lanyard.ERROR_INVALID_FIELD, 400, field="email")
    email = (data.get("email") or "").strip().lower()
    match = _EMAIL.match(email)
    if not match:
        raise LanyardError("Enter an email address", lanyard.ERROR_INVALID_FIELD, 400, field="email")
    email_domain = match.group(1)
    if email_domain in FREE_MAIL_DOMAINS:
        raise LanyardError(
            "Use an address at {}, not a free mail address".format(domain), lanyard.ERROR_INVALID_FIELD, 400, "email"
        )
    if email_domain != domain and not email_domain.endswith("." + domain):
        raise LanyardError("Use an address that ends in @{}".format(domain), lanyard.ERROR_INVALID_FIELD, 400, "email")
    now = timezone.now()
    recent = profile.website_codes.filter(created_at__gte=now - datetime.timedelta(days=1))
    if recent.count() >= MAX_SENDS_PER_DAY:
        raise LanyardError("That's a lot of codes today; try again tomorrow", lanyard.ERROR_INVALID_FIELD, 429, "email")
    last = recent.order_by("-created_at").first()
    if last and last.created_at > now - datetime.timedelta(seconds=RESEND_AFTER_SECONDS):
        raise LanyardError("Wait a minute before sending another code", lanyard.ERROR_INVALID_FIELD, 429, "email")
    code = "{:06d}".format(secrets.randbelow(1_000_000))
    profile.website_codes.create(
        email=email,
        domain=domain,
        code_hash=_hash(profile.id, code),
        expires_at=now + datetime.timedelta(minutes=CODE_TTL_MINUTES),
        sent_by=user,
    )
    lanyard.log_event(profile, user, EVENT_WEBSITE_CODE_SENT, email=email)
    company = profile.company
    url = "{}/settings/lanyard?section=business".format(settings.FRONTEND_BASE_URL.rstrip("/"))
    context = {
        "subject": "Your AftermarketScout code: {}".format(code),
        "lines": [
            "{} asked to confirm it controls {} on AftermarketScout.".format(company.name, domain),
            "Your code is {}. It works for {} minutes.".format(code, CODE_TTL_MINUTES),
            "If you didn't expect this, you can ignore it.",
        ],
        "button": "Enter it in your Lanyard",
        "app_url": url,
    }
    transaction.on_commit(lambda: notifications.send_lanyard_code_email(email, company, context))
    return lanyard.profile_payload(profile, user)


def confirm_code(company_id: int, user: auth_models.User, data: dict) -> dict:
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    code = re.sub(r"\D", "", str(data.get("code") or ""))
    # The try is counted in its own transaction, so a wrong code still uses one up.
    with transaction.atomic():
        live = (
            profile.website_codes.select_for_update()
            .filter(confirmed_at__isnull=True, expires_at__gt=timezone.now())
            .order_by("-created_at")
            .first()
        )
        if live is None:
            raise LanyardError("That code has expired; send a new one", lanyard.ERROR_INVALID_FIELD, 400, "code")
        if live.attempts >= MAX_ATTEMPTS:
            raise LanyardError("Too many tries; send a new code", lanyard.ERROR_INVALID_FIELD, 400, "code")
        if live.domain != website_domain(profile.company.website):
            raise LanyardError("Your website changed; send a new code", lanyard.ERROR_INVALID_FIELD, 400, "code")
        right = len(code) == 6 and hmac.compare_digest(live.code_hash, _hash(profile.id, code))
        if not right:
            live.attempts += 1
            live.save(update_fields=["attempts"])
    if not right:
        raise LanyardError("That code isn't right", lanyard.ERROR_INVALID_FIELD, 400, "code")

    with transaction.atomic():
        now = timezone.now()
        live.confirmed_at = now
        live.save(update_fields=["confirmed_at"])
        existed = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_WEBSITE_CONTROL).exists()
        check = lanyard._write_check(
            profile,
            None,
            lanyard.CHECK_WEBSITE_CONTROL,
            {
                "level": 4,
                "status": lanyard.CHECK_PASSED,
                "provider": PROVIDER_EMAIL_CODE,
                "value_checked": {"website": live.domain},
                "evidence": {"email": live.email, "confirmed_at": lanyard._iso(now)},
                "checked_by": None,
                "checked_at": now,
                "note_to_shop": None,
                "note_internal": None,
            },
        )
        _no_change_after_first_write(check, existed)
        lanyard.log_event(profile, user, EVENT_WEBSITE_CONFIRMED, email=live.email, domain=live.domain)
        lanyard._report_changes(profile, now, user)
        lanyard.compute_level(profile, user)
    profile.refresh_from_db()
    return lanyard.profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Street View


def _address_line(location: src_models.CompanyLocation) -> str:
    return ", ".join(part for part in (location.address1, location.city, location.state, location.postal_code) if part)


def run_streetview(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation, force: bool = False
) -> None:
    """Writes streetview_match for the main location when its address or storefront photo changed (or staff ask)."""
    storefront = lanyard._newest_photos(location).get(lanyard.DOC_PHOTO_STOREFRONT)
    value = {"address": _address_line(location).upper(), "storefront_id": storefront}
    existing = profile.checks.filter(location=location, check_key=lanyard.CHECK_STREETVIEW).first()
    if existing is not None and existing.value_checked == value and not force:
        return
    note_internal = None
    evidence: dict = {"available": False}
    if not value["address"]:
        note_internal = "No address on the main location yet."
    elif not google_streetview.is_configured():
        note_internal = "Street View isn't set up: compare the address on Google Maps with the storefront photo."
    else:
        try:
            meta = google_streetview.metadata(_address_line(location))
            evidence = {**meta}
            if meta["available"]:
                key = "lanyard/{}/streetview-{}.jpg".format(profile.company_id, uuid.uuid4().hex)
                lanyard_storage.put(key, google_streetview.image(_address_line(location)), "image/jpeg")
                evidence["file_key"] = key
            else:
                note_internal = "Street View has no image here: decide from the photos and the Google listing."
        except (google_streetview.StreetViewError, lanyard_storage.LanyardStorageError) as e:
            evidence = {"available": False, "error": str(e)}
            note_internal = "Street View didn't answer; run it again or compare on Google Maps."
    check = lanyard._write_check(
        profile,
        location.id,
        lanyard.CHECK_STREETVIEW,
        {
            "level": 4,
            "status": lanyard.CHECK_NEEDS_REVIEW,
            "provider": PROVIDER_STREETVIEW,
            "value_checked": value,
            "evidence": evidence,
            "checked_by": None,
            "checked_at": timezone.now(),
            "note_to_shop": None,
            "note_internal": note_internal,
        },
    )
    _no_change_after_first_write(check, existing is not None)
    lanyard.log_event(
        profile, None, lanyard.EVENT_CHECK, check_key=lanyard.CHECK_STREETVIEW, location_id=location.id,
        status=lanyard.CHECK_NEEDS_REVIEW,
    )  # fmt: skip


def on_location_change(profile: src_models.LanyardProfile, location: src_models.CompanyLocation) -> None:
    """A new address or storefront photo on the main location runs Street View again, once Level 4 has started."""
    primary = lanyard.primary_location(profile.company_id)
    if primary is None or primary.id != location.id:
        return
    if profile.checks.filter(location=location, check_key=lanyard.CHECK_STREETVIEW).exists():
        run_streetview(profile, location)


# ---------------------------------------------------------------------------------------------------------------------
# Starting Level 4


def ensure_checks(profile: src_models.LanyardProfile) -> None:
    """Writes the Level 4 checks a Level 3 shop doesn't have yet (website, Street View). Safe to run again."""
    if profile.level < 3:
        return
    if not lanyard.control_on():  # with control on, control proves the website (CR-7)
        sync_website_check(profile)
    primary = lanyard.primary_location(profile.company_id)
    if primary is not None and not profile.checks.filter(location=primary, check_key=lanyard.CHECK_STREETVIEW).exists():
        run_streetview(profile, primary)
    if (
        lanyard_reputation.is_configured()
        and not profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_REPUTATION).exists()
    ):
        lanyard_reputation.run(profile, None, "level3")  # 6.5c: the first report when a shop reaches Level 3


def start_in_background(profile_id: int) -> None:
    def _run() -> None:
        close_old_connections()
        try:
            ensure_checks(src_models.LanyardProfile.objects.select_related("company").get(id=profile_id))
        except Exception:
            logger.exception("Lanyard Level 4 start failed for profile %s", profile_id)
        finally:
            close_old_connections()

    def _go() -> None:
        if lanyard.SEND_IN_THREAD:
            threading.Thread(target=_run, daemon=True).start()
        else:
            _run()

    transaction.on_commit(_go)
