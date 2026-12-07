"""
CR-1 / CR-11, "Confirm you run this business": the control check. Level 2 for every business type while
LANYARD_CONTROL_CHECK is on.

- domain_email: the shop types only the part before the @; the domain is its own. For an online store that is its
  main website channel, for the others the website on its Lanyard. Free mail and site builders are refused (both lists
  in settings). We email a 6-digit code: it works for 10 minutes and 5 tries, and at most 3 go out an hour and 10 a
  day. Only the hash is kept, and the shop sees the address masked. Entering it passes control, and website_control
  too when it is the same domain (the same proof, until Part 4 folds them together).
- reviewer_call: the shop asks us to call ("Can't use these? We'll call you"). Control goes to our team, who settle it
  on the case page with a note saying how they confirmed it.

Control is asked again (Changed, with the usual hold) when the domain it was proved on changes. listed_phone (Twilio
Verify to the Google listing's number) comes in Part 4.
"""

import datetime
import hashlib
import hmac
import re
import secrets

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard
from src.integrations.services import notifications

LanyardError = lanyard.LanyardError
Attempt = src_models.LanyardVerificationAttempt

METHOD_DOMAIN_EMAIL = Attempt.METHOD_DOMAIN_EMAIL
METHOD_REVIEWER_CALL = Attempt.METHOD_REVIEWER_CALL
CODE_TTL_MINUTES = 10
MAX_ATTEMPTS = 5
SENDS_PER_HOUR = 3
SENDS_PER_DAY = 10
EVENT_CODE_SENT = "control_code_sent"
EVENT_CONFIRMED = "control_confirmed"
EVENT_CALL_REQUESTED = "control_call_requested"
EVENT_ASKED_AGAIN = "control_asked_again"
_LOCAL_PART = re.compile(r"^[a-z0-9._%+-]{1,64}$")
NOTE_PENDING = "Confirm you run this business: we email a code to an address at your website, or we call you."


def _domain_of(url: str | None) -> str | None:
    from src.api.services import lanyard_level4  # imports lanyard

    return lanyard_level4.website_domain(url)


def control_domain(profile: src_models.LanyardProfile) -> tuple[str | None, str | None]:
    """(domain, where it came from): an online store's main website channel, else the website on its Lanyard."""
    from src.api.services import lanyard_channels, lanyard_facts  # both import lanyard

    if lanyard_facts.business_type(profile) == lanyard_facts.TYPE_ONLINE:
        channel = lanyard_channels.primary(profile)
        if channel is not None and channel.kind == src_models.LanyardChannel.KIND_WEBSITE:
            return _domain_of(channel.url), "your main website"
    domain = _domain_of(profile.company.website)
    if domain:
        return domain, "your website"
    channel = profile.channels.filter(kind=src_models.LanyardChannel.KIND_WEBSITE).order_by("sort_order", "id").first()
    return (_domain_of(channel.url), "your website") if channel else (None, None)


def _on(domain: str, listed: list[str]) -> bool:
    return any(domain == entry or domain.endswith("." + entry) for entry in listed)


def domain_refusal(domain: str | None) -> str | None:
    """Why this domain can't prove anything, or None."""
    if not domain:
        return "There's no website on your Lanyard yet"
    if _on(domain, getattr(settings, "LANYARD_FREE_MAIL_DOMAINS", [])):
        return "{} is free mail anyone can sign up for".format(domain)
    if _on(domain, getattr(settings, "LANYARD_SITE_BUILDER_DOMAINS", [])):
        return "{} is a site builder or marketplace, so mail there doesn't prove the business is yours".format(domain)
    return None


def mask(email: str) -> str:
    """ "info@shop.com" -> "i•••@shop.com"."""
    local, _, domain = email.partition("@")
    return "{}•••@{}".format(local[:1], domain)


def _hash(profile_id: int, code: str) -> str:
    message = "control:{}:{}".format(profile_id, code).encode()
    return hmac.new(settings.SECRET_KEY.encode(), message, hashlib.sha256).hexdigest()


def _check(profile: src_models.LanyardProfile) -> src_models.LanyardCheck | None:
    return profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_CONTROL).first()


def _live(profile: src_models.LanyardProfile, now: datetime.datetime) -> Attempt | None:
    attempt = (
        profile.verification_attempts.filter(method=METHOD_DOMAIN_EMAIL, status=Attempt.STATUS_SENT)
        .order_by("-created_at", "-id")
        .first()
    )
    return attempt if attempt and attempt.expires_at and attempt.expires_at > now else None


def _open_call(profile: src_models.LanyardProfile) -> Attempt | None:
    return (
        profile.verification_attempts.filter(method=METHOD_REVIEWER_CALL, status=Attempt.STATUS_REQUESTED)
        .order_by("-created_at")
        .first()
    )


def payload(profile: src_models.LanyardProfile) -> dict:
    """The "Confirm you run this business" card: the check, the domain and why it can't be used, the live code (masked
    address, expiry, when another can go), and whether a call is asked for."""
    now = timezone.now()
    check = _check(profile)
    domain, domain_source = control_domain(profile)
    live = _live(profile, now)
    call = _open_call(profile)
    last_hour = profile.verification_attempts.filter(
        method=METHOD_DOMAIN_EMAIL, created_at__gte=now - datetime.timedelta(hours=1)
    ).order_by("created_at")
    resend_at = None
    if last_hour.count() >= SENDS_PER_HOUR:
        resend_at = lanyard._iso(last_hour.first().created_at + datetime.timedelta(hours=1))
    passed = check is not None and check.status in lanyard.CHECK_OK
    return {
        "enabled": lanyard.control_on(),
        "status": check.status if check else None,
        "method": (check.evidence or {}).get("method") if passed and isinstance(check.evidence, dict) else None,
        "checked_at": lanyard._iso(check.checked_at) if check and check.checked_at else None,
        "domain": domain,
        "domain_source": domain_source,
        "domain_refusal": domain_refusal(domain),
        "code": (
            {
                "sent_to": live.target_masked,
                "expires_at": lanyard._iso(live.expires_at),
                "tries_left": max(0, MAX_ATTEMPTS - live.attempts),
            }
            if live
            else None
        ),
        "resend_at": resend_at,
        "call_requested_at": lanyard._iso(call.created_at) if call else None,
    }


def get_options(company_id: int, user: auth_models.User) -> dict:
    """GET lanyard/control/options/."""
    profile = lanyard.get_or_create_profile(company_id, user)
    return payload(profile)


def _write(profile: src_models.LanyardProfile, status: str, value: dict, **fields) -> src_models.LanyardCheck:
    return lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_CONTROL,
        {
            "level": 2,
            "status": status,
            "provider": fields.pop("provider", lanyard.PROVIDER_MANUAL),
            "value_checked": value,
            "evidence": fields.pop("evidence", None),
            "checked_by": fields.pop("checked_by", None),
            "checked_at": fields.pop("checked_at", None),
            "note_to_shop": fields.pop("note_to_shop", None),
            "note_internal": fields.pop("note_internal", None),
        },
    )


def ensure_check(profile: src_models.LanyardProfile) -> None:
    """On submit, while the setting is on: control waits for the shop (a check proved before submit stays)."""
    if not lanyard.control_on() or _check(profile) is not None:
        return
    domain, _ = control_domain(profile)
    check = _write(profile, lanyard.CHECK_PENDING, {"domain": domain}, note_to_shop=NOTE_PENDING)
    # Not a change the shop made: keep it out of the Changed tab.
    src_models.LanyardCheck.objects.filter(id=check.id).update(changed_at=None)


def sync_domain(profile: src_models.LanyardProfile) -> None:
    """Control proved by a code at a domain no longer on file is asked again (Changed, with the usual hold)."""
    check = _check(profile)
    if check is None:
        return
    if check.status not in lanyard.CHECK_OK:
        # Not proved yet: keep the domain it will be proved on current, quietly (nothing for our team to look at).
        domain, _ = control_domain(profile)
        if (check.value_checked or {}).get("domain") != domain:
            src_models.LanyardCheck.objects.filter(id=check.id).update(
                value_checked={**(check.value_checked or {}), "domain": domain}
            )
        return
    if (check.evidence or {}).get("method") != METHOD_DOMAIN_EMAIL:
        return  # our team confirmed it on a call; a new website doesn't undo that
    domain, _ = control_domain(profile)
    if domain == (check.value_checked or {}).get("domain"):
        return
    _write(
        profile,
        lanyard.CHECK_PENDING,
        {"domain": domain},
        note_to_shop="Your website changed: confirm you run the business again.",
    )
    lanyard.log_event(
        profile, None, EVENT_ASKED_AGAIN, domain_from=(check.value_checked or {}).get("domain"), domain=domain
    )


@transaction.atomic
def start(company_id: int, user: auth_models.User, data: dict) -> dict:
    """POST lanyard/control/start/: {method: "domain_email", local_part}. Emails a code to local_part@domain."""
    lanyard.require_editor(user, company_id)
    if data.get("method") != METHOD_DOMAIN_EMAIL:
        raise LanyardError("Pick how to confirm", lanyard.ERROR_INVALID_FIELD, 400, field="method")
    profile = lanyard.get_or_create_profile(company_id, user)
    list(src_models.LanyardProfile.objects.select_for_update().filter(id=profile.id).values_list("id", flat=True))
    domain, _ = control_domain(profile)
    refusal = domain_refusal(domain)
    if refusal:
        raise LanyardError(refusal, lanyard.ERROR_INVALID_FIELD, 400, field="local_part")
    local = (data.get("local_part") or "").strip().lower().split("@")[0]
    if not _LOCAL_PART.match(local):
        raise LanyardError("Enter the part before the @", lanyard.ERROR_INVALID_FIELD, 400, field="local_part")
    now = timezone.now()
    sent = profile.verification_attempts.filter(method=METHOD_DOMAIN_EMAIL)
    if sent.filter(created_at__gte=now - datetime.timedelta(hours=1)).count() >= SENDS_PER_HOUR:
        raise LanyardError(
            "You've had 3 codes this hour; try again later", lanyard.ERROR_INVALID_FIELD, 429, "local_part"
        )
    if sent.filter(created_at__gte=now - datetime.timedelta(days=1)).count() >= SENDS_PER_DAY:
        raise LanyardError(
            "That's a lot of codes today; try again tomorrow", lanyard.ERROR_INVALID_FIELD, 429, "local_part"
        )
    # A new code replaces the one before it.
    sent.filter(status=Attempt.STATUS_SENT).update(status=Attempt.STATUS_LOCKED)
    email = "{}@{}".format(local, domain)
    code = "{:06d}".format(secrets.randbelow(1_000_000))
    profile.verification_attempts.create(
        method=METHOD_DOMAIN_EMAIL,
        status=Attempt.STATUS_SENT,
        target=email,
        target_masked=mask(email),
        domain=domain,
        code_hash=_hash(profile.id, code),
        expires_at=now + datetime.timedelta(minutes=CODE_TTL_MINUTES),
        created_by=user,
    )
    lanyard.log_event(profile, user, EVENT_CODE_SENT, sent_to=mask(email))
    company = profile.company
    context = {
        "subject": "Your AftermarketScout code: {}".format(code),
        "lines": [
            "{} asked to confirm it runs the business at {} on AftermarketScout.".format(company.name, domain),
            "Your code is {}. It works for {} minutes.".format(code, CODE_TTL_MINUTES),
            "If you didn't expect this, you can ignore it.",
        ],
        "button": "Enter it in your Lanyard",
        "app_url": "{}/settings/lanyard?section=business".format(settings.FRONTEND_BASE_URL.rstrip("/")),
    }
    transaction.on_commit(lambda: notifications.send_lanyard_code_email(email, company, context))
    return lanyard.profile_payload(profile, user)


def verify(company_id: int, user: auth_models.User, data: dict) -> dict:
    """POST lanyard/control/verify/: {code}. A wrong code uses up a try even though the request fails."""
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    code = re.sub(r"\D", "", str(data.get("code") or ""))
    now = timezone.now()
    with transaction.atomic():
        live = (
            profile.verification_attempts.select_for_update()
            .filter(method=METHOD_DOMAIN_EMAIL, status=Attempt.STATUS_SENT)
            .order_by("-created_at", "-id")
            .first()
        )
        if live is None or live.expires_at is None or live.expires_at <= now:
            newest = profile.verification_attempts.filter(method=METHOD_DOMAIN_EMAIL).order_by("-created_at").first()
            if newest is not None and newest.status == Attempt.STATUS_LOCKED and newest.attempts >= MAX_ATTEMPTS:
                raise LanyardError("Too many tries; send a new code", lanyard.ERROR_INVALID_FIELD, 400, "code")
            raise LanyardError("That code has expired; send a new one", lanyard.ERROR_INVALID_FIELD, 400, "code")
        if live.domain != control_domain(profile)[0]:
            raise LanyardError("Your website changed; send a new code", lanyard.ERROR_INVALID_FIELD, 400, "code")
        right = len(code) == 6 and hmac.compare_digest(live.code_hash or "", _hash(profile.id, code))
        if not right:
            live.attempts += 1
            if live.attempts >= MAX_ATTEMPTS:
                live.status = Attempt.STATUS_LOCKED
            live.save(update_fields=["attempts", "status"])
    if not right:
        if live.status == Attempt.STATUS_LOCKED:
            raise LanyardError("Too many tries; send a new code", lanyard.ERROR_INVALID_FIELD, 400, "code")
        raise LanyardError("That code isn't right", lanyard.ERROR_INVALID_FIELD, 400, "code")

    with transaction.atomic():
        live.status = Attempt.STATUS_VERIFIED
        live.verified_at = now
        live.save(update_fields=["status", "verified_at"])
        evidence = {"method": METHOD_DOMAIN_EMAIL, "sent_to": live.target_masked, "attempt_id": live.id}
        check = _write(
            profile,
            lanyard.CHECK_PASSED,
            {"domain": live.domain},
            provider=METHOD_DOMAIN_EMAIL,
            evidence=evidence,
            checked_at=now,
        )
        # The shop proved it itself: not a change for our team to look at again.
        src_models.LanyardCheck.objects.filter(id=check.id).update(changed_at=None)
        _pass_website_control(profile, live, now)
        lanyard.log_event(profile, user, EVENT_CONFIRMED, method=METHOD_DOMAIN_EMAIL, domain=live.domain)
        lanyard._report_changes(profile, now, user)
        lanyard.compute_level(profile, user)
    profile.refresh_from_db()
    return lanyard.profile_payload(profile, user)


def _pass_website_control(profile: src_models.LanyardProfile, live: Attempt, now: datetime.datetime) -> None:
    """The same code proves Level 4's "Controls its website" when it went to the website on the Lanyard."""
    from src.api.services import lanyard_level4  # imports lanyard

    if live.domain != lanyard_level4.website_domain(profile.company.website):
        return
    existed = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_WEBSITE_CONTROL).exists()
    check = lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_WEBSITE_CONTROL,
        {
            "level": 4,
            "status": lanyard.CHECK_PASSED,
            "provider": lanyard_level4.PROVIDER_EMAIL_CODE,
            "value_checked": {"website": live.domain},
            "evidence": {"email": live.target_masked, "confirmed_at": lanyard._iso(now), "via": "control"},
            "checked_by": None,
            "checked_at": now,
            "note_to_shop": None,
            "note_internal": None,
        },
    )
    lanyard_level4._no_change_after_first_write(check, existed)


@transaction.atomic
def request_call(company_id: int, user: auth_models.User, data: dict) -> dict:
    """POST lanyard/control/help/: {phone?, note?}. Our team calls and settles control on the case page."""
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    if _open_call(profile) is not None:
        raise LanyardError("We already have your request; we'll call you", lanyard.ERROR_INVALID_FIELD, 409, "note")
    check = _check(profile)
    if check is not None and check.status in lanyard.CHECK_OK:
        raise LanyardError("You've already confirmed this", lanyard.ERROR_INVALID_FIELD, 409, "note")
    phone = (data.get("phone") or "").strip()[:40] or None
    note = (data.get("note") or "").strip()[:500] or None
    profile.verification_attempts.create(
        method=METHOD_REVIEWER_CALL,
        status=Attempt.STATUS_REQUESTED,
        target=phone,
        target_masked=phone,
        note=note,
        created_by=user,
    )
    who = user.get_full_name() or user.email
    internal = "The shop asked for a call to confirm it runs the business ({}{}{}).".format(
        who, ", " + phone if phone else "", ": " + note if note else ""
    )
    domain, _ = control_domain(profile)
    existing = (check.value_checked or {}) if check else {}
    _write(
        profile,
        lanyard.CHECK_NEEDS_REVIEW,
        {**existing, "domain": existing.get("domain", domain)},
        note_to_shop="We'll call you to confirm you run the business.",
        note_internal=internal,
    )
    lanyard.log_event(profile, user, EVENT_CALL_REQUESTED, phone=phone)
    if profile.submitted_at:
        lanyard.compute_level(profile, user)
    return lanyard.profile_payload(profile, user)


def on_settled(check: src_models.LanyardCheck, staff: auth_models.User, verified: bool) -> None:
    """Our team settled control (after the call, or another way): close the call request and record the method."""
    method = METHOD_REVIEWER_CALL
    check.provider = method
    if verified:
        check.evidence = {"method": method, "confirmed_by": staff.get_full_name() or staff.email}
    check.save(update_fields=["provider", "evidence"])
    check.profile.verification_attempts.filter(method=METHOD_REVIEWER_CALL, status=Attempt.STATUS_REQUESTED).update(
        status=Attempt.STATUS_SETTLED, verified_at=timezone.now() if verified else None
    )


def staff_payload(profile: src_models.LanyardProfile) -> dict:
    """For the case page: the shop's card as it sees it, plus every try (masked addresses, call requests)."""
    return {
        **payload(profile),
        "attempts": [
            {
                "id": attempt.id,
                "method": attempt.method,
                "status": attempt.status,
                "target": attempt.target_masked,
                "domain": attempt.domain,
                "attempts": attempt.attempts,
                "note": attempt.note,
                "created_at": lanyard._iso(attempt.created_at),
                "verified_at": lanyard._iso(attempt.verified_at) if attempt.verified_at else None,
                "by": (attempt.created_by.get_full_name() or attempt.created_by.email) if attempt.created_by else None,
            }
            for attempt in profile.verification_attempts.select_related("created_by").order_by("-created_at")[:20]
        ],
    }
