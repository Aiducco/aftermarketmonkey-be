"""
Lanyard step 6.2, keep it current: scheduled re-checks of what can change after we verified it, and who we tell.

Re-checks (`lanyard_rechecks`, daily): sanctions every 30 days, the state registration every 90, the Google listing every
30 and the phone line every 180, each with the runner the first check used. A re-check never fails a shop on its own:
- the same result refreshes the check (checked_at, evidence) and keeps its status;
- a different result puts the check back in review (Needs review, marked changed), so a Level 2 shop keeps its level
  for 14 days while a person looks (lanyard.compute_level). A result a person already accepted is not different.

Who hears about it:
- the shop's owners and admins, one email per re-check run with what changed (never about sanctions);
- our staff, one daily digest of re-check changes, level drops and brand alerts;
- brands the shop shares its Lanyard with, and where it is pending or approved, when its level drops or it is no longer
  verified: a LanyardBrandAlert in Brand Portal plus an email. Other brands never saw the level and get nothing.
"""

import datetime
import json
import logging
import threading

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import close_old_connections, transaction
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import (
    direct_brands,
    lanyard,
    lanyard_facts,
    lanyard_registry,
    lanyard_sharing,
    lanyard_sources,
)
from src.integrations.services import (
    cobalt,
    google_places,
    notifications,
    twilio_lookup,
)

logger = logging.getLogger(__name__)

RECHECK_DAYS = dict(settings.LANYARD_RECHECK_DAYS)  # by check key; certificates run daily on their own
REGISTRATION_WAIT_SECONDS = 60  # a slow state search finishes on the next run, with its retry id

OUTCOME_SAME = "same"
OUTCOME_CHANGED = "changed"
OUTCOME_WAITING = "waiting"
OUTCOME_SKIPPED = "skipped"
OUTCOME_ERROR = "error"

EVENT_RECHECKED = "rechecked"
EVENT_BRAND_ALERT = "brand_alert"


def is_configured(check_key: str) -> bool:
    if check_key in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_BUSINESS_REGISTRATION, lanyard.CHECK_PEOPLE_SANCTIONS):
        return cobalt.is_configured()
    if check_key == lanyard.CHECK_GOOGLE_LISTING:
        return google_places.is_configured()
    if check_key == lanyard.CHECK_PHONE_LINE:
        return twilio_lookup.is_configured()
    return False


def _last_seen(check: src_models.LanyardCheck) -> datetime.datetime | None:
    return check.last_rechecked_at or check.checked_at


def due_checks(now: datetime.datetime, keys: list[str] | None = None) -> list[src_models.LanyardCheck]:
    """Passed or Verified checks on submitted Lanyards whose last check is older than their interval, oldest first.
    Checks still open are with a person and are not re-checked."""
    keys = [key for key in (keys or RECHECK_DAYS) if key in RECHECK_DAYS]
    rows = (
        src_models.LanyardCheck.objects.filter(
            check_key__in=keys, status__in=lanyard.CHECK_OK, profile__submitted_at__isnull=False
        )
        .exclude(profile__status=src_models.LanyardProfile.STATUS_DRAFT)
        .select_related("profile__company", "location")
    )
    due = []
    for check in rows:
        seen = _last_seen(check)
        if seen is None or seen <= now - datetime.timedelta(days=RECHECK_DAYS[check.check_key]):
            due.append(check)
    due.sort(key=lambda check: (_last_seen(check) or datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)))
    return due


def _fingerprint(check_key: str, evidence: dict | None) -> str:
    """The facts that decide a result, so one a person already accepted isn't flagged again."""
    evidence = evidence or {}
    if check_key in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS):
        facts = evidence.get("hits") or []
    elif check_key == lanyard.CHECK_BUSINESS_REGISTRATION:
        record = evidence.get("record") or {}
        facts = [
            evidence.get("found"),
            (record.get("status") or "").lower(),
            evidence.get("name_matches"),
            evidence.get("state_matches"),
            record.get("sos_id"),
            lanyard_registry.officer_keys(record.get("officers")),
        ]
    elif check_key == lanyard.CHECK_GOOGLE_LISTING:
        facts = [evidence.get("business_status"), evidence.get("name_matches"), evidence.get("address_matches")]
    else:
        facts = [evidence.get("valid"), evidence.get("line_type")]
    return json.dumps(facts, sort_keys=True, default=str)


def _registration_note(evidence: dict) -> str:
    record = evidence.get("record") or {}
    changes = evidence.get("registry_changes") or []
    if not evidence.get("found"):
        found = "The state registry no longer shows your business under its legal name."
    elif changes and (record.get("status") or "").lower() == "active":
        found = "The state registry now lists {} for your business.".format(
            " and ".join(
                {"entity_number": "a different entity number", "officers": "different officers"}[c] for c in changes
            )
        )
    elif record.get("status") and (record.get("status") or "").lower() != "active":
        found = "The state registry now shows your business as {}.".format(record.get("status"))
    else:
        found = "The state registry shows something different from your Lanyard."
    return found + " If that's wrong, check your filing with the state, then tell us at support@aftermarketscout.com."


def _run(check: src_models.LanyardCheck) -> tuple[str, dict | None, str | None, str | None]:
    """(outcome, evidence, note to the shop, provider) from the provider. OUTCOME_SAME stands for a passing answer
    here; the caller compares a non-passing one with what a person accepted."""
    profile = check.profile
    key = check.check_key
    value = check.value_checked or {}
    try:
        if key in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS):
            runner = lanyard._cobalt_sanctions if key == lanyard.CHECK_SANCTIONS else lanyard._cobalt_people_sanctions
            status, evidence = runner(profile, check)
            return (OUTCOME_SAME if status == lanyard.CHECK_PASSED else OUTCOME_CHANGED), evidence, None, "cobalt"
        if key == lanyard.CHECK_BUSINESS_REGISTRATION:
            probe = src_models.LanyardCheck(
                profile=profile,
                check_key=key,
                value_checked=check.value_checked,
                evidence={"retry_id": (check.evidence or {}).get("recheck_retry_id")},
            )
            status, evidence = lanyard._cobalt_registration(profile, probe, REGISTRATION_WAIT_SECONDS)
            if status == lanyard.CHECK_PENDING:
                return (OUTCOME_WAITING if evidence.get("retry_id") else OUTCOME_ERROR), evidence, None, "cobalt"
            # CR-9: keep what the registry said; a new entity number or other officers go to a person.
            _, moved = lanyard_registry.record(profile, evidence, lanyard_sources.source_label(profile, check))
            if moved:
                evidence = {**evidence, "registry_changes": moved}
            if status == lanyard.CHECK_PASSED and not moved:
                return OUTCOME_SAME, evidence, None, "cobalt"
            return OUTCOME_CHANGED, evidence, _registration_note(evidence), "cobalt"
        if key == lanyard.CHECK_GOOGLE_LISTING:
            if not value.get("place_id") or check.location is None:
                return OUTCOME_SKIPPED, None, None, None
            place = lanyard._place_details(value["place_id"], None)
            lanyard_facts.write_google(
                profile, check.location, place
            )  # hours and type stay current, whatever the check
            status, _, evidence, note = lanyard._listing_result(profile, check.location, place)
            if status == lanyard.CHECK_PASSED:
                return OUTCOME_SAME, evidence, None, "google_places"
            note = (
                note or ""
            ) + " If that's wrong, fix your listing on Google, then tell us at support@aftermarketscout.com."
            return OUTCOME_CHANGED, evidence, note.strip(), "google_places"
        if key == lanyard.CHECK_PHONE_LINE:
            if not value.get("phone"):
                return OUTCOME_SKIPPED, None, None, None
            status, note, result, provider = lanyard._phone_result(value["phone"])
            lanyard_facts.write_phone_line_type(profile, value["phone"], result)
            if status == lanyard.CHECK_PENDING:
                return OUTCOME_ERROR, None, None, provider
            return (OUTCOME_SAME if status == lanyard.CHECK_PASSED else OUTCOME_CHANGED), result, note, provider
    except (cobalt.CobaltError, lanyard.LanyardError) as e:
        logger.warning("Lanyard re-check of check %s failed: %s", check.id, e)
        return OUTCOME_ERROR, None, None, None
    return OUTCOME_SKIPPED, None, None, None


def recheck(check: src_models.LanyardCheck, now: datetime.datetime) -> str:
    """Re-checks one due check and writes what it found (see the module docstring). Returns the outcome."""
    outcome, evidence, note, provider = _run(check)
    if outcome in (OUTCOME_SKIPPED, OUTCOME_ERROR):
        return outcome
    with transaction.atomic():
        current = src_models.LanyardCheck.objects.select_for_update().filter(id=check.id).first()
        if current is None or current.status not in lanyard.CHECK_OK or current.value_checked != check.value_checked:
            return OUTCOME_SKIPPED  # the shop changed it or a person settled it meanwhile
        if outcome == OUTCOME_WAITING:
            current.evidence = {**(current.evidence or {}), "recheck_retry_id": evidence.get("retry_id")}
            current.save(update_fields=["evidence"])
            return OUTCOME_WAITING
        if outcome == OUTCOME_CHANGED and _fingerprint(current.check_key, evidence) == _fingerprint(
            current.check_key, current.evidence
        ):
            outcome = OUTCOME_SAME  # what a person already looked at and accepted
        current.evidence = evidence
        current.checked_at = now
        current.last_rechecked_at = now
        fields = ["evidence", "checked_at", "last_rechecked_at"]
        if outcome == OUTCOME_CHANGED:
            current.status = lanyard.CHECK_NEEDS_REVIEW
            current.changed_at = now
            current.note_to_shop = note
            current.provider = provider or current.provider
            fields += ["status", "changed_at", "note_to_shop", "provider"]
        current.save(update_fields=fields)
        lanyard.log_event(
            current.profile,
            None,
            EVENT_RECHECKED,
            check_key=current.check_key,
            location_id=current.location_id,
            outcome=outcome,
        )
    if current.check_key == lanyard.CHECK_BUSINESS_REGISTRATION and current.location_id is None:
        from src.api.services import (
            lanyard_people,  # imports lanyard, which imports this module lazily
        )

        lanyard_people.run_match(current.profile)  # the registry's officers may have changed
    return outcome


def email_shop_changes(profile: src_models.LanyardProfile, checks: list[src_models.LanyardCheck]) -> None:
    """One email to the shop's owners and admins with what the re-checks found (sanctions never)."""
    shown = [
        check for check in checks if check.check_key not in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS)
    ]
    if not shown:
        return
    labels = {location.id: location.label for location in lanyard.company_locations(profile.company_id)}
    lines = ["We re-checked the Lanyard for {} and something changed:".format(profile.company.name)]
    for check in shown:
        where = "{}: ".format(labels[check.location_id]) if check.location_id in labels else ""
        lines.append(
            "{}{}. {}".format(
                where, lanyard.CHECK_LABELS.get(check.check_key, check.check_key), check.note_to_shop or ""
            )
        )
    subject = (
        "Your Google listing shows a change"
        if len(shown) == 1 and shown[0].check_key == lanyard.CHECK_GOOGLE_LISTING
        else "Something changed on your Lanyard"
    )
    lanyard._email_shop_in_background(profile.id, lanyard.SHOP_EMAIL_RECHECK, {"subject": subject, "lines": lines})


# ---------------------------------------------------------------------------------------------------------------------
# Brands


# Why, by the level the shop dropped to.
DROP_REASONS = {
    3: "A Level 4 check didn't pass, or stayed open too long after a change.",
    2: "We no longer see the regular trade that Level 3 needs.",
    1: "A Level 2 check didn't pass, or stayed open too long after a change.",
    0: "A Level 2 check didn't pass, or stayed open too long after a change.",
}


def _alert_message(company_name: str, level_from: int, level_to: int, status: str) -> tuple[str, str]:
    labels = lanyard_sharing.BRAND_LEVEL_LABELS
    if status == src_models.LanyardProfile.STATUS_NOT_VERIFIED and level_to >= level_from:
        return src_models.LanyardBrandAlert.KIND_NOT_VERIFIED, "{} is no longer verified by AftermarketScout.".format(
            company_name
        )
    message = "{} dropped from {} to {}. {}".format(
        company_name,
        labels.get(level_from, level_from),
        labels.get(level_to, level_to),
        DROP_REASONS.get(level_to, ""),
    ).strip()
    return src_models.LanyardBrandAlert.KIND_LEVEL_DROPPED, message


def tell_brands(profile: src_models.LanyardProfile, level_from: int, level_to: int, status: str) -> int:
    """Called by lanyard.compute_level when a submitted shop's level drops or it becomes Not verified: an alert for
    every brand it shares with where it is pending or approved, and an email to that brand's users after commit."""
    company = profile.company
    shares = src_models.LanyardShare.objects.filter(profile=profile, revoked_at__isnull=True)
    made = []
    for share in shares:
        request = src_models.IntegrationRequest.objects.filter(
            company_id=profile.company_id,
            provider_id=share.provider_id,
            status__in=[src_models.IntegrationRequest.STATUS_PENDING, src_models.IntegrationRequest.STATUS_APPROVED],
        ).first()
        if request is None:
            continue
        kind, message = _alert_message(company.name, level_from, level_to, status)
        alert = src_models.LanyardBrandAlert.objects.create(
            provider_id=share.provider_id,
            profile=profile,
            request=request,
            kind=kind,
            level_from=level_from,
            level_to=level_to,
            message=message,
        )
        lanyard.log_event(profile, None, EVENT_BRAND_ALERT, provider_id=share.provider_id, alert_id=alert.id)
        made.append(alert.id)
    for alert_id in made:
        transaction.on_commit(lambda alert_id=alert_id: _email_brand_in_background(alert_id))
    return len(made)


def _email_brand_in_background(alert_id: int) -> None:
    if not lanyard.SEND_IN_THREAD:
        _email_brand(alert_id)
        return
    threading.Thread(target=_email_brand, args=(alert_id,), daemon=True).start()


def _email_brand(alert_id: int) -> None:
    try:
        alert = src_models.LanyardBrandAlert.objects.select_related("profile__company").get(id=alert_id)
        direct_brand = src_models.DirectBrand.objects.select_related("provider", "brand_company").get(
            provider_id=alert.provider_id
        )
        url = "{}/brand-portal?tab=activity".format(settings.FRONTEND_BASE_URL.rstrip("/"))
        notifications.send_brand_users_email(
            direct_brand,
            src_enums.NotificationEmailType.LANYARD_BRAND_ALERT,
            {
                "subject": "Lanyard alert: {}".format(alert.profile.company.name),
                "lines": [
                    alert.message,
                    "The shop shares its Lanyard with you. Open Brand Portal to see its profile and decide what to do.",
                ],
                "button": "Open Brand Portal",
                "app_url": url,
            },
        )
    except Exception:
        logger.exception("Lanyard brand alert email failed for alert %s", alert_id)
    finally:
        close_old_connections()


def _alert_payload(alert: src_models.LanyardBrandAlert) -> dict:
    labels = lanyard_sharing.BRAND_LEVEL_LABELS
    return {
        "id": alert.id,
        "request_id": alert.request_id,
        "shop": alert.profile.company.name,
        "kind": alert.kind,
        "level_from": alert.level_from,
        "level_to": alert.level_to,
        "level_from_label": labels.get(alert.level_from),
        "level_to_label": labels.get(alert.level_to),
        "message": alert.message,
        "created_at": lanyard._iso(alert.created_at),
        "read": alert.read_at is not None,
    }


def list_alerts(user: auth_models.User) -> dict:
    """The caller's brand's newest 50 alerts and how many are unread. Raises 403 brand_access_denied."""
    direct_brand = direct_brands._brand_for_caller(user)
    rows = src_models.LanyardBrandAlert.objects.filter(provider_id=direct_brand.provider_id)
    items = rows.select_related("profile__company").order_by("-created_at", "-id")[:50]
    return {"items": [_alert_payload(alert) for alert in items], "unread": rows.filter(read_at__isnull=True).count()}


def mark_alerts_read(user: auth_models.User) -> dict:
    direct_brand = direct_brands._brand_for_caller(user)
    src_models.LanyardBrandAlert.objects.filter(provider_id=direct_brand.provider_id, read_at__isnull=True).update(
        read_at=timezone.now()
    )
    return list_alerts(user)


# ---------------------------------------------------------------------------------------------------------------------
# Staff


def staff_digest_lines(since: datetime.datetime) -> list[str]:
    """What changed since `since`: re-checks that found something, level drops and brand alerts. Empty: nothing."""
    events = (
        src_models.LanyardEvent.objects.filter(at__gte=since, action__in=[EVENT_RECHECKED, lanyard.EVENT_LEVEL])
        .select_related("profile__company")
        .order_by("profile_id", "at")
    )
    rechecks, drops = [], []
    for event in events:
        details = event.details or {}
        name = "{} (profile {})".format(event.profile.company.name, event.profile_id)
        if event.action == EVENT_RECHECKED and details.get("outcome") == OUTCOME_CHANGED:
            rechecks.append("- {}: {}".format(name, lanyard.CHECK_LABELS.get(details.get("check_key"), "?")))
        elif event.action == lanyard.EVENT_LEVEL and (details.get("level_to") or 0) < (details.get("level_from") or 0):
            drops.append("- {}: Level {} to {}".format(name, details.get("level_from"), details.get("level_to")))
    alerts = (
        src_models.LanyardBrandAlert.objects.filter(created_at__gte=since)
        .select_related("profile__company", "provider")
        .order_by("created_at")
    )
    told = ["- {} told about {}".format(alert.provider.name, alert.profile.company.name) for alert in alerts]
    lines = []
    if rechecks:
        lines += ["Re-checks that found a change (now in the Changed queue):"] + rechecks
    if drops:
        lines += ["Level drops:"] + drops
    if told:
        lines += ["Brands told:"] + told
    return lines


def send_staff_digest(lines: list[str]) -> bool:
    """Emails our staff the digest (staff_digest_lines). False when it couldn't be sent."""
    return notifications.send_staff_notice("Lanyard daily: what changed", lines)
