"""Lanyard, build step 2: our review (staff only). The queue of submitted profiles, one case with all its evidence,
and the reviewer's actions: settle a check (Verified, Failed with a reason the shop sees, or reopen), ask the shop for
something, close a request, and mark a profile Not verified. A reviewer never sets a level: lanyard.compute_level
does, from the checks. Every action records who did it and writes an event."""

import datetime

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import (
    lanyard,
    lanyard_alerts,
    lanyard_certificates,
    lanyard_channels,
    lanyard_control,
    lanyard_facts,
    lanyard_flags,
    lanyard_level4,
    lanyard_registry,
    lanyard_reputation,
)
from src.api.services.lanyard import LanyardError
from src.domain import lanyard_lookups
from src.integrations.services import lanyard_storage

Profile = src_models.LanyardProfile

ERROR_NOT_ALLOWED = "not_allowed"

TAB_FLAGS = "flags"
TAB_IN_REVIEW = "in_review"
TAB_NEEDS_INFO = "needs_info"
TAB_CHANGED = "changed"
TAB_VERIFIED = "verified"
TAB_NOT_VERIFIED = "not_verified"
# Level 3 shops with a Level 4 check waiting for a person (their status stays Verified, so they'd hide there).
TAB_LEVEL4 = "level4"
TAB_ALL = "all"
TABS = [TAB_FLAGS, TAB_IN_REVIEW, TAB_NEEDS_INFO, TAB_CHANGED, TAB_LEVEL4, TAB_VERIFIED, TAB_NOT_VERIFIED, TAB_ALL]

ACTION_VERIFY = "verify"
ACTION_FAIL = "fail"
ACTION_REOPEN = "reopen"
# Photos of a dropship-only store (CR-11): our team says they don't apply, with a reason the shop and brands see.
ACTION_NOT_NEEDED = "not_needed"

EVENT_CHECK_SETTLED = "check_settled"
EVENT_REQUEST_ASKED = "request_asked"
EVENT_REQUEST_CLOSED = "request_closed"
EVENT_NOT_VERIFIED = "marked_not_verified"

NOT_VERIFIED_AFTER_DAYS = 14
_OPEN_CHECK = (lanyard.CHECK_PENDING, lanyard.CHECK_NEEDS_REVIEW)


def _iso(value: datetime.datetime | None) -> str | None:
    return value.isoformat() if value else None


def _person(user: auth_models.User | None) -> str | None:
    if user is None:
        return None
    return user.get_full_name() or user.email


def _profile(profile_id: int) -> src_models.LanyardProfile:
    profile = Profile.objects.select_related("company").filter(id=profile_id).first()
    if profile is None or profile.submitted_at is None:
        raise LanyardError("Lanyard not found", lanyard.ERROR_NOT_FOUND, 404)
    return profile


# ---------------------------------------------------------------------------------------------------------------------
# Queue


def list_queue(tab: str) -> dict:
    """Submitted profiles for one tab, the ones waiting longest first, with counts for every tab."""
    profiles = list(
        Profile.objects.filter(submitted_at__isnull=False)
        .exclude(status=Profile.STATUS_DRAFT)
        .select_related("company")
        .prefetch_related("checks", "requests", "risk_flags")
    )
    rows = [_queue_row(profile) for profile in profiles]
    counts = {name: sum(1 for row in rows if _in_tab(row, name)) for name in TABS}
    shown = sorted((row for row in rows if _in_tab(row, tab)), key=lambda row: row["waiting_since"])
    return {"tab": tab, "counts": counts, "rows": shown}


def _in_tab(row: dict, tab: str) -> bool:
    if tab == TAB_ALL:
        return True
    if tab == TAB_CHANGED:
        return row["changed_checks"] > 0
    if tab == TAB_LEVEL4:
        return row["level4_open"] > 0
    if tab == TAB_FLAGS:
        return row["open_flags"] > 0
    return row["status"] == tab


def _queue_row(profile: src_models.LanyardProfile) -> dict:
    checks = list(profile.checks.all())
    requests = list(profile.requests.all())
    open_requests = [request for request in requests if not request.answered_at and not request.closed_at]
    answered = [request for request in requests if request.answered_at and not request.closed_at]
    # Waiting on us since the shop last did something we need to look at.
    moments = [profile.submitted_at]
    moments += [check.changed_at for check in checks if check.changed_at]
    moments += [request.answered_at for request in answered]
    moments += [
        flag.opened_at for flag in profile.risk_flags.all() if flag.status == src_models.LanyardRiskFlag.STATUS_OPEN
    ]
    fixed = lanyard.fixed_lists()  # the queue counts Level 4 by the fixed lists; the case page uses the shop's own
    return {
        "id": profile.id,
        "company_id": profile.company_id,
        "company_name": profile.company.name,
        "legal_name": profile.legal_name,
        "registration_state": profile.registration_state,
        "status": profile.status,
        "level": profile.level,
        "level_hold_until": _iso(profile.level_hold_until),
        "submitted_at": _iso(profile.submitted_at),
        "waiting_since": _iso(max(moments)),
        "open_checks": sum(1 for check in checks if check.status in _OPEN_CHECK),
        "failed_checks": sum(1 for check in checks if check.status == lanyard.CHECK_FAILED),
        "changed_checks": sum(1 for check in checks if check.changed_at),
        "level4_open": (
            sum(1 for check in checks if check.status == lanyard.CHECK_NEEDS_REVIEW and _is_level4(check, fixed))
            if profile.level >= 3
            else 0
        ),
        "open_requests": len(open_requests),
        "answered_requests": len(answered),
        "open_flags": sum(
            1 for flag in profile.risk_flags.all() if flag.status == src_models.LanyardRiskFlag.STATUS_OPEN
        ),
    }


# ---------------------------------------------------------------------------------------------------------------------
# Case


def _lookup(check: src_models.LanyardCheck, profile: src_models.LanyardProfile) -> dict | None:
    value = check.value_checked or {}
    if check.check_key == lanyard.CHECK_BUSINESS_REGISTRATION:
        return lanyard_lookups.registry_search(value.get("registration_state") or profile.registration_state)
    if check.check_key == lanyard.CHECK_RESALE_PERMIT:
        return lanyard_lookups.permit_lookup(value.get("state"))
    if check.check_key == lanyard.CHECK_SANCTIONS:
        return lanyard_lookups.sanctions_search()
    return None


def _is_level4(check: src_models.LanyardCheck, lists: dict) -> bool:
    business, location = lists[4]
    if check.location_id is None:
        return check.check_key in business
    return check.check_key in location


def _required2(check: src_models.LanyardCheck, primary_id: int | None, lists: dict) -> bool:
    business, location = lists[2]
    if check.location_id is None:
        return check.check_key in business
    return check.location_id == primary_id and check.check_key in location


def _images(check: src_models.LanyardCheck) -> list[dict]:
    """streetview_match: the Street View image next to the shop's newest storefront photo (signed, short-lived)."""
    if check.check_key != lanyard.CHECK_STREETVIEW or check.location_id is None:
        return []
    images = []
    key = (check.evidence or {}).get("file_key")
    if key:
        images.append({"label": "Street View", "url": lanyard_storage.link(key, "street-view.jpg")})
    storefront_id = (check.value_checked or {}).get("storefront_id")
    storefront = src_models.LanyardDocument.objects.filter(id=storefront_id).first() if storefront_id else None
    if storefront:
        images.append(
            {
                "label": "Storefront (shop's photo)",
                "url": lanyard_storage.link(storefront.file_key, storefront.file_name),
            }
        )
    return images


def _staff_check(
    check: src_models.LanyardCheck,
    profile: src_models.LanyardProfile,
    primary_id: int | None,
    labels: dict,
    lists: dict,
) -> dict:
    required = _required2(check, primary_id, lists)
    return {
        "id": check.id,
        "check_key": check.check_key,
        "label": lanyard.CHECK_LABELS.get(check.check_key, check.check_key),
        "location_id": check.location_id,
        "location_label": labels.get(check.location_id) if check.location_id else None,
        "level": check.level,
        "required_for_level2": required,
        "status": check.status,
        "provider": check.provider,
        "value_checked": check.value_checked,
        "evidence": check.evidence,
        "checked_by_name": _person(check.checked_by),
        "checked_at": _iso(check.checked_at),
        "changed_at": _iso(check.changed_at),
        "note_to_shop": check.note_to_shop,
        "note_internal": check.note_internal,
        "required_for_level4": _is_level4(check, lists)
        and (check.location_id is None or check.location_id == primary_id),
        "can_mark_not_needed": _can_mark_not_needed(check, profile),
        "images": _images(check),
        "lookup": _lookup(check, profile),
        "can_rerun": _can_rerun(check),
    }


def _can_mark_not_needed(check: src_models.LanyardCheck, profile: src_models.LanyardProfile) -> bool:
    """Photos of a store that ships everything from its suppliers (fulfillment: dropship only), while the type-based
    Level 2 rules are on."""
    if check.check_key != lanyard.CHECK_PHOTOS or not lanyard.type_levels_on():
        return False
    fulfillment = lanyard_facts.current(profile).get(lanyard_facts.KEY_FULFILLMENT) or None
    return bool(fulfillment and fulfillment.value == lanyard_facts.FULFILLMENT_DROPSHIP)


def _can_rerun(check: src_models.LanyardCheck) -> bool:
    """Cobalt's checks and the phone line can run again while open (a settled one is reopened first)."""
    if check.check_key == lanyard.CHECK_STREETVIEW:
        return check.status in _OPEN_CHECK  # a new image, e.g. after Street View was down
    if check.check_key == lanyard.CHECK_REPUTATION:
        return lanyard_reputation.is_configured()  # a fresh report at any time; it goes back to a person
    if check.location_id is not None or check.status not in _OPEN_CHECK:
        return False
    if check.check_key == lanyard.CHECK_PHONE_LINE:
        return lanyard.twilio_lookup.is_configured()
    return lanyard.cobalt.is_configured() and check.check_key in lanyard.COBALT_CHECKS


def _staff_request(request: src_models.LanyardRequest) -> dict:
    payload = lanyard._request_payload(request)
    payload["asked_by_name"] = _person(request.asked_by)
    payload["answered_by_name"] = _person(request.answered_by)
    payload["check_id"] = request.check_item_id
    payload["closed_at"] = _iso(request.closed_at)
    return payload


def _can_mark_not_verified(checks: list[src_models.LanyardCheck], primary_id: int | None, lists: dict) -> bool:
    """A Level 2 check Failed at least 14 days ago and still failed."""
    cutoff = timezone.now() - datetime.timedelta(days=NOT_VERIFIED_AFTER_DAYS)
    for check in checks:
        if (
            _required2(check, primary_id, lists)
            and check.status == lanyard.CHECK_FAILED
            and check.checked_at
            and check.checked_at <= cutoff
        ):
            return True
    return False


def get_case(profile_id: int, staff: auth_models.User) -> dict:
    """Everything a reviewer needs on one page: what the shop sees, plus every check with its evidence, who settled it
    and the notes; the requests; the event log; and how to reach the shop."""
    profile = _profile(profile_id)
    payload = lanyard.profile_payload(profile, staff)
    locations = lanyard.company_locations(profile.company_id)
    primary_id = locations[0].id if locations else None
    labels = {
        location.id: location.label or location.address1 or "Location {}".format(location.id) for location in locations
    }
    checks = list(profile.checks.select_related("checked_by").order_by("location_id", "check_key"))
    lists = lanyard.level_lists(profile, locations[0] if locations else None)
    events = profile.events.select_related("actor").order_by("-at", "-id")[:200]
    payload["review"] = {
        "checks": sorted(
            (_staff_check(check, profile, primary_id, labels, lists) for check in checks),
            key=lambda item: (not item["required_for_level2"], item["location_id"] or 0, item["check_key"]),
        ),
        "requests": [
            _staff_request(request)
            for request in profile.requests.select_related("check_item", "asked_by", "answered_by").order_by(
                "-asked_at"
            )
        ],
        "events": [
            {"id": event.id, "at": _iso(event.at), "actor_name": _person(event.actor), "action": event.action,
             "details": event.details}
            for event in events
        ],  # fmt: skip
        "contacts": [
            {"name": member["name"], "role": member["role"], "email": member.get("email")}
            for member in payload["members"]
        ],
        "level_hold_until": _iso(profile.level_hold_until),
        "can_mark_not_verified": profile.status != Profile.STATUS_NOT_VERIFIED
        and _can_mark_not_verified(checks, primary_id, lists),
        "registry": lanyard_lookups.registry_search(profile.registration_state),
        "flags": lanyard_flags.staff_flags(profile),
        # CR-11: every online channel with what the read found (staff only), and how control stands.
        "channels": lanyard_channels.staff_payload(profile),
        "control": lanyard_control.staff_payload(profile),
        # 6.5c: the latest reputation report, its sources and what each run cost.
        "reputation": lanyard_reputation.staff_payload(profile),
        # CR-9: the latest state registry snapshot; the rubric staff check photos against.
        "registry_snapshot": lanyard_registry.staff_payload(profile),
        "photo_rubric": list(settings.LANYARD_PHOTO_RUBRIC),
    }
    payload["issued_certificates"] = lanyard_certificates.admin_certificates(profile)
    return payload


# ---------------------------------------------------------------------------------------------------------------------
# Actions


def settle_check(profile_id: int, check_id: int, staff: auth_models.User, data: dict) -> dict:
    """Verified, Failed (a reason the shop sees is required) or reopen (back to Needs review). Settling clears the
    changed mark and closes the requests about that check; then the level follows the checks."""
    action = data["action"]
    note_to_shop = (data.get("note_to_shop") or "").strip() or None
    note_internal = (data.get("note_internal") or "").strip() or None
    if action == ACTION_FAIL and not note_to_shop:
        raise LanyardError("Say why it failed: the shop sees this", lanyard.ERROR_INVALID_FIELD, 400, "note_to_shop")
    if action == ACTION_NOT_NEEDED and not note_to_shop:
        raise LanyardError(
            "Say why it isn't needed: the shop sees this", lanyard.ERROR_INVALID_FIELD, 400, "note_to_shop"
        )
    with transaction.atomic():
        profile = Profile.objects.select_for_update().get(id=_profile(profile_id).id)
        check = profile.checks.filter(id=check_id).first()
        if check is None:
            raise LanyardError("Check not found", lanyard.ERROR_NOT_FOUND, 404)
        if check.check_key == lanyard.CHECK_TRADE:
            # Worked out from connections and orders every day (lanyard.refresh_trade); a person never settles it.
            raise LanyardError("The trade check is automatic", lanyard.ERROR_INVALID_FIELD, 400, "check_id")
        if action == ACTION_NOT_NEEDED and not _can_mark_not_needed(check, profile):
            raise LanyardError(
                "Only a dropship-only store's photos can be marked not needed",
                lanyard.ERROR_INVALID_FIELD,
                400,
                "action",
            )
        if check.check_key == lanyard.CHECK_CONTROL and action == ACTION_VERIFY and not note_internal:
            raise LanyardError("Say how you confirmed they run it", lanyard.ERROR_INVALID_FIELD, 400, "note_internal")
        now = timezone.now()
        old_status = check.status
        if action == ACTION_REOPEN:
            check.status = lanyard.CHECK_NEEDS_REVIEW
            check.checked_by = None
            check.checked_at = None
            check.note_to_shop = note_to_shop
        elif action == ACTION_NOT_NEEDED:
            check.status = lanyard.CHECK_NOT_NEEDED
            check.checked_by = staff
            check.checked_at = now
            check.changed_at = None
            check.note_to_shop = note_to_shop
        else:
            check.status = lanyard.CHECK_VERIFIED if action == ACTION_VERIFY else lanyard.CHECK_FAILED
            check.checked_by = staff
            check.checked_at = now
            check.changed_at = None
            check.note_to_shop = note_to_shop
        if note_internal is not None:
            check.note_internal = note_internal
        check.save()
        if action in (ACTION_VERIFY, ACTION_NOT_NEEDED):
            profile.requests.filter(check_item=check, closed_at__isnull=True).update(closed_at=now)
        if check.check_key == lanyard.CHECK_CONTROL and action != ACTION_REOPEN:
            lanyard_control.on_settled(check, staff, action == ACTION_VERIFY)
        if check.check_key == lanyard.CHECK_ONLINE_CHANNEL:
            lanyard_channels.mirror_from_check(check, staff)
        lanyard.log_event(
            profile,
            staff,
            EVENT_CHECK_SETTLED,
            check_id=check.id,
            check_key=check.check_key,
            location_id=check.location_id,
            status_from=old_status,
            status_to=check.status,
            note_to_shop=note_to_shop,
            note_internal=note_internal,
        )
        lanyard.compute_level(profile, staff)
        if action == ACTION_VERIFY and check.check_key == lanyard.CHECK_RESALE_PERMIT:
            # A verified permit can make certificates signable: a to-do and an email for the state.
            lanyard_certificates.notify_ready(profile, staff)
        if action == ACTION_FAIL:
            context = {"check_key": check.check_key, "reason": note_to_shop}
            transaction.on_commit(
                lambda: lanyard._email_shop_in_background(profile.id, lanyard.SHOP_EMAIL_CHECK_FAILED, context)
            )
    return get_case(profile.id, staff)


RERUN_WAIT_SECONDS = 20


def rerun_check(profile_id: int, check_id: int, staff: auth_models.User) -> dict:
    """Runs an open registry, EIN or sanctions check through Cobalt again, or the phone line through Twilio, while the
    reviewer waits (a slow state search stays pending with its retry id; running it again collects it at no extra
    cost)."""
    profile = _profile(profile_id)
    check = profile.checks.filter(id=check_id).first()
    if check is None:
        raise LanyardError("Check not found", lanyard.ERROR_NOT_FOUND, 404)
    if check.check_key == lanyard.CHECK_STREETVIEW and check.location is not None:
        if not _can_rerun(check):
            raise LanyardError("Only an open Street View check runs again", ERROR_NOT_ALLOWED, 409)
        lanyard_level4.run_streetview(profile, check.location, force=True)
        return get_case(profile.id, staff)
    if check.check_key == lanyard.CHECK_REPUTATION and check.location_id is None:
        if not lanyard_reputation.is_configured():
            raise LanyardError("The reputation report isn't set up", lanyard.ERROR_NOT_CONFIGURED, 503)
        lanyard_reputation.run(profile, staff, "staff")
        return get_case(profile.id, staff)
    if check.check_key == lanyard.CHECK_PHONE_LINE and check.location_id is None:
        if not lanyard.twilio_lookup.is_configured():
            raise LanyardError("Twilio isn't set up", lanyard.ERROR_NOT_CONFIGURED, 503)
        if not _can_rerun(check):
            raise LanyardError("Only an open phone check runs again", ERROR_NOT_ALLOWED, 409)
        lanyard._run_phone_check(profile, force=True)
        lanyard.compute_level(profile, staff)
        return get_case(profile.id, staff)
    if not lanyard.cobalt.is_configured():
        raise LanyardError("Cobalt isn't set up", lanyard.ERROR_NOT_CONFIGURED, 503)
    if not _can_rerun(check):
        raise LanyardError("Only an open registry, EIN or sanctions check runs again", ERROR_NOT_ALLOWED, 409)
    if check.status != lanyard.CHECK_PENDING:
        src_models.LanyardCheck.objects.filter(id=check.id).update(status=lanyard.CHECK_PENDING)
    lanyard.run_cobalt_checks(profile.id, keys=(check.check_key,), actor=staff, wait_seconds=RERUN_WAIT_SECONDS)
    return get_case(profile.id, staff)


def ask_shop(profile_id: int, staff: auth_models.User, data: dict) -> dict:
    """Asks the shop for one specific thing, about one check where there is one. The profile is Needs info until the
    shop answers (or we close it)."""
    message = data["message"].strip()
    if not message:
        raise LanyardError("Write what you need from the shop", lanyard.ERROR_INVALID_FIELD, 400, "message")
    with transaction.atomic():
        profile = Profile.objects.select_for_update().get(id=_profile(profile_id).id)
        check = None
        if data.get("check_id"):
            check = profile.checks.filter(id=data["check_id"]).first()
            if check is None:
                raise LanyardError("Check not found", lanyard.ERROR_NOT_FOUND, 404)
        request = src_models.LanyardRequest.objects.create(
            profile=profile, check_item=check, message=message, asked_by=staff
        )
        lanyard.log_event(
            profile, staff, EVENT_REQUEST_ASKED, request_id=request.id, check_id=check.id if check else None
        )
        lanyard.compute_level(profile, staff)
        transaction.on_commit(
            lambda: lanyard._email_shop_in_background(profile.id, lanyard.SHOP_EMAIL_NEEDS_INFO, {"message": message})
        )
    return get_case(profile.id, staff)


def close_request(profile_id: int, request_id: int, staff: auth_models.User) -> dict:
    """We have what we needed (or no longer need it)."""
    with transaction.atomic():
        profile = Profile.objects.select_for_update().get(id=_profile(profile_id).id)
        request = profile.requests.filter(id=request_id, closed_at__isnull=True).first()
        if request is None:
            raise LanyardError("Request not found", lanyard.ERROR_NOT_FOUND, 404)
        request.closed_at = timezone.now()
        request.save(update_fields=["closed_at"])
        lanyard.log_event(profile, staff, EVENT_REQUEST_CLOSED, request_id=request.id)
        lanyard.compute_level(profile, staff)
    return get_case(profile.id, staff)


def decide_flag(profile_id: int, flag_id: int, staff: auth_models.User, data: dict) -> dict:
    """Clear or confirm a risk flag (lanyard_flags.decide), then the case as it is now."""
    lanyard_flags.decide(_profile(profile_id).id, flag_id, staff, data)
    return get_case(profile_id, staff)


def mark_not_verified(profile_id: int, staff: auth_models.User, data: dict) -> dict:
    """A Level 2 check failed and the shop did not fix it within 14 days."""
    with transaction.atomic():
        profile = Profile.objects.select_for_update().get(id=_profile(profile_id).id)
        locations = lanyard.company_locations(profile.company_id)
        primary_id = locations[0].id if locations else None
        lists = lanyard.level_lists(profile, locations[0] if locations else None)
        if not _can_mark_not_verified(list(profile.checks.all()), primary_id, lists):
            raise LanyardError(
                "Only after a Level 2 check has been failed for 14 days", ERROR_NOT_ALLOWED, 409, "status"
            )
        old_status, old_level = profile.status, profile.level
        profile.status = Profile.STATUS_NOT_VERIFIED
        profile.level = min(profile.level, 1)
        profile.level_hold_until = None
        profile.save(update_fields=["status", "level", "level_hold_until", "updated_at"])
        lanyard.log_event(
            profile, staff, EVENT_NOT_VERIFIED, status_from=old_status, note=(data.get("note") or "").strip() or None
        )
        if old_status != Profile.STATUS_NOT_VERIFIED:
            lanyard_alerts.tell_brands(profile, old_level, profile.level, Profile.STATUS_NOT_VERIFIED)
    return get_case(profile.id, staff)
