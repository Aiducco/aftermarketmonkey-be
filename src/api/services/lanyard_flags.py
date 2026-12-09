"""
Lanyard risk flags (levels review CR-6): something on this profile is also on another account, or a sanctions screen
found a possible match. Staff only: the shop sees just that we're checking something (``under_check``) and brands see
nothing.

- refresh(profile) compares the profile with every other company's Lanyard and opens a flag for each match, on both
  profiles. A flag is unique by (profile, kind, match_key): a cleared one stays cleared while the match is the same.
  An open flag whose match is gone (the shop changed the detail) clears itself.
- While a flag is open, the level can't rise (lanyard._compute_level) and new sharing is paused (lanyard_sharing).
- A person decides: Clear, or Confirm, which either fails the related check or closes the profile (Not verified,
  Level 1 at most). Both need a note.

Called after a business save, an upload, a location or listing change, and on submit; lanyard_flags_backfill runs it
for every profile.
"""

import datetime
import hashlib
import hmac
import logging

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard, lanyard_ofac
from src.api.services.lanyard import LanyardError

logger = logging.getLogger(__name__)

Flag = src_models.LanyardRiskFlag

KIND_EIN = "duplicate_ein"
KIND_DOCUMENT = "duplicate_document"
KIND_PHOTO = "duplicate_photo"
KIND_PHONE = "duplicate_phone"
KIND_PLACE = "duplicate_place"
KIND_ADDRESS = "duplicate_address"
KIND_SANCTIONS = "sanctions_possible"
# CR-11: a website the shop gave as its own doesn't show the business's name (lanyard_channels).
KIND_CHANNEL = "channel_mismatch"
KINDS = [KIND_EIN, KIND_DOCUMENT, KIND_PHOTO, KIND_PHONE, KIND_PLACE, KIND_ADDRESS, KIND_SANCTIONS, KIND_CHANNEL]

KIND_LABELS = {
    KIND_EIN: "Same EIN as another account",
    KIND_DOCUMENT: "Same certificate or permit file as another account",
    KIND_PHOTO: "Same shop photo as another account",
    KIND_PHONE: "Same phone number as another account",
    KIND_PLACE: "Same Google listing as another account",
    KIND_ADDRESS: "Same address as another account",
    KIND_SANCTIONS: "Possible sanctions match",
    KIND_CHANNEL: "Website doesn't show the business's name",
}

ACTION_CLEAR = "clear"
ACTION_CONFIRM = "confirm"

EVENT_FLAG_OPENED = "flag_opened"
EVENT_FLAG_DECIDED = "flag_decided"
EVENT_FLAG_CLEARED_BY_CHANGE = "flag_cleared_by_change"

ERROR_SHARING_PAUSED = "sharing_paused"
SHARING_PAUSED_MESSAGE = (
    "We're checking something on your Lanyard, so new sharing is paused for now. You can still ask for access without "
    "sharing it."
)


def ein_hash(digits: str) -> str | None:
    """HMAC-SHA256 of the 9 digits, keyed from LANYARD_FERNET_KEY (no new secret). Same as migration 0284."""
    key = getattr(settings, "LANYARD_FERNET_KEY", "")
    if not key or not digits:
        return None
    key = key.encode() if isinstance(key, str) else key
    hmac_key = hashlib.sha256(b"lanyard-ein-hash:" + key).digest()
    return hmac.new(hmac_key, digits.encode(), hashlib.sha256).hexdigest()


def _phone_key(value: str | None) -> str:
    digits = lanyard._phone_digits(value)
    return digits[-10:] if len(digits) >= 10 else ""


def _short(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:24]


# ---------------------------------------------------------------------------------------------------------------------
# Finding matches


def _other_profiles(profile: src_models.LanyardProfile):
    return src_models.LanyardProfile.objects.exclude(id=profile.id).exclude(company_id=profile.company_id)


def _matches(profile: src_models.LanyardProfile) -> list[dict]:
    """Every match with another profile: [{kind, related_id, value, details}]. `value` is what is shared (a hash, a
    phone, a place id); it makes the match_key, so the same match is never opened twice."""
    found: list[dict] = []
    others = _other_profiles(profile)

    if profile.ein_hash:
        for other_id in others.filter(ein_hash=profile.ein_hash).values_list("id", flat=True):
            found.append({"kind": KIND_EIN, "related_id": other_id, "value": profile.ein_hash, "details": {}})

    documents = list(
        profile.documents.exclude(sha256__isnull=True).exclude(sha256="").values("id", "type", "sha256", "location_id")
    )
    if documents:
        by_sha = {}
        for document in documents:
            by_sha.setdefault(document["sha256"], document)
        rows = (
            src_models.LanyardDocument.objects.filter(sha256__in=list(by_sha))
            .exclude(profile_id=profile.id)
            .exclude(profile__company_id=profile.company_id)
            .values("profile_id", "sha256", "type")
        )
        for row in rows:
            mine = by_sha[row["sha256"]]
            kind = KIND_PHOTO if mine["type"] in lanyard.PHOTO_TYPES else KIND_DOCUMENT
            found.append(
                {
                    "kind": kind,
                    "related_id": row["profile_id"],
                    "value": row["sha256"],
                    "details": {"document_id": mine["id"], "type": mine["type"], "location_id": mine["location_id"]},
                }
            )

    locations = lanyard.company_locations(profile.company_id)
    phones = {_phone_key(profile.company.phone): "Business phone"}
    for location in locations:
        phones.setdefault(_phone_key(location.phone), location.label or "Location phone")
    phones.pop("", None)
    if phones:
        other_company_ids = dict(others.values_list("company_id", "id"))
        rows = list(
            src_models.Company.objects.filter(id__in=list(other_company_ids)).exclude(phone__isnull=True)
            .values_list("id", "phone")
        )  # fmt: skip
        rows += list(
            src_models.CompanyLocation.objects.filter(company_id__in=list(other_company_ids))
            .exclude(phone__isnull=True)
            .values_list("company_id", "phone")
        )
        seen = set()
        for company_id, phone in rows:
            key = _phone_key(phone)
            if key in phones and (company_id, key) not in seen:
                seen.add((company_id, key))
                found.append(
                    {
                        "kind": KIND_PHONE,
                        "related_id": other_company_ids[company_id],
                        "value": key,
                        "details": {"phone_last4": key[-4:], "where": phones[key]},
                    }
                )

    primary = locations[0] if locations else None
    if primary is not None:
        other_locations = src_models.CompanyLocation.objects.filter(
            company_id__in=others.values_list("company_id", flat=True)
        )
        if primary.google_place_id:
            for company_id in other_locations.filter(google_place_id=primary.google_place_id).values_list(
                "company_id", flat=True
            ):
                related = others.filter(company_id=company_id).values_list("id", flat=True).first()
                found.append(
                    {
                        "kind": KIND_PLACE,
                        "related_id": related,
                        "value": primary.google_place_id,
                        "details": {"location_id": primary.id},
                    }
                )
        street = lanyard._street_key(primary.address1, primary.postal_code)
        if primary.address1 and primary.postal_code and street:
            for company_id, address1, postal_code in other_locations.filter(
                postal_code=primary.postal_code
            ).values_list("company_id", "address1", "postal_code"):
                if lanyard._street_key(address1, postal_code) == street:
                    related = others.filter(company_id=company_id).values_list("id", flat=True).first()
                    found.append(
                        {
                            "kind": KIND_ADDRESS,
                            "related_id": related,
                            "value": street,
                            "details": {"location_id": primary.id},
                        }
                    )

    for check in profile.checks.filter(
        check_key__in=[lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS], status=lanyard.CHECK_NEEDS_REVIEW
    ):
        hits = (check.evidence or {}).get("hits") or []
        if hits:
            names = sorted({hit.get("listed_name") or "" for hit in hits})
            found.append(
                {
                    "kind": KIND_SANCTIONS,
                    "related_id": None,
                    "value": "{}:{}".format(check.check_key, "|".join(names)),
                    "details": {"check_key": check.check_key, "hits": len(hits)},
                }
            )
    # CR-9, the weekly SDN list (lanyard_ofac_refresh): one flag per listed entry and shop name.
    for hit in lanyard_ofac.screen(profile):
        found.append(
            {
                "kind": KIND_SANCTIONS,
                "related_id": None,
                "value": "{}:{}:{}".format(lanyard_ofac.SOURCE, hit["uid"], lanyard_ofac.name_key(hit["name"])),
                "details": {"source": lanyard_ofac.SOURCE, **hit},
            }
        )
    # Stays open until our team clears it, or a new read finds the name (or the channel goes).
    for channel in profile.channels.all():
        if (channel.evidence or {}).get("name_mismatch"):
            found.append(
                {
                    "kind": KIND_CHANNEL,
                    "related_id": None,
                    "value": channel.url.lower().rstrip("/"),
                    "details": {"channel_id": channel.id, "url": channel.url},
                }
            )
    return found


def _match_key(kind: str, related_id: int | None, value: str) -> str:
    return "{}:{}".format(related_id or 0, _short("{}:{}".format(kind, value)))


def _open(profile_id: int, kind: str, related_id: int | None, value: str, details: dict, now) -> bool:
    flag, created = Flag.objects.get_or_create(
        profile_id=profile_id,
        kind=kind,
        match_key=_match_key(kind, related_id, value),
        defaults={"related_profile_id": related_id, "details": details, "opened_at": now},
    )
    return created


def refresh(profile: src_models.LanyardProfile) -> list[Flag]:
    """Opens a flag for each new match, on this profile and the other one; clears open flags whose match is gone.
    Returns the flags opened now (on this profile)."""
    try:
        return _refresh(profile)
    except Exception:
        # A flag check must never break the shop's save.
        logger.exception("Lanyard flags refresh failed for profile %s", profile.id)
        return []


def _refresh(profile: src_models.LanyardProfile) -> list[Flag]:
    now = timezone.now()
    matches = _matches(profile)
    opened_ids = []
    live_keys = set()
    touched = set()
    with transaction.atomic():
        for match in matches:
            key = _match_key(match["kind"], match["related_id"], match["value"])
            live_keys.add((match["kind"], key))
            if _open(profile.id, match["kind"], match["related_id"], match["value"], match["details"], now):
                opened_ids.append(key)
            if match["related_id"]:
                if _open(match["related_id"], match["kind"], profile.id, match["value"], {}, now):
                    touched.add(match["related_id"])
        # The shop changed the detail: its open flag (and the other side's) closes by itself.
        for flag in profile.risk_flags.filter(status=Flag.STATUS_OPEN):
            if (flag.kind, flag.match_key) not in live_keys:
                _auto_clear(flag, now)
                if flag.related_profile_id:
                    for other in Flag.objects.filter(
                        profile_id=flag.related_profile_id,
                        kind=flag.kind,
                        related_profile_id=profile.id,
                        status=Flag.STATUS_OPEN,
                    ):
                        _auto_clear(other, now)
                        touched.add(other.profile_id)
        opened = list(profile.risk_flags.filter(match_key__in=opened_ids, status=Flag.STATUS_OPEN))
        for flag in opened:
            lanyard.log_event(profile, None, EVENT_FLAG_OPENED, flag_id=flag.id, kind=flag.kind)
    if opened or touched:
        lanyard.compute_level(profile, None)
        for other in src_models.LanyardProfile.objects.filter(id__in=touched):
            lanyard.compute_level(other, None)
    return opened


def _auto_clear(flag: Flag, now: datetime.datetime) -> None:
    flag.status = Flag.STATUS_CLEARED
    flag.decided_at = now
    flag.note_internal = ((flag.note_internal or "") + "\nThe match is gone (the detail changed).").strip()
    flag.save(update_fields=["status", "decided_at", "note_internal"])
    lanyard.log_event(flag.profile, None, EVENT_FLAG_CLEARED_BY_CHANGE, flag_id=flag.id, kind=flag.kind)


# ---------------------------------------------------------------------------------------------------------------------
# What others see


def has_open(profile: src_models.LanyardProfile | None) -> bool:
    return bool(profile) and profile.risk_flags.filter(status=Flag.STATUS_OPEN).exists()


def require_no_open_flag(profile: src_models.LanyardProfile | None) -> None:
    """New sharing is paused while a flag is open (existing shares stay)."""
    if has_open(profile):
        raise LanyardError(SHARING_PAUSED_MESSAGE, ERROR_SHARING_PAUSED, 409, field="share")


def level_effect(profile: src_models.LanyardProfile) -> tuple[bool, bool]:
    """(open, closed): an open flag holds the level where it is; a confirmed flag that closed the profile keeps it Not
    verified at Level 1 at most."""
    rows = list(profile.risk_flags.exclude(status=Flag.STATUS_CLEARED).values_list("status", "outcome"))
    is_open = any(status == Flag.STATUS_OPEN for status, _ in rows)
    closed = any(status == Flag.STATUS_CONFIRMED and outcome == Flag.OUTCOME_CLOSE for status, outcome in rows)
    return is_open, closed


# ---------------------------------------------------------------------------------------------------------------------
# Staff


# The check a confirmed flag fails, and where (the primary location for location checks).
_RELATED_CHECK = {
    KIND_EIN: (lanyard.CHECK_EIN, False),
    KIND_DOCUMENT: (lanyard.CHECK_RESALE_PERMIT, True),
    KIND_PHOTO: (lanyard.CHECK_PHOTOS, True),
    KIND_PHONE: (lanyard.CHECK_PHONE_LINE, False),
    KIND_PLACE: (lanyard.CHECK_GOOGLE_LISTING, True),
    KIND_ADDRESS: (lanyard.CHECK_ADDRESS, True),
    KIND_SANCTIONS: (lanyard.CHECK_SANCTIONS, False),
    KIND_CHANNEL: (lanyard.CHECK_ONLINE_CHANNEL, False),
}


def staff_flags(profile: src_models.LanyardProfile) -> list[dict]:
    rows = profile.risk_flags.select_related("related_profile__company", "decided_by").order_by("-opened_at", "-id")
    out = []
    for flag in rows:
        related = flag.related_profile
        check_key, _ = _RELATED_CHECK[flag.kind] if flag.kind in _RELATED_CHECK else (None, False)
        if flag.kind == KIND_SANCTIONS:
            check_key = (flag.details or {}).get("check_key") or check_key
        out.append(
            {
                "id": flag.id,
                "kind": flag.kind,
                "label": KIND_LABELS.get(flag.kind, flag.kind),
                "status": flag.status,
                "outcome": flag.outcome,
                "details": flag.details or {},
                "related": (
                    {
                        "profile_id": related.id,
                        "company_id": related.company_id,
                        "company_name": related.company.name,
                        "status": related.status,
                        "level": related.level,
                    }
                    if related
                    else None
                ),
                "check_key": check_key,
                "opened_at": lanyard._iso(flag.opened_at),
                "decided_at": lanyard._iso(flag.decided_at) if flag.decided_at else None,
                "decided_by": (flag.decided_by.get_full_name() or flag.decided_by.email) if flag.decided_by else None,
                "note_internal": flag.note_internal,
            }
        )
    return out


def decide(profile_id: int, flag_id: int, staff: auth_models.User, data: dict) -> None:
    """Clear, or Confirm (outcome fail_check: the related check fails with note_to_shop; close: Not verified, Level 1
    at most). A note for staff is always required."""
    action = data["action"]
    note = (data.get("note") or "").strip()
    if not note:
        raise LanyardError("Add a note for the team", lanyard.ERROR_INVALID_FIELD, 400, field="note")
    outcome = data.get("outcome")
    note_to_shop = (data.get("note_to_shop") or "").strip() or None
    if action == ACTION_CONFIRM and outcome not in (Flag.OUTCOME_FAIL_CHECK, Flag.OUTCOME_CLOSE):
        raise LanyardError("Pick what confirming does", lanyard.ERROR_INVALID_FIELD, 400, field="outcome")
    if action == ACTION_CONFIRM and outcome == Flag.OUTCOME_FAIL_CHECK and not note_to_shop:
        raise LanyardError(
            "Say what the shop should fix: it sees this (never mention the other account)",
            lanyard.ERROR_INVALID_FIELD,
            400,
            field="note_to_shop",
        )
    now = timezone.now()
    with transaction.atomic():
        profile = src_models.LanyardProfile.objects.select_for_update().get(id=profile_id)
        flag = profile.risk_flags.filter(id=flag_id).first()
        if flag is None:
            raise LanyardError("Flag not found", lanyard.ERROR_NOT_FOUND, 404)
        if flag.status != Flag.STATUS_OPEN:
            raise LanyardError("This flag is already decided", lanyard.ERROR_INVALID_FIELD, 409, field="status")
        flag.status = Flag.STATUS_CLEARED if action == ACTION_CLEAR else Flag.STATUS_CONFIRMED
        flag.outcome = outcome if action == ACTION_CONFIRM else None
        flag.decided_by = staff
        flag.decided_at = now
        flag.note_internal = note
        flag.save(update_fields=["status", "outcome", "decided_by", "decided_at", "note_internal"])
        failed_check_id = None
        if action == ACTION_CONFIRM and outcome == Flag.OUTCOME_FAIL_CHECK:
            failed_check_id = _fail_related_check(profile, flag, staff, note_to_shop, now)
        lanyard.log_event(
            profile,
            staff,
            EVENT_FLAG_DECIDED,
            flag_id=flag.id,
            kind=flag.kind,
            status=flag.status,
            outcome=flag.outcome,
            note_internal=note,
            failed_check_id=failed_check_id,
        )
        if action == ACTION_CONFIRM and outcome == Flag.OUTCOME_CLOSE:
            profile.status = src_models.LanyardProfile.STATUS_NOT_VERIFIED
            profile.save(update_fields=["status", "updated_at"])
        lanyard.compute_level(profile, staff)
        if failed_check_id:
            context = {"check_key": _RELATED_CHECK[flag.kind][0], "reason": note_to_shop}
            profile_pk = profile.id
            transaction.on_commit(
                lambda: lanyard._email_shop_in_background(profile_pk, lanyard.SHOP_EMAIL_CHECK_FAILED, context)
            )


def _fail_related_check(
    profile: src_models.LanyardProfile, flag: Flag, staff: auth_models.User, note_to_shop: str, now
) -> int | None:
    check_key, on_location = _RELATED_CHECK.get(flag.kind, (None, False))
    if flag.kind == KIND_SANCTIONS:
        check_key = (flag.details or {}).get("check_key") or check_key
    if not check_key:
        return None
    location_id = None
    if on_location:
        location_id = (flag.details or {}).get("location_id")
        if location_id is None:
            primary = lanyard.primary_location(profile.company_id)
            location_id = primary.id if primary else None
    check = profile.checks.filter(check_key=check_key, location_id=location_id).first()
    if check is None:
        return None
    check.status = lanyard.CHECK_FAILED
    check.checked_by = staff
    check.checked_at = now
    check.changed_at = None
    check.note_to_shop = note_to_shop
    check.save()
    return check.id


def open_count() -> int:
    return Flag.objects.filter(status=Flag.STATUS_OPEN).values("profile_id").distinct().count()
