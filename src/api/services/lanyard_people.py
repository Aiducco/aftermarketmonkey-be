"""
Lanyard step 6.3, People: the owners (25% or more) and officers a shop declares, matched with the officers its state
registry lists and screened on sanctions as people. Optional until Level 4 (step 6.5); not part of any level yet.

Two profile checks:
- people_match: Passed when every declared officer is among the registry's officers. Anything else goes to a person:
  a name not found, no officers declared, or a registry answer with no officers (some states don't list them, and the
  Cobalt field names are not yet confirmed live), so an empty list never passes. Pending until the registry answers.
- people_sanctions: each person through Cobalt OFAC as an individual (lanyard.run_cobalt_checks). A hit goes to a
  person and the shop is never told what was hit. Re-checked every 30 days (lanyard_alerts).

After submit, a change to People marks these checks changed like any other detail. Brands see only people_match's
state (lanyard_sharing.brand_view), never the people.
"""

import re

from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard
from src.integrations.services import cobalt

LanyardError = lanyard.LanyardError

MIN_OWNER_PERCENT = 25
EVENT_PEOPLE_SAVED = "people_saved"
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_SUFFIXES = {"jr", "sr", "ii", "iii", "iv", "mr", "mrs", "ms", "dr"}


def _profile(company_id: int, user: auth_models.User) -> src_models.LanyardProfile:
    lanyard.require_editor(user, company_id)
    return lanyard.get_or_create_profile(company_id, user)


def _invalid(field: str, message: str) -> LanyardError:
    return LanyardError(message, lanyard.ERROR_INVALID_FIELD, 400, field=field)


def _clean(profile: src_models.LanyardProfile, data: dict, person: src_models.LanyardPerson | None) -> dict:
    """The person's fields from a full or partial body, checked against the rules (and the other owners' total)."""
    merged = {
        "full_name": person.full_name if person else None,
        "title": person.title if person else None,
        "is_owner": person.is_owner if person else False,
        "is_officer": person.is_officer if person else False,
        "ownership_percent": person.ownership_percent if person else None,
        "email": person.email if person else None,
    }
    merged.update({key: value for key, value in data.items() if key in merged})
    name = " ".join((merged["full_name"] or "").split())
    if len(name) < 3 or " " not in name:
        raise _invalid("full_name", "Enter their first and last name")
    title = " ".join((merged["title"] or "").split()) or None
    email = (merged["email"] or "").strip() or None
    if email and not _EMAIL.match(email):
        raise _invalid("email", "Enter a valid email or leave it empty")
    is_owner, is_officer = bool(merged["is_owner"]), bool(merged["is_officer"])
    if not is_owner and not is_officer:
        raise _invalid("is_owner", "Pick owner, officer or both")
    percent = merged["ownership_percent"] if is_owner else None
    if is_owner:
        if not isinstance(percent, int) or isinstance(percent, bool) or not MIN_OWNER_PERCENT <= percent <= 100:
            raise _invalid("ownership_percent", "Owners with {}% or more: enter 25 to 100".format(MIN_OWNER_PERCENT))
        others = profile.people.filter(is_owner=True).exclude(id=person.id if person else None)
        total = sum(row.ownership_percent or 0 for row in others) + percent
        if total > 100:
            raise _invalid("ownership_percent", "Owners add up to {}%; it can't pass 100%".format(total))
    return {
        "full_name": name[:128],
        "title": (title or "")[:64] or None,
        "is_owner": is_owner,
        "is_officer": is_officer,
        "ownership_percent": percent,
        "email": email,
    }


def _after_change(profile: src_models.LanyardProfile, user: auth_models.User, since) -> dict:
    lanyard.log_event(profile, user, EVENT_PEOPLE_SAVED, people=profile.people.count())
    if profile.submitted_at is not None and profile.status != src_models.LanyardProfile.STATUS_DRAFT:
        queue_checks(profile)
        lanyard._report_changes(profile, since, user)
    profile.refresh_from_db()
    return lanyard.profile_payload(profile, user)


@transaction.atomic
def add_person(company_id: int, user: auth_models.User, data: dict) -> dict:
    profile = _profile(company_id, user)
    since = timezone.now()
    if profile.people.count() >= 20:
        raise _invalid("full_name", "Up to 20 people")
    src_models.LanyardPerson.objects.create(profile=profile, **_clean(profile, data, None))
    return _after_change(profile, user, since)


@transaction.atomic
def update_person(company_id: int, user: auth_models.User, person_id: int, data: dict) -> dict:
    profile = _profile(company_id, user)
    since = timezone.now()
    person = profile.people.filter(id=person_id).first()
    if person is None:
        raise LanyardError("Person not found", lanyard.ERROR_NOT_FOUND, 404)
    for key, value in _clean(profile, data, person).items():
        setattr(person, key, value)
    person.save()
    return _after_change(profile, user, since)


@transaction.atomic
def remove_person(company_id: int, user: auth_models.User, person_id: int) -> dict:
    profile = _profile(company_id, user)
    since = timezone.now()
    deleted, _ = profile.people.filter(id=person_id).delete()
    if not deleted:
        raise LanyardError("Person not found", lanyard.ERROR_NOT_FOUND, 404)
    return _after_change(profile, user, since)


# ---------------------------------------------------------------------------------------------------------------------
# Checks


def _tokens(name: str | None) -> set[str]:
    words = re.sub(r"[^a-z ]", " ", (name or "").lower()).split()
    return {word for word in words if len(word) > 1 and word not in _SUFFIXES}


def same_person(declared: str, listed: str) -> bool:
    """The declared name's words (two or more, initials and suffixes ignored) are all in the listed name, or the other
    way round: "John A. Smith" matches "SMITH, JOHN"."""
    a, b = _tokens(declared), _tokens(listed)
    small, large = (a, b) if len(a) <= len(b) else (b, a)
    return len(small) >= 2 and small <= large


def queue_checks(profile: src_models.LanyardProfile) -> None:
    """On submit and after a change to People: the match runs now (it only reads the registry answer we have); the
    sanctions screening is queued for Cobalt when the names changed. Nothing is written while People is empty and
    never was (it is optional)."""
    people = list(profile.people.order_by("id"))
    existing = {
        check.check_key: check
        for check in profile.checks.filter(
            location__isnull=True, check_key__in=[lanyard.CHECK_PEOPLE_MATCH, lanyard.CHECK_PEOPLE_SANCTIONS]
        )
    }
    if not people:
        for key in (lanyard.CHECK_PEOPLE_MATCH, lanyard.CHECK_PEOPLE_SANCTIONS):
            if key in existing:
                lanyard._write_check(
                    profile, None, key, {"level": 4, "status": lanyard.CHECK_NOT_PROVIDED, "value_checked": {}}
                )
        return
    run_match(profile)
    names = sorted(person.full_name for person in people)
    current = existing.get(lanyard.CHECK_PEOPLE_SANCTIONS)
    if current is not None and (current.value_checked or {}).get("names") == names:
        return
    lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_PEOPLE_SANCTIONS,
        {
            "level": 4,
            "status": lanyard.CHECK_PENDING,
            "provider": lanyard.PROVIDER_MANUAL,
            "value_checked": {"names": names},
            "evidence": None,
            "checked_by": None,
            "checked_at": None,
            "note_to_shop": None,
        },
    )
    if cobalt.is_configured():
        profile_id = profile.id
        transaction.on_commit(lambda: _screen_in_background(profile_id))


def _screen_in_background(profile_id: int) -> None:
    if not lanyard.SEND_IN_THREAD:
        lanyard.run_cobalt_checks(profile_id, keys=(lanyard.CHECK_PEOPLE_SANCTIONS,))
        return
    import threading

    from django.db import close_old_connections

    def _run() -> None:
        close_old_connections()
        try:
            lanyard.run_cobalt_checks(profile_id, keys=(lanyard.CHECK_PEOPLE_SANCTIONS,))
        except Exception:
            lanyard.logger.exception("Lanyard people screening crashed for profile %s", profile_id)
        finally:
            close_old_connections()

    threading.Thread(target=_run, daemon=True).start()


def run_match(profile: src_models.LanyardProfile) -> None:
    """Writes people_match from the declared officers and the registry answer we have. A check a person settled stays
    settled while neither side changed."""
    people = list(profile.people.order_by("id"))
    if not people:
        return
    officers = [person for person in people if person.is_officer]
    value = {"officers": sorted([person.full_name, person.title or ""] for person in officers)}
    registration = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_BUSINESS_REGISTRATION).first()
    record = ((registration.evidence or {}).get("record") or None) if registration else None
    listed = (record or {}).get("officers") or []
    evidence = {
        "declared": [{"name": person.full_name, "title": person.title} for person in officers],
        "registry": listed,
        "registry_url": (record or {}).get("url"),
        "unmatched": [],
    }
    note_shop, note_internal = None, None
    if record is None:
        status = lanyard.CHECK_PENDING  # the registry hasn't answered yet; run_cobalt_checks calls us again
    elif not officers:
        status = lanyard.CHECK_NEEDS_REVIEW
        note_shop = "Add who runs the business (an officer, manager or member) so we can match it with the state."
    elif not listed:
        status = lanyard.CHECK_NEEDS_REVIEW
        note_internal = "The registry answer lists no officers: compare with the state's page."
    else:
        unmatched = [p.full_name for p in officers if not any(same_person(p.full_name, o["name"]) for o in listed)]
        evidence["unmatched"] = unmatched
        status = lanyard.CHECK_NEEDS_REVIEW if unmatched else lanyard.CHECK_PASSED
        if unmatched:
            note_shop = "We couldn't find {} among the officers the state lists; we'll take a look.".format(
                ", ".join(unmatched)
            )
    current = profile.checks.filter(location__isnull=True, check_key=lanyard.CHECK_PEOPLE_MATCH).first()
    if (
        current is not None
        and current.status in (lanyard.CHECK_VERIFIED, lanyard.CHECK_FAILED)
        and current.value_checked == value
        and (current.evidence or {}).get("registry") == listed
    ):
        return
    lanyard._write_check(
        profile,
        None,
        lanyard.CHECK_PEOPLE_MATCH,
        {
            "level": 4,
            "status": status,
            "provider": lanyard.PROVIDER_COBALT if record else lanyard.PROVIDER_MANUAL,
            "value_checked": value,
            "evidence": evidence,
            "checked_by": None,
            "checked_at": timezone.now() if record else None,
            "note_to_shop": note_shop,
            "note_internal": note_internal,
        },
    )
