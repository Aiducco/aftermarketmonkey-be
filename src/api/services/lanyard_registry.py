"""CR-9: what the state registry said about the business, kept as snapshots.

Every registration answer with a record (on submit and on the scheduled re-check) is recorded here. A new row is
written when something differs from the last one (state, entity number, status, formation date, officers or agent);
otherwise the last row's fetched_at moves. The shop and brands see the business age from the formation date; staff see
the whole snapshot. On a re-check, a different entity number or a different set of officers sends the registration
check back to a person (lanyard_alerts), even when the business is still active under its name.
"""

import datetime
import re

from django.utils import timezone

from src import models as src_models

_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y", "%Y/%m/%d")


def parse_date(raw: str | None) -> datetime.date | None:
    """A registry date in any of the shapes we've seen (ISO, with or without a time, or US style)."""
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", raw.strip()) else raw.strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _officer_key(name: str | None) -> str:
    return " ".join(sorted(re.sub(r"[^a-z0-9 ]", " ", (name or "").lower()).split()))


def officer_keys(officers: list[dict] | None) -> list[str]:
    return sorted({_officer_key(row.get("name")) for row in officers or [] if _officer_key(row.get("name"))})


def _values(evidence: dict, source_label: str | None) -> dict | None:
    record = (evidence or {}).get("record") or {}
    if not evidence or not evidence.get("found") or not record:
        return None
    return {
        "state": (record.get("state") or "").upper() or None,
        "entity_number": record.get("sos_id") or None,
        "status": record.get("status") or None,
        "formation_date": parse_date(record.get("filing_date")),
        "officers": [
            {"name": row.get("name"), "title": row.get("title")}
            for row in record.get("officers") or []
            if row.get("name")
        ],
        "registered_agent": record.get("agent_name") or None,
        "source_label": source_label,
        "record": record,
    }


_COMPARED = ("state", "entity_number", "status", "formation_date", "registered_agent")


def latest(profile: src_models.LanyardProfile) -> src_models.LanyardRegistrySnapshot | None:
    return profile.registry_snapshots.order_by("-fetched_at", "-id").first()


def changes(old: src_models.LanyardRegistrySnapshot | None, values: dict) -> list[str]:
    """What a re-check must send back to a person: a new entity number or a different set of officers. A first
    snapshot has nothing to compare with."""
    if old is None:
        return []
    found = []
    if (old.entity_number or None) != (values.get("entity_number") or None) and old.entity_number:
        found.append("entity_number")
    if officer_keys(old.officers) != officer_keys(values.get("officers")) and (old.officers or values.get("officers")):
        found.append("officers")
    return found


def record(
    profile: src_models.LanyardProfile,
    evidence: dict,
    source_label: str | None,
    now: datetime.datetime | None = None,
) -> tuple[src_models.LanyardRegistrySnapshot | None, list[str]]:
    """Records one registration answer. Returns the snapshot (None when the answer had no record) and the changes
    that matter (see `changes`)."""
    values = _values(evidence, source_label)
    if values is None:
        return None, []
    now = now or timezone.now()
    old = latest(profile)
    found = changes(old, values)
    same = old is not None and all(getattr(old, key) == values[key] for key in _COMPARED)
    if same and officer_keys(old.officers) == officer_keys(values["officers"]):
        old.fetched_at = now
        old.save(update_fields=["fetched_at"])
        return old, found
    snapshot = src_models.LanyardRegistrySnapshot.objects.create(profile=profile, fetched_at=now, **values)
    return snapshot, found


def business_age(profile: src_models.LanyardProfile, today: datetime.date | None = None) -> dict | None:
    """{formed_on, years, state, source_label} from the latest snapshot with a formation date, for the shop and
    brands. None until a registry answer gave one."""
    snapshot = profile.registry_snapshots.filter(formation_date__isnull=False).order_by("-fetched_at", "-id").first()
    if snapshot is None:
        return None
    today = today or timezone.now().date()
    formed = snapshot.formation_date
    years = today.year - formed.year - ((today.month, today.day) < (formed.month, formed.day))
    return {
        "formed_on": formed.isoformat(),
        "years": max(0, years),
        "state": snapshot.state,
        "source_label": snapshot.source_label,
        "fetched_at": snapshot.fetched_at.isoformat(),
    }


def staff_payload(profile: src_models.LanyardProfile) -> dict | None:
    """The latest snapshot for the case page, with how many earlier ones there are."""
    snapshot = latest(profile)
    if snapshot is None:
        return None
    return {
        "state": snapshot.state,
        "entity_number": snapshot.entity_number,
        "status": snapshot.status,
        "formation_date": snapshot.formation_date.isoformat() if snapshot.formation_date else None,
        "officers": snapshot.officers,
        "registered_agent": snapshot.registered_agent,
        "source_label": snapshot.source_label,
        "fetched_at": snapshot.fetched_at.isoformat(),
        "earlier": profile.registry_snapshots.exclude(id=snapshot.id).count(),
    }
