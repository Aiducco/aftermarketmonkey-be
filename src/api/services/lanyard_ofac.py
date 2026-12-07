"""Weekly sanctions screening against the free Treasury SDN list (CR-9).

lanyard_ofac_refresh downloads the SDN list (primary names) and its alias list into lanyard_sanctions_entries, then
refreshes every submitted shop's flags. lanyard_flags._matches asks `screen` for each shop's names: the legal and
trade names, the DBA names, the registry's officers and the declared owners and officers. A name matches when its
words, ignoring order, punctuation and company suffixes, are the same as a listed name's ("DOE, John" is "John Doe").
A match opens a sanctions_possible flag for a person to clear or confirm; the shop is never told. Cobalt's OFAC search
still runs on submit and on its own re-check.
"""

import csv
import datetime
import io
import re

from django.db import transaction
from django.utils import timezone

from src import models as src_models

SOURCE = "ofac_sdn"

# Dropped before matching, so "Acme Tire LLC" and "ACME TIRE, L.L.C." are the same name.
_SUFFIXES = {
    "llc", "inc", "incorporated", "corp", "corporation", "co", "company", "ltd", "limited", "lp", "llp", "pllc", "pc",
    "sa", "sarl", "gmbh", "ag", "bv", "plc", "the", "dba",
}  # fmt: skip
_NULL = "-0-"


def name_key(name: str | None) -> str:
    text = re.sub(r"\b([a-z])\.(?=[a-z]\.)", r"\1", (name or "").lower())  # l.l.c. -> llc
    text = text.replace(".", "")
    words = [word for word in re.sub(r"[^a-z0-9 ]", " ", text).split() if word not in _SUFFIXES]
    key = " ".join(sorted(words))
    # One short word ("CIMEX" is fine, "AUTO" is not) matches too much to be worth a flag.
    if len(words) < 2 and len(key) < 5:
        return ""
    return key


def _cell(value: str | None) -> str | None:
    value = (value or "").strip()
    return None if not value or value == _NULL else value


def load(sdn_csv: str, alt_csv: str, now: datetime.datetime | None = None) -> int:
    """Replaces the stored list with these two files (the SDN and ALT CSVs, no header row). Returns the rows kept."""
    now = now or timezone.now()
    rows: list[src_models.LanyardSanctionsEntry] = []
    primary: dict[int, tuple[str | None, str | None]] = {}
    for cells in csv.reader(io.StringIO(sdn_csv)):
        if len(cells) < 4 or not cells[0].strip().isdigit():
            continue
        uid, name = int(cells[0]), _cell(cells[1])
        sdn_type, programs = _cell(cells[2]), _cell(cells[3])
        primary[uid] = (sdn_type, programs)
        key = name_key(name)
        if name and key:
            rows.append(
                src_models.LanyardSanctionsEntry(
                    uid=uid, name=name[:512], name_key=key[:512], sdn_type=sdn_type, programs=programs, loaded_at=now
                )
            )
    for cells in csv.reader(io.StringIO(alt_csv)):
        if len(cells) < 4 or not cells[0].strip().isdigit():
            continue
        uid, name = int(cells[0]), _cell(cells[3])
        key = name_key(name)
        if not name or not key or uid not in primary:
            continue
        sdn_type, programs = primary[uid]
        rows.append(
            src_models.LanyardSanctionsEntry(
                uid=uid,
                name=name[:512],
                name_key=key[:512],
                sdn_type=sdn_type,
                programs=programs,
                is_alias=True,
                loaded_at=now,
            )
        )
    if not primary:
        raise ValueError("The SDN file had no entries; keeping the list we have")
    with transaction.atomic():
        src_models.LanyardSanctionsEntry.objects.all().delete()
        src_models.LanyardSanctionsEntry.objects.bulk_create(rows, batch_size=2000)
    return len(rows)


def shop_names(profile: src_models.LanyardProfile) -> list[tuple[str, str]]:
    """(name, whose) for every name we screen: the business's and its people's."""
    names: list[tuple[str, str]] = []
    for name in [profile.legal_name, profile.company.name, *(profile.dba_names or [])]:
        if name:
            names.append((name, "business"))
    snapshot = profile.registry_snapshots.order_by("-fetched_at", "-id").first()
    for row in (snapshot.officers if snapshot else None) or []:
        if row.get("name"):
            names.append((row["name"], "registry officer"))
    for person in profile.people.all():
        if person.full_name:
            names.append((person.full_name, "declared owner" if person.is_owner else "declared officer"))
    return names


def screen(profile: src_models.LanyardProfile) -> list[dict]:
    """[{name, whose, listed_name, uid, sdn_type, programs, is_alias}] for each shop name on the stored list."""
    by_key: dict[str, tuple[str, str]] = {}
    for name, whose in shop_names(profile):
        key = name_key(name)
        if key:
            by_key.setdefault(key, (name, whose))
    if not by_key:
        return []
    hits = []
    seen = set()
    for entry in src_models.LanyardSanctionsEntry.objects.filter(name_key__in=list(by_key)).order_by("is_alias", "id"):
        if (entry.uid, entry.name_key) in seen:
            continue
        seen.add((entry.uid, entry.name_key))
        name, whose = by_key[entry.name_key]
        hits.append(
            {
                "name": name,
                "whose": whose,
                "listed_name": entry.name,
                "uid": entry.uid,
                "sdn_type": entry.sdn_type,
                "programs": entry.programs,
                "is_alias": entry.is_alias,
            }
        )
    return hits
