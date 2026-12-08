"""
Lanyard levels review, Part 0: the level ladder. What each level means, what it gets a shop, the checks behind it and
what lowers it, in one place for the shop's Overview (``ladder``), the brand view (lanyard_sharing.brand_view) and the
public "What the levels mean" page (``public_levels``). The rules themselves live in lanyard.compute_level; this only
describes them. Never holds evidence or internal notes.
"""

import datetime

from django.conf import settings

from src import models as src_models
from src.api.services import lanyard, lanyard_trade

LEVEL_REGISTERED = 1
LEVEL_VERIFIED_BUSINESS = 2
LEVEL_VERIFIED_TRADE = 3
LEVEL_FULLY_VERIFIED = 4

# Copy for the ladder. "unlocks" is said to the shop; brands read "meaning" (levels review CR-10).
LEVELS = [
    {
        "level": LEVEL_REGISTERED,
        "name": "Registered",
        "meaning": "A real account submitted complete business details and confirmed it can act for the business.",
        "unlocks": "Save your profile and see what's missing.",
    },
    {
        "level": LEVEL_VERIFIED_BUSINESS,
        "name": "Verified business",
        "meaning": "A registered business at a real shop, with a valid resale certificate, checked by us.",
        "unlocks": "Apply to any brand in one click.",
    },
    {
        "level": LEVEL_VERIFIED_TRADE,
        "name": "Verified trade",
        "meaning": "A verified business that buys parts regularly.",
        "unlocks": "Brands see that you buy parts regularly, and how we know.",
    },
    {
        "level": LEVEL_FULLY_VERIFIED,
        "name": "Fully verified",
        "meaning": "Verified trade for {} days in a row, with its owners and online reputation checked.".format(
            lanyard.LEVEL4_DAYS
        ),
        "unlocks": "Apply for net terms through Lanyard (coming later).",
    },
]
KEY_SUBMITTED = "submitted"
KEY_DAYS_AT_LEVEL3 = "days_at_level3"
EXTRA_LABELS = {
    KEY_SUBMITTED: "Complete details submitted by an Owner or Admin",
    KEY_DAYS_AT_LEVEL3: "{} days in a row at Verified trade".format(lanyard.LEVEL4_DAYS),
}
STATE_DONE = "done"
STATE_NEXT = "next"
STATE_LOCKED = "locked"


def drops() -> list[dict]:
    """What lowers a level, and what happens then (the data flow's grace periods), in the shop's words."""
    return [
        {
            "what": "You change a checked detail (address, legal name, EIN, main listing)",
            "then": "Your level holds for {} days while we check it again.".format(lanyard.LEVEL_HOLD_DAYS),
        },
        {"what": "A certificate or permit expires", "then": "Your level drops on the expiry date."},
        {"what": "We fail a check", "then": "Your level drops at once; we tell you why and how to fix it."},
        {
            "what": "No parts order for {} days".format(lanyard_trade.CURRENT_DAYS),
            "then": "Verified trade drops back to Verified business.",
        },
        {
            "what": "Nobody left who can act for the business",
            "then": "Your level holds for {} days, then drops below Level 1 until an Owner or Admin is back.".format(
                lanyard.LEVEL_HOLD_DAYS
            ),
        },
    ]


def level_keys(level: int, lists: dict | None = None) -> list[str]:
    """The check keys each level adds (location checks are on the main location). `lists` is lanyard.level_lists for
    one business; without it, lanyard.fixed_lists()."""
    if lists is None:
        lists = lanyard.fixed_lists()
    return {
        LEVEL_REGISTERED: lanyard.LEVEL1_BUSINESS_CHECKS,
        LEVEL_VERIFIED_BUSINESS: lists[2][0] + lists[2][1],
        LEVEL_VERIFIED_TRADE: [lanyard.CHECK_TRADE],
        LEVEL_FULLY_VERIFIED: lists[4][0] + lists[4][1],
    }[level]


def public_levels() -> dict:
    """The "What the levels mean" page: every level, the checks behind it and what lowers it (no sign-in)."""
    levels = []
    for item in LEVELS:
        labels = [lanyard.CHECK_LABELS.get(key, key) for key in level_keys(item["level"])]
        if item["level"] == LEVEL_REGISTERED:
            labels.insert(0, EXTRA_LABELS[KEY_SUBMITTED])
        if item["level"] == LEVEL_FULLY_VERIFIED:
            labels.append(EXTRA_LABELS[KEY_DAYS_AT_LEVEL3])
        levels.append({**item, "checks": labels})
    return {"levels": levels, "drops": drops(), "what_we_check": what_we_check()}


def what_we_check() -> list[dict]:
    """The "What we check" page (levels review CR-3): each level's checks, where the answer comes from, and how often
    we look again on our own (a change by the shop always sends a check back)."""
    from src.api.services import lanyard_alerts, lanyard_sources  # both import lanyard

    out = []
    for item in LEVELS:
        checks = [
            {
                "key": key,
                "label": lanyard.CHECK_LABELS.get(key, key),
                "source": lanyard_sources.public_source(key),
                "recheck_days": _recheck_days(key, lanyard_alerts.RECHECK_DAYS),
            }
            for key in level_keys(item["level"])
        ]
        out.append({"level": item["level"], "name": item["name"], "checks": checks})
    return out


def _recheck_days(key: str, recheck_days: dict) -> int | None:
    """How often we look again on our own, for the public page."""
    if key == lanyard.CHECK_TRADE:
        return 1  # refresh_lanyard_levels reads the trade proof every day
    if key == lanyard.CHECK_SANCTIONS:
        return 7  # the weekly SDN screening (lanyard_ofac_refresh); Cobalt's own search runs less often
    if key == lanyard.CHECK_REPUTATION:
        return settings.LANYARD_REPUTATION_DAYS
    return recheck_days.get(key)


def _row(check: src_models.LanyardCheck | None, key: str, where: str | None, submitted_at, profile=None) -> dict:
    from src.api.services import lanyard_sources  # imports lanyard

    status = check.status if check else None
    return {
        "key": key,
        "label": lanyard.CHECK_LABELS.get(key, EXTRA_LABELS.get(key, key)),
        "where": where,
        "status": status,
        "ok": lanyard.satisfied(key, status),
        "checked_at": lanyard._iso(check.checked_at) if check and check.checked_at else None,
        "note": check.note_to_shop if check else None,
        "changed": bool(check and check.changed_at and submitted_at and check.changed_at >= submitted_at),
        # Where the answer came from and what it found (levels review CR-3); never the evidence.
        "source_label": lanyard_sources.source_label(profile, check) if check and profile else None,
        "result_summary": lanyard_sources.result_summary(check) if check else None,
        "verified_by_team": lanyard_sources.verified_by_team(check) if check else False,
    }


def _state(level: int, current: int) -> str:
    if level <= current:
        return STATE_DONE
    return STATE_NEXT if level == current + 1 else STATE_LOCKED


def ladder(profile: src_models.LanyardProfile, checks: list) -> list[dict]:
    """The four levels for the shop: done / next / locked, each with its checks (status, date, note to the shop) and
    how many are done. A level holding while we look again carries hold_until."""
    current = profile.level if profile.submitted_at else 0
    primary = lanyard.primary_location(profile.company_id)
    where = (primary.label or primary.city or "Main location") if primary else None
    by_key = {(check.location_id, check.check_key): check for check in checks}
    location_keys = set(lanyard.LEVEL2_LOCATION_CHECKS + lanyard.LEVEL4_LOCATION_CHECKS)
    lists = lanyard.level_lists(profile, primary)
    out = []
    for item in LEVELS:
        number = item["level"]
        rows = []
        if number == LEVEL_REGISTERED:
            rows.append(
                {
                    "key": KEY_SUBMITTED,
                    "label": EXTRA_LABELS[KEY_SUBMITTED],
                    "where": None,
                    "status": lanyard.CHECK_PASSED if profile.submitted_at else None,
                    "ok": profile.submitted_at is not None,
                    "checked_at": lanyard._iso(profile.submitted_at) if profile.submitted_at else None,
                    "note": None,
                    "changed": False,
                    "source_label": None,
                    "result_summary": None,
                    "verified_by_team": False,
                }
            )
        for key in level_keys(number, lists):
            if key in location_keys:
                check = by_key.get((primary.id, key)) if primary else None
                rows.append(_row(check, key, where, profile.submitted_at, profile))
            else:
                rows.append(_row(by_key.get((None, key)), key, None, profile.submitted_at, profile))
        entry = {**item, "state": _state(number, current), "hold_until": None}
        if number == LEVEL_VERIFIED_BUSINESS and profile.level_hold_until:
            entry["hold_until"] = lanyard._iso(profile.level_hold_until)
        if number == LEVEL_VERIFIED_TRADE:
            trade = by_key.get((None, lanyard.CHECK_TRADE))
            proof = (trade.evidence or {}) if trade else {}
            entry["trade"] = {
                "proof": proof.get("proof"),
                "last_order_on": proof.get("last_order_on"),
                "current_until": proof.get("current_until"),
                "current_days": lanyard_trade.CURRENT_DAYS,
            }
        if number == LEVEL_FULLY_VERIFIED:
            days = lanyard.level4_days(profile)
            rows.append(
                {
                    "key": KEY_DAYS_AT_LEVEL3,
                    "label": EXTRA_LABELS[KEY_DAYS_AT_LEVEL3],
                    "where": None,
                    "status": lanyard.CHECK_PASSED if days >= lanyard.LEVEL4_DAYS else lanyard.CHECK_PENDING,
                    "ok": days >= lanyard.LEVEL4_DAYS,
                    "checked_at": None,
                    "note": None,
                    "changed": False,
                    "source_label": None,
                    "result_summary": None,
                    "verified_by_team": False,
                    "days": days,
                    "days_needed": lanyard.LEVEL4_DAYS,
                }
            )
            if profile.level4_hold_until:
                entry["hold_until"] = lanyard._iso(profile.level4_hold_until)
            entry["level3_since"] = lanyard._iso(profile.level3_since) if profile.level3_since else None
            if profile.level3_since:
                earliest = profile.level3_since + datetime.timedelta(days=lanyard.LEVEL4_DAYS)
                entry["earliest_on"] = earliest.date().isoformat()
        entry["checks"] = rows
        entry["done"] = sum(1 for row in rows if row["ok"])
        entry["total"] = len(rows)
        out.append(entry)
    return out
