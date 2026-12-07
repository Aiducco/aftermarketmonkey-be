"""Lanyard step 6.5c, the online reputation check (a Level 4 check).

Claude with web search writes a report (claude_reputation): a summary, findings by category with a severity and their
sources, and a suggestion (clear / look closer). The AI suggests and a person decides, so after a run the check is
Needs review, with one exception: a re-run that finds the same as a report a person already accepted (same suggestion
and the same categories at medium or high) keeps the accepted status and only refreshes the report.

Runs when a shop reaches Level 3 (lanyard_level4.ensure_checks), every LANYARD_REPUTATION_DAYS in lanyard_rechecks,
and when staff press Run again. Each run's tokens, searches and cost are kept in the check's evidence and in a
`reputation_run` event. Brands see only the check line; the shop sees only its status.
"""

import datetime
import json
import logging

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard, lanyard_channels, lanyard_facts
from src.integrations.services import claude_reputation

logger = logging.getLogger(__name__)

PROVIDER = "claude_web_search"
EVENT_RUN = "reputation_run"

OUTCOME_NEW = "new"
OUTCOME_SAME = "same"
OUTCOME_ERROR = "error"


def is_configured() -> bool:
    return claude_reputation.is_configured()


def business_facts(profile: src_models.LanyardProfile) -> dict:
    """What we tell the researcher about the shop: names, website, phone, main address, type and online channels."""
    company = profile.company
    primary = lanyard.primary_location(profile.company_id)
    address = None
    if primary is not None:
        address = ", ".join(
            part
            for part in (primary.address1, primary.city, " ".join(p for p in (primary.state, primary.postal_code) if p))
            if part
        )
    facts = lanyard_facts.payload(profile)
    return {
        "legal_name": profile.legal_name,
        "trade_name": company.name,
        "dba_names": list(profile.dba_names or []),
        "website": company.website,
        "phone": company.phone,
        "address": address,
        "business_type": (facts.get(lanyard_facts.KEY_BUSINESS_TYPE) or {}).get("value"),
        "channels": [channel["url"] for channel in lanyard_channels.payload(profile)],
    }


def fingerprint(report: dict | None) -> str:
    """What a person accepts: the suggestion and which categories need a look."""
    report = report or {}
    flagged = sorted(
        {
            finding.get("category")
            for finding in report.get("findings") or []
            if finding.get("severity") in ("medium", "high")
        }
    )
    return json.dumps([report.get("suggestion"), flagged])


def run(profile: src_models.LanyardProfile, actor: auth_models.User | None = None, reason: str = "manual") -> str:
    """Runs the report and writes the reputation check. Returns OUTCOME_NEW, OUTCOME_SAME or OUTCOME_ERROR."""
    business = business_facts(profile)
    now = timezone.now()
    try:
        result = claude_reputation.run(business)
    except claude_reputation.ReputationError as e:
        logger.warning("Lanyard reputation for profile %s failed: %s", profile.id, e)
        with transaction.atomic():
            check, created = src_models.LanyardCheck.objects.get_or_create(
                profile=profile,
                location=None,
                check_key=lanyard.CHECK_REPUTATION,
                defaults={"status": lanyard.CHECK_NEEDS_REVIEW, "provider": PROVIDER, "evidence": {}, "level": 4},
            )
            check.evidence = {**(check.evidence or {}), "last_error": str(e), "last_error_at": now.isoformat()}
            check.save(update_fields=["evidence"])
            lanyard.log_event(profile, actor, EVENT_RUN, reason=reason, outcome=OUTCOME_ERROR, error=str(e))
        return OUTCOME_ERROR
    evidence = {
        "report": result["report"],
        "pages": result["pages"],
        "model": result["model"],
        "usage": result["usage"],
        "cost_usd": result["cost_usd"],
        "run_at": now.isoformat(),
        "reason": reason,
        "fingerprint": fingerprint(result["report"]),
    }
    with transaction.atomic():
        current = (
            src_models.LanyardCheck.objects.select_for_update()
            .filter(profile=profile, location__isnull=True, check_key=lanyard.CHECK_REPUTATION)
            .first()
        )
        accepted_same = (
            current is not None
            and current.status in lanyard.CHECK_OK
            and (current.evidence or {}).get("fingerprint") == evidence["fingerprint"]
        )
        value = {
            "names": [n for n in (business["legal_name"], business["trade_name"]) if n],
            "website": business["website"],
        }
        if current is None:
            src_models.LanyardCheck.objects.create(
                profile=profile,
                location=None,
                check_key=lanyard.CHECK_REPUTATION,
                level=4,
                status=lanyard.CHECK_NEEDS_REVIEW,
                provider=PROVIDER,
                value_checked=value,
                evidence=evidence,
                checked_at=now,
            )
            outcome = OUTCOME_NEW
        elif accepted_same:
            current.evidence = {**evidence, "accepted": (current.evidence or {}).get("accepted")}
            current.checked_at = now
            current.last_rechecked_at = now
            current.save(update_fields=["evidence", "checked_at", "last_rechecked_at"])
            outcome = OUTCOME_SAME
        else:
            was_settled = current.status in lanyard.CHECK_OK or current.status in lanyard.CHECK_SETTLED_BAD
            current.status = lanyard.CHECK_NEEDS_REVIEW
            current.provider = PROVIDER
            current.value_checked = value
            current.evidence = evidence
            current.checked_at = now
            current.last_rechecked_at = now
            fields = ["status", "provider", "value_checked", "evidence", "checked_at", "last_rechecked_at"]
            if was_settled:  # back to a person: the staff queue shows it, a Level 4 shop is held 14 days
                current.changed_at = now
                current.note_to_shop = None
                fields += ["changed_at", "note_to_shop"]
            current.save(update_fields=fields)
            outcome = OUTCOME_NEW
        lanyard.log_event(
            profile,
            actor,
            EVENT_RUN,
            reason=reason,
            outcome=outcome,
            suggestion=result["report"].get("suggestion"),
            cost_usd=result["cost_usd"],
            web_search_requests=result["usage"]["web_search_requests"],
            input_tokens=result["usage"]["input_tokens"],
            output_tokens=result["usage"]["output_tokens"],
        )
    lanyard.compute_level(profile, actor)
    return outcome


def due(now: datetime.datetime | None = None) -> list[src_models.LanyardProfile]:
    """Level 3+ shops with no report yet, then shops whose settled report is older than LANYARD_REPUTATION_DAYS
    (oldest first). A report waiting for a person isn't run again."""
    now = now or timezone.now()
    cutoff = now - datetime.timedelta(days=settings.LANYARD_REPUTATION_DAYS)
    profiles = src_models.LanyardProfile.objects.filter(level__gte=3).select_related("company")
    missing = list(profiles.exclude(checks__check_key=lanyard.CHECK_REPUTATION, checks__location__isnull=True))
    old_checks = (
        src_models.LanyardCheck.objects.filter(
            check_key=lanyard.CHECK_REPUTATION,
            location__isnull=True,
            status__in=lanyard.CHECK_OK + lanyard.CHECK_SETTLED_BAD,
            checked_at__lt=cutoff,
            profile__level__gte=3,
        )
        .select_related("profile__company")
        .order_by("checked_at")
    )
    return missing + [check.profile for check in old_checks]


def staff_payload(profile: src_models.LanyardProfile) -> dict:
    """The latest report for the case page (None until one ran), the cost of every run and whether Run again works."""
    check = profile.checks.filter(check_key=lanyard.CHECK_REPUTATION, location__isnull=True).first()
    evidence = (check.evidence or {}) if check else {}
    runs = list(
        src_models.LanyardEvent.objects.filter(profile=profile, action=EVENT_RUN)
        .order_by("-at")
        .values("at", "details")[:10]
    )
    return {
        "check_id": check.id if check else None,
        "status": check.status if check else None,
        "report": evidence.get("report"),
        "pages": evidence.get("pages") or [],
        "run_at": evidence.get("run_at"),
        "model": evidence.get("model"),
        "usage": evidence.get("usage"),
        "cost_usd": evidence.get("cost_usd"),
        "last_error": evidence.get("last_error"),
        "runs": [
            {
                "at": row["at"].isoformat(),
                "outcome": row["details"].get("outcome"),
                "reason": row["details"].get("reason"),
                "cost_usd": row["details"].get("cost_usd"),
                "web_search_requests": row["details"].get("web_search_requests"),
            }
            for row in runs
        ],
        "can_run": is_configured(),
    }
