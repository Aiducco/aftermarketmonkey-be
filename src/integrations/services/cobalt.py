"""Cobalt Intelligence for Lanyard's business checks: the state registry, the EIN with the IRS, and sanctions lists.

Returns plain facts; src/api/services/lanyard.py decides Passed or Needs review (an automatic answer never fails a
shop). Nothing runs without settings.COBALT_API_KEY (`is_configured()` is False and the checks stay with a person).
A search or IRS check still running comes back with its retry id, which costs nothing to poll later.
"""

import logging
import time

from src.integrations.clients.cobalt import client as cobalt_client

logger = logging.getLogger(__name__)

CobaltError = cobalt_client.CobaltError
is_configured = cobalt_client.is_configured

SEARCH_WAITING = "waiting"
SEARCH_DONE = "done"
SEARCH_FAILED = "failed"

TIN_MATCHED = "matched"
TIN_MISMATCH = "mismatch"
TIN_UNCLEAR = "unclear"
TIN_PENDING = "pending"

_TIN_RESULTS = {"TIN Matched": TIN_MATCHED, "Did Not Match": TIN_MISMATCH, "Pending": TIN_PENDING}
_MAX_POLL_SECONDS = 30


def _record(result: dict) -> dict:
    """The registry fields a reviewer reads (Cobalt returns many more)."""
    return {
        "name": result.get("title"),
        "status": result.get("normalizedStatus") or result.get("status"),
        "state": result.get("stateOfSosRegistration"),
        "state_of_formation": result.get("stateOfFormation"),
        "entity_type": result.get("entityType"),
        "sos_id": result.get("sosId"),
        "filing_date": result.get("filingDate"),
        "inactive_date": result.get("inactiveDate"),
        "agent_name": result.get("agentName"),
        "address": ", ".join(
            part
            for part in (
                result.get("physicalAddressStreet"),
                result.get("physicalAddressCity"),
                result.get("physicalAddressState"),
                result.get("physicalAddressZip"),
            )
            if part
        )
        or None,
        "confidence": result.get("confidenceLevel"),
        "url": result.get("url"),
        "officers": _officers(result),
    }


# Where Cobalt may put the officers it read from the state (about 28 states list them). The exact keys weren't
# confirmed against a live answer (2026-12-07, the account was over its cap), so several spellings are read; when none
# is found the list is empty and a person compares with the registry page (lanyard_people never passes an empty list).
_OFFICER_LISTS = ("officers", "officerList", "people", "principals", "managers")
_OFFICER_NAMES = ("name", "fullName", "officerName", "full_name")
_OFFICER_TITLES = ("title", "position", "officerTitle", "role")


def _officers(result: dict) -> list[dict]:
    for key in _OFFICER_LISTS:
        rows = result.get(key)
        if not isinstance(rows, list):
            continue
        officers = []
        for row in rows:
            if isinstance(row, str):
                officers.append({"name": row.strip(), "title": None})
            elif isinstance(row, dict):
                name = next((row[k] for k in _OFFICER_NAMES if isinstance(row.get(k), str) and row[k].strip()), None)
                if name:
                    title = next((row[k] for k in _OFFICER_TITLES if isinstance(row.get(k), str)), None)
                    officers.append({"name": name.strip(), "title": (title or "").strip() or None})
        return officers[:20]
    return []


def _search_facts(body: dict) -> dict:
    status = body.get("status")
    if status == "Incomplete":
        return {"state": SEARCH_WAITING, "retry_id": body.get("retryId")}
    if status not in ("Complete", "Completed"):
        return {"state": SEARCH_FAILED, "message": body.get("message") or status}
    results = body.get("results") or []
    return {
        "state": SEARCH_DONE,
        "found": bool(results),
        "record": _record(results[0]) if results else None,
        "alternatives": [
            {"name": alt.get("businessName"), "status": alt.get("status"), "sos_id": alt.get("sosId")}
            for alt in (body.get("possibleAlternatives") or [])[:5]
        ],
        "verification_id": body.get("verificationId"),
    }


def registration(legal_name: str, state: str, retry_id: str | None = None, wait_seconds: int = 0) -> dict:
    """Searches the state's registry (or collects an earlier search by its retry id) and polls a slow one for up to
    `wait_seconds`. {state: done | waiting | failed, found, record, alternatives, retry_id, verification_id}."""
    client = cobalt_client.CobaltClient()
    if retry_id:
        try:
            facts = _search_facts(client.search_retry(retry_id))
        except CobaltError as e:
            if e.status_code != 404:  # 404: the retry id expired, so search again
                raise
            facts = _search_facts(client.search(legal_name, state))
    else:
        facts = _search_facts(client.search(legal_name, state))
    deadline = time.monotonic() + wait_seconds
    while facts["state"] == SEARCH_WAITING and facts.get("retry_id") and time.monotonic() < deadline:
        time.sleep(min(_MAX_POLL_SECONDS, max(5, int(deadline - time.monotonic()))))
        facts = {**_search_facts(client.search_retry(facts["retry_id"])), "retry_id": facts["retry_id"]}
    return facts


def tin(ein: str, legal_name: str, retry_id: str | None = None) -> dict:
    """The IRS match of the EIN and legal name. {result: matched | mismatch | unclear | pending, irs_code, irs_reason,
    name_checked, retry_id}. A 504 (the IRS didn't answer, not billed) raises CobaltError."""
    client = cobalt_client.CobaltClient()
    body = client.tin_retry(retry_id) if retry_id else client.tin(ein, legal_name)
    result = _TIN_RESULTS.get(body.get("status"), TIN_UNCLEAR)
    return {
        "result": result,
        "irs_code": body.get("irsCode"),
        "irs_reason": body.get("irsReason"),
        "name_checked": body.get("name"),
        "retry_id": body.get("retryId") if result == TIN_PENDING else None,
    }


def sanctions(names: list[str], search_type: str = "organization") -> dict:
    """Screens each name (as an organization, or a person with search_type individual; score 95+) against the
    sanctions lists. {hits: [...], screened}."""
    client = cobalt_client.CobaltClient()
    hits = []
    for name in names:
        body = client.ofac(name, search_type)
        for match in body.get("matches") or []:
            sanction = match.get("sanction") or {}
            hits.append(
                {
                    "screened_name": name,
                    "listed_name": sanction.get("name"),
                    "list": sanction.get("source"),
                    "score": match.get("score"),
                    "type": sanction.get("type"),
                    "programs": sanction.get("programs") or [],
                    "link": sanction.get("entityLink"),
                }
            )
    return {"hits": hits[:10], "screened": names}
