"""Smarty US Street Address API for Lanyard's address check: commercial or residential (RDI) and mailbox store (CMRA).

Nothing runs without settings.SMARTY_AUTH_ID and SMARTY_AUTH_TOKEN: `is_configured()` is False and the check stays
pending for our review.
"""

import logging

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 8


class SmartyError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "SMARTY_AUTH_ID", "") and getattr(settings, "SMARTY_AUTH_TOKEN", ""))


def check_address(address1: str, address2: str | None, city: str, state: str, postal_code: str) -> dict:
    """{found, address_type (commercial, residential, unknown), is_mailbox, standardized, dpv_match_code}."""
    params = {
        "auth-id": settings.SMARTY_AUTH_ID,
        "auth-token": settings.SMARTY_AUTH_TOKEN,
        "street": address1,
        "secondary": address2 or "",
        "city": city,
        "state": state,
        "zipcode": postal_code,
        "candidates": 1,
    }
    try:
        response = requests.get(
            "{}/street-address".format(settings.SMARTY_BASE_URL), params=params, timeout=_TIMEOUT_SECONDS
        )
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Smarty address check failed: %s", e)
        raise SmartyError("The address check is not available right now") from e
    candidates = response.json() or []
    if not candidates:
        return {"found": False, "address_type": "unknown", "is_mailbox": None, "standardized": None}
    candidate = candidates[0]
    metadata = candidate.get("metadata") or {}
    analysis = candidate.get("analysis") or {}
    rdi = (metadata.get("rdi") or "").lower()
    cmra = analysis.get("dpv_cmra")
    return {
        "found": True,
        "address_type": rdi if rdi in ("commercial", "residential") else "unknown",
        "is_mailbox": {"Y": True, "N": False}.get(cmra),
        "standardized": " ".join(
            part for part in [candidate.get("delivery_line_1"), candidate.get("last_line")] if part
        ),
        "dpv_match_code": analysis.get("dpv_match_code"),
    }
