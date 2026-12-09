"""Twilio Lookup v2, line type intelligence, for Lanyard's phone check (Level 2): is the business phone a landline or
mobile, or an internet number anyone can get online?

Billed per lookup (about $0.008). The caller keeps the answer with the number it checked and never asks twice for the
same number. Nothing runs without settings.TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN: `is_configured()` is False and the
check waits for our review.
"""

import logging
import re

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 8

# Twilio's line types. Fixed VoIP is a business line tied to an address (a cable or office phone system) and passes;
# non-fixed VoIP (Google Voice and the like), toll-free and the rest go to a person.
PASS_TYPES = {"landline", "mobile", "fixedVoip"}


class TwilioLookupError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "TWILIO_ACCOUNT_SID", "") and getattr(settings, "TWILIO_AUTH_TOKEN", ""))


def e164(phone: str | None) -> str | None:
    """A US number as +1XXXXXXXXXX, or None when it isn't 10 digits (11 with a leading 1)."""
    digits = re.sub(r"\D", "", phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return "+1" + digits if len(digits) == 10 else None


def line_type(number: str) -> dict:
    """{valid, line_type, carrier} for an E.164 number. line_type is Twilio's (landline, mobile, fixedVoip,
    nonFixedVoip, tollFree, ...) or None when Twilio couldn't tell."""
    try:
        response = requests.get(
            "{}/v2/PhoneNumbers/{}".format(settings.TWILIO_LOOKUP_BASE_URL.rstrip("/"), number),
            params={"Fields": "line_type_intelligence"},
            auth=(settings.TWILIO_ACCOUNT_SID, settings.TWILIO_AUTH_TOKEN),
            timeout=_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Twilio lookup failed: %s", e)
        raise TwilioLookupError("The phone check is not available right now") from e
    body = response.json() or {}
    intelligence = body.get("line_type_intelligence") or {}
    return {
        "valid": bool(body.get("valid")),
        "line_type": intelligence.get("type"),
        "carrier": intelligence.get("carrier_name"),
    }
