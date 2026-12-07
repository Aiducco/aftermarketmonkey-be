"""Twilio Verify, for Lanyard's control check (CR-1, listed_phone): Twilio texts or calls a 6-digit code to the number
on the shop's Google listing, and checks the code the shop types. Twilio keeps the code; we keep the verification sid.

Billed per verification started (about $0.05). Nothing runs without settings.TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN and
TWILIO_VERIFY_SERVICE_SID: `is_configured()` is False and the method shows as unavailable.
"""

import logging

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 10
CHANNELS = ("sms", "call")


class TwilioVerifyError(Exception):
    pass


def is_configured() -> bool:
    return bool(
        getattr(settings, "TWILIO_ACCOUNT_SID", "")
        and getattr(settings, "TWILIO_AUTH_TOKEN", "")
        and getattr(settings, "TWILIO_VERIFY_SERVICE_SID", "")
    )


def _post(path: str, data: dict) -> requests.Response:
    return requests.post(
        "{}/v2/Services/{}/{}".format(
            settings.TWILIO_VERIFY_BASE_URL.rstrip("/"), settings.TWILIO_VERIFY_SERVICE_SID, path
        ),
        data=data,
        auth=(settings.TWILIO_ACCOUNT_SID, settings.TWILIO_AUTH_TOKEN),
        timeout=_TIMEOUT_SECONDS,
    )


def start(number: str, channel: str) -> str:
    """Sends a code to an E.164 number by sms or call. Returns Twilio's verification sid."""
    try:
        response = _post("Verifications", {"To": number, "Channel": channel})
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Twilio Verify start failed: %s", e)
        raise TwilioVerifyError("We couldn't send the code right now") from e
    return (response.json() or {}).get("sid") or ""


def check(number: str, code: str) -> bool:
    """True when the code is the one Twilio sent to that number. Twilio answers 404 once the verification is over
    (expired, used up or already approved): that is a wrong code too."""
    try:
        response = _post("VerificationCheck", {"To": number, "Code": code})
        if response.status_code == 404:
            return False
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Twilio Verify check failed: %s", e)
        raise TwilioVerifyError("We couldn't check the code right now") from e
    return (response.json() or {}).get("status") == "approved"
