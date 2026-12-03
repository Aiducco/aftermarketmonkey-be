"""Carrier normalization for order tracking (pure: no Django, no I/O).

`normalize_carrier(raw, tracking_number)` turns a distributor's free-text carrier and a tracking number into a
stable carrier code, a display label and a public tracking URL. The raw spelling decides first (distributors write
"FEDEX HOME", "3 - UPS", "UPS GRND RES", "USPS GA", "MEYER TRUCK", "6 - Keystone Truck Run"); only when the text says
nothing usable does the number format decide. Public URLs are a table below, changed by code review.
"""
import re
import urllib.parse
from typing import NamedTuple, Optional

UPS = "UPS"
FEDEX = "FEDEX"
USPS = "USPS"
ONTRAC = "ONTRAC"
DISTRIBUTOR_TRUCK = "DISTRIBUTOR_TRUCK"
OTHER = "OTHER"
UNKNOWN = "UNKNOWN"

CARRIER_CODES = (UPS, FEDEX, USPS, ONTRAC, DISTRIBUTOR_TRUCK, OTHER, UNKNOWN)

_LABELS = {
    UPS: "UPS",
    FEDEX: "FedEx",
    USPS: "USPS",
    ONTRAC: "OnTrac",
    UNKNOWN: "Unknown carrier",
}

# Public tracking pages (each checked on the carrier's own site; USPS answers 403 to scripts, not to browsers).
_TRACKING_URLS = {
    UPS: "https://www.ups.com/track?tracknum={number}",
    FEDEX: "https://www.fedex.com/wtrk/track/?trknbr={number}",
    USPS: "https://tools.usps.com/go/TrackConfirmAction?tLabels={number}",
    ONTRAC: "https://www.ontrac.com/tracking/?number={number}",
}

_UPS_NUMBER = re.compile(r"^1Z[0-9A-Z]{16}$")
_ONTRAC_NUMBER = re.compile(r"^[CD]\d{14}$")
_USPS_NUMBER = re.compile(r"^9[2-5]\d{18,20}$")  # 20-22 digits starting 92/93/94/95
_FEDEX_NUMBER = re.compile(r"^(?:\d{12}|\d{15}|\d{20}|96\d{20}|\d{34})$")

_LEADING_CODE = re.compile(r"^\s*\d+\s*-\s*")  # "3 - UPS", "6 - Keystone Truck Run"
_TRUCK = re.compile(r"\btruck\b", re.IGNORECASE)
_WORD_UPS = re.compile(r"\bUPS\b")


class Carrier(NamedTuple):
    code: str
    label: str
    tracking_url: Optional[str]


_SAFE_NUMBER = re.compile(r"^[A-Z0-9]{6,40}$")


def _clean_number(tracking_number: Optional[str]) -> str:
    return re.sub(r"[\s-]", "", str(tracking_number or "")).upper()


def _carrier_from_number(number: str) -> Optional[str]:
    if not number:
        return None
    if _UPS_NUMBER.match(number):
        return UPS
    if _ONTRAC_NUMBER.match(number):
        return ONTRAC
    # USPS before FedEx: a 20-digit 92..95 number is USPS; 22 digits starting 96 is FedEx.
    if _USPS_NUMBER.match(number):
        return USPS
    if _FEDEX_NUMBER.match(number):
        return FEDEX
    return None


def _truck_label(text: str) -> str:
    """'MEYER TRUCK' -> 'Meyer truck', 'Keystone Truck Run' -> 'Keystone truck'."""
    name = _TRUCK.split(text, maxsplit=1)[0].strip(" -")
    return f"{name.title()} truck" if name else "Distributor truck"


def _carrier_from_text(text: str) -> Optional[str]:
    upper = text.upper()
    if "FEDEX" in upper or "FED EX" in upper or "SMARTPOST" in upper:
        return FEDEX
    if "USPS" in upper or "POSTAL" in upper:
        return USPS
    if _WORD_UPS.search(upper):
        return UPS
    if "ONTRAC" in upper:
        return ONTRAC
    if _TRUCK.search(text):
        return DISTRIBUTOR_TRUCK
    return None


def normalize_carrier(raw: Optional[str], tracking_number: Optional[str]) -> Carrier:
    """Return (code, label, tracking_url). The URL is None without a tracking number or for untracked carriers."""
    text = _LEADING_CODE.sub("", str(raw or "")).strip()
    number = _clean_number(tracking_number)
    # Rough Country sends bare codes ("55", "99", "142"): not a spelling, so the number decides.
    spelled = None if (not text or text.isdigit()) else _carrier_from_text(text)
    code = spelled or _carrier_from_number(number)
    if code is None:
        if text and not text.isdigit():
            return Carrier(OTHER, text, None)
        return Carrier(UNKNOWN, _LABELS[UNKNOWN], None)
    if code == DISTRIBUTOR_TRUCK:
        return Carrier(code, _truck_label(text), None)
    # A number is put in a URL only when it looks like one (a stray character could redirect or inject), quoted.
    url = (
        _TRACKING_URLS[code].format(number=urllib.parse.quote(number, safe="")) if _SAFE_NUMBER.match(number) else None
    )
    return Carrier(code, _LABELS[code], url)
