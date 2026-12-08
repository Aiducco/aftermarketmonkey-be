"""
Lanyard levels review, Part 2 (CR-3): where each check's answer came from and what it found, in the shop's words.

The shop never gets a check's raw evidence. It gets a source ("Smarty address data") and a result ("Commercial
address, not a mailbox"), worked out here from the check as it is stored, so every check written before this change
reads the same way without a backfill. ``details`` keeps the few fields a shop screen needs (the phone line type, the
officers not found, the confirmed website address). Sanctions answers never say what was hit.

We never write "guaranteed", "approved" or "certified": a result says what a source showed on a date.
"""

import datetime

from src import models as src_models
from src.api.services import lanyard
from src.domain import lanyard_lookups

COBALT = "Cobalt Intelligence"

# The source for each check, by provider; None is any provider not listed (a person, or not run yet).
_SOURCES = {
    lanyard.CHECK_EMAIL_CONFIRMED: {None: "A confirmation link we emailed"},
    lanyard.CHECK_CAN_ACT: {None: "Your team in Members"},
    lanyard.CHECK_BUSINESS_REGISTRATION: {
        lanyard.PROVIDER_COBALT: "{state} business registry, via " + COBALT,
        None: "{state} business registry, looked up by our team",
    },
    lanyard.CHECK_EIN: {
        lanyard.PROVIDER_COBALT: "IRS name and EIN match, via " + COBALT,
        None: "Your IRS EIN letter, read by our team",
    },
    lanyard.CHECK_SANCTIONS: {None: "US Treasury (OFAC) and other sanctions lists, via " + COBALT},
    lanyard.CHECK_ADDRESS: {
        "smarty": "Smarty address data (USPS)",
        None: "Address looked up by our team",
    },
    lanyard.CHECK_GOOGLE_LISTING: {None: "Your Google Maps listing"},
    lanyard.CHECK_RESALE_PERMIT: {None: "{state} resale permit lookup, by our team"},
    lanyard.CHECK_PHONE_LINE: {"twilio": "Phone carrier data (Twilio)", None: "Phone looked up by our team"},
    lanyard.CHECK_PHOTOS: {None: "Your photos, looked at by our team"},
    lanyard.CHECK_TRADE: {None: "Orders and connections we see in AftermarketScout"},
    lanyard.CHECK_PEOPLE_MATCH: {None: "{state} business registry's officers, via " + COBALT},
    lanyard.CHECK_PEOPLE_SANCTIONS: {None: "US Treasury (OFAC) and other sanctions lists, via " + COBALT},
    lanyard.CHECK_WEBSITE_CONTROL: {
        "email_code": "A code we emailed to an address at your website",
        None: "Confirmed by our team",
    },
    lanyard.CHECK_STREETVIEW: {None: "Google Street View, compared with your storefront photo by our team"},
    lanyard.CHECK_REPUTATION: {
        "claude_web_search": "Public reviews and websites, searched by AI and read by our team",
        None: "Public reviews and websites, read by our team",
    },
    lanyard.CHECK_CONTROL: {
        "domain_email": "A code we emailed to an address at your website",
        "listed_phone": "A code we sent to the phone number on your Google listing",
        "reviewer_call": "A call with our team",
        None: "You, by a code at your website or a call with our team",
    },
    lanyard.CHECK_ONLINE_CHANNEL: {
        "website_read": "Your website, read by AftermarketScout",
        None: "Your seller page, looked at by our team",
    },
}

_LINE_TYPES = {"landline": "Landline", "mobile": "Mobile", "fixedVoip": "Business phone line"}

# A check back with a person, without a reason we can share.
LOOKING = "We're taking a look"


def _state_name(profile: src_models.LanyardProfile, check: src_models.LanyardCheck) -> str:
    value = check.value_checked if isinstance(check.value_checked, dict) else {}
    state = value.get("state") or value.get("registration_state") or profile.registration_state
    return lanyard_lookups.STATE_NAMES.get(state, state) if state else "State"


def source_label(profile: src_models.LanyardProfile, check: src_models.LanyardCheck) -> str | None:
    if check.status in (lanyard.CHECK_NOT_PROVIDED,) and not check.provider:
        return None
    sources = _SOURCES.get(check.check_key)
    if not sources:
        return None
    label = sources.get(check.provider) or sources[None]
    return label.format(state=_state_name(profile, check)) if "{state}" in label else label


def _day(value: datetime.date | datetime.datetime | None) -> str | None:
    if value is None:
        return None
    return value.strftime("%b %-d, %Y")


def _ok_result(check: src_models.LanyardCheck, evidence: dict) -> str | None:
    """What a Passed or Verified check found."""
    key = check.check_key
    if key == lanyard.CHECK_EMAIL_CONFIRMED:
        return "Confirmed"
    if key == lanyard.CHECK_CAN_ACT:
        return "An Owner or Admin can act for the business"
    if key == lanyard.CHECK_BUSINESS_REGISTRATION:
        status = ((evidence.get("record") or {}).get("status") or "").strip()
        return "{}, the name matches".format(status.capitalize() if status else "Active")
    if key == lanyard.CHECK_EIN:
        return "The IRS matched your legal name and EIN"
    if key in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS):
        return "No match"
    if key == lanyard.CHECK_ADDRESS:
        return "Commercial address, not a mailbox store"
    if key == lanyard.CHECK_GOOGLE_LISTING:
        return "Open, at this address, under your name"
    if key == lanyard.CHECK_RESALE_PERMIT:
        if check.expires_at:
            return "Valid until {}".format(_day(check.expires_at))
        return "Valid"
    if key == lanyard.CHECK_PHONE_LINE:
        return _LINE_TYPES.get(evidence.get("line_type"), "A landline or mobile number")
    if key == lanyard.CHECK_PHOTOS:
        kind = check.location.location_type if check.location_id else None
        return {
            "online": "A real place orders ship from",
            "mobile": "A real, working mobile setup",
            "retail": "A real, working store",
        }.get(kind, "A real, working shop")
    if key == lanyard.CHECK_TRADE:
        return evidence.get("label") or "Buys parts regularly"
    if key == lanyard.CHECK_PEOPLE_MATCH:
        if evidence.get("unmatched"):
            return None  # a person accepted a name the registry doesn't list; the row says "Verified by our team"
        return "Every officer you listed is on the state's records"
    if key == lanyard.CHECK_WEBSITE_CONTROL:
        return "You confirmed an address at your website"
    if key == lanyard.CHECK_STREETVIEW:
        return "Street View matches your storefront"
    if key == lanyard.CHECK_REPUTATION:
        return "Nothing that needs a closer look"
    if key == lanyard.CHECK_CONTROL:
        if evidence.get("method") == "domain_email":
            return "You entered the code we sent to {}".format(evidence.get("sent_to") or "your website's address")
        if evidence.get("method") == "listed_phone":
            return "You entered the code we {} {}".format(
                "texted to" if evidence.get("channel") == "sms" else "read out on a call to",
                evidence.get("sent_to") or "your listing's number",
            )
        return "Confirmed with our team"
    if key == lanyard.CHECK_ONLINE_CHANNEL:
        found = evidence.get("found") or {}
        if check.status == lanyard.CHECK_PASSED and found:
            return "Name, phone, address and email found"
        return "Matched to the business by our team"
    return None


def _review_result(check: src_models.LanyardCheck, evidence: dict) -> str:
    """Why a check is with a person, where we can say it; sanctions never say why."""
    key = check.check_key
    if key == lanyard.CHECK_ADDRESS and evidence:
        if evidence.get("found") is False:
            return "We couldn't find this address"
        if evidence.get("is_mailbox"):
            return "Looks like a mailbox store"
        if evidence.get("address_type") and evidence.get("address_type") != "commercial":
            return "Looks like a home address"
    if key == lanyard.CHECK_GOOGLE_LISTING and evidence:
        if evidence.get("business_status") and evidence.get("business_status") != "OPERATIONAL":
            return "Your listing doesn't show as open"
        if evidence.get("address_matches") is False:
            return "The listing's address differs from yours"
        if evidence.get("name_matches") is False:
            return "The listing's name differs from yours"
    if key == lanyard.CHECK_BUSINESS_REGISTRATION and evidence:
        if evidence.get("found") is False:
            return "We couldn't find the business under this name"
        if evidence.get("active") is False:
            return "The registry doesn't show it as active"
    if key == lanyard.CHECK_EIN and evidence.get("result") and evidence.get("result") != "matched":
        return "The IRS didn't match the legal name and EIN"
    if key == lanyard.CHECK_PHONE_LINE and evidence.get("line_type"):
        return "Looks like an internet or toll-free number"
    if key == lanyard.CHECK_CONTROL:
        return "We'll call you to confirm"
    if key == lanyard.CHECK_ONLINE_CHANNEL and check.note_to_shop:
        return check.note_to_shop
    if key == lanyard.CHECK_PEOPLE_MATCH and evidence.get("unmatched"):
        count = len(evidence["unmatched"])
        return "{} not on the state's records".format("1 person" if count == 1 else "{} people".format(count))
    return LOOKING


def result_summary(check: src_models.LanyardCheck) -> str | None:
    evidence = check.evidence if isinstance(check.evidence, dict) else {}
    status = check.status
    if status in lanyard.CHECK_OK:
        return _ok_result(check, evidence)
    if status == lanyard.CHECK_NEEDS_REVIEW:
        if check.check_key in (lanyard.CHECK_SANCTIONS, lanyard.CHECK_PEOPLE_SANCTIONS):
            return LOOKING
        return _review_result(check, evidence)
    if status == lanyard.CHECK_NOT_NEEDED:
        return "Dropship only: no stock to photograph" if check.check_key == lanyard.CHECK_PHOTOS else "Not needed"
    if status == lanyard.CHECK_PENDING:
        if check.check_key == lanyard.CHECK_CONTROL:
            return "Waiting for you to confirm"
        if check.check_key == lanyard.CHECK_ONLINE_CHANNEL:
            return "Not checked yet"
        return "Waiting for the answer"
    if status == lanyard.CHECK_EXPIRED:
        return "Expired {}".format(_day(check.expires_at)) if check.expires_at else "Expired"
    if status == lanyard.CHECK_FAILED:
        return "Didn't pass"
    return None


def details(check: src_models.LanyardCheck) -> dict | None:
    """The few fields a shop screen needs beyond the result."""
    evidence = check.evidence if isinstance(check.evidence, dict) else {}
    key = check.check_key
    if key == lanyard.CHECK_PHONE_LINE and evidence:
        return {"line_type": evidence.get("line_type")}
    if key == lanyard.CHECK_ADDRESS and evidence:
        return {
            "found": evidence.get("found"),
            "commercial": evidence.get("address_type") == "commercial",
            "is_mailbox": bool(evidence.get("is_mailbox")),
        }
    if key == lanyard.CHECK_GOOGLE_LISTING and evidence:
        return {"address_matches": evidence.get("address_matches")}
    if key == lanyard.CHECK_PEOPLE_MATCH and evidence:
        return {"unmatched": list(evidence.get("unmatched") or []), "registry_listed": bool(evidence.get("registry"))}
    if key == lanyard.CHECK_WEBSITE_CONTROL and evidence.get("email"):
        return {"email": evidence["email"]}
    if key == lanyard.CHECK_CONTROL and evidence.get("sent_to"):
        return {"phone" if evidence.get("method") == "listed_phone" else "email": evidence["sent_to"]}
    return None


def verified_by_team(check: src_models.LanyardCheck) -> bool:
    return check.status == lanyard.CHECK_VERIFIED or bool(check.checked_by_id and check.status in lanyard.CHECK_OK)


# The public page names every way a check can be settled, where one source alone would mislead.
_PUBLIC_SOURCES = {
    lanyard.CHECK_SANCTIONS: "US Treasury (OFAC) and other sanctions lists, via "
    + COBALT
    + "; and every week, the Treasury's SDN list for the business, its other names and its people",
    lanyard.CHECK_CONTROL: "A code sent to an email at your website or to the phone on your Google listing, or a call "
    "with our team",
}


def public_source(key: str) -> str | None:
    """The usual source of a check, for the public "What we check" page (a state reads as "Your state's")."""
    if key in _PUBLIC_SOURCES:
        return _PUBLIC_SOURCES[key]
    sources = _SOURCES.get(key)
    if not sources:
        return None
    label = next(iter(sources.values()))
    return label.replace("{state} ", "Your state's ") if "{state}" in label else label
