"""Lanyard sharing (build step 3, "Brands see it"): a shop shares its Lanyard with a direct brand when it asks for
dealer access, the brand reviews what was shared and can ask a question, and the shop manages its shares.

What a brand sees is built in one place, ``brand_view``: the shop's preview and Brand Portal both use it. It never
holds the EIN, evidence or internal notes. Every time a brand opens a shop's profile it is logged on the shop's
Lanyard ("profile_viewed"), next to the certificate views lanyard_certificates already logs.
"""

import datetime
import logging

from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import (
    lanyard,
    lanyard_certificates,
    lanyard_channels,
    lanyard_facts,
    lanyard_links,
    lanyard_registry,
    lanyard_trade,
)
from src.api.services.lanyard import LanyardError

logger = logging.getLogger(__name__)

SCOPE_BASIC = "basic"
SCOPE_CONTACT = "contact"
SCOPES = [SCOPE_BASIC, SCOPE_CONTACT]
SCOPE_DETAILS = {
    SCOPE_BASIC: {
        "label": "Business profile",
        "items": [
            "Legal and trade name, shop type, city and state",
            "What you do, where you sell online and related businesses you've confirmed",
            "Your Lanyard level and what we checked, and when",
            "At Level 3, the kind of trade proof (never your suppliers, orders or spend)",
            "Location photos",
        ],
    },
    SCOPE_CONTACT: {
        "label": "Contact",
        "items": ["Main contact, phone, accounts payable email and website", "Location addresses"],
    },
}
NOT_SHARED = ["Your full EIN", "The documents and evidence behind each check"]

LEVEL_LABELS = {
    0: "No Lanyard needed",
    1: "Submitted Lanyard (Level 1)",
    2: "Verified business (Level 2)",
    3: "Verified trade (Level 3)",
    4: "Fully verified (Level 4)",
}
# A shop's level as a brand reads it: brands never see Level 1 (levels review CR-10). LEVEL_LABELS above stays for a
# brand's minimum, where 0 means no Lanyard is needed.
NOT_VERIFIED_YET = "Not verified yet"
BRAND_LEVEL_LABELS = {
    0: NOT_VERIFIED_YET,
    1: NOT_VERIFIED_YET,
    2: LEVEL_LABELS[2],
    3: LEVEL_LABELS[3],
    4: LEVEL_LABELS[4],
}
# What a brand sees of the trade proof: its kind only, never the supplier, brand, orders or spend (step 4 decision;
# supplier names wait for the legal check).
TRADE_PROOF_LABELS = {
    lanyard_trade.PROOF_DEALER: "Approved dealer of a brand that sells direct",
    lanyard_trade.PROOF_ACCOUNT: "Distributor account for 3 months or more",
    lanyard_trade.PROOF_ORDERS: "Regular parts orders, each of the last 3 months",
}

EVENT_SHARED = "lanyard_shared"
EVENT_SHARE_REVOKED = "lanyard_share_revoked"
EVENT_PROFILE_VIEWED = "profile_viewed"
EVENT_BRAND_ASKED = "brand_question_asked"
EVENT_BRAND_ANSWERED = "brand_question_answered"
ACCESS_LOG_EVENTS = (EVENT_PROFILE_VIEWED, lanyard_certificates.EVENT_CERTIFICATE_VIEWED)
ACCESS_LOG_LIMIT = 50

ERROR_LANYARD_REQUIRED = "lanyard_required"
ERROR_NOT_SUBMITTED = "lanyard_not_submitted"
ERROR_QUESTION_OPEN = "question_open"

# What a brand sees of a check: Verified (a person looked), Checked (an automatic check passed), Not passed, Pending.
_CHECK_STATES = {
    lanyard.CHECK_VERIFIED: "verified",
    lanyard.CHECK_PASSED: "checked",
    lanyard.CHECK_FAILED: "not_passed",
    # A dropship-only store's photos, which our team said don't apply (CR-11): "Dropship only".
    lanyard.CHECK_NOT_NEEDED: "not_needed",
}

# Where an unfinished part is fixed (the Lanyard section keys the app links to).
_PART_SECTIONS = {
    lanyard.PART_BUSINESS: ("business", "Business details"),
    lanyard.PART_WHAT_YOU_DO: ("what-you-do", "What you do"),
    lanyard.PART_LOCATION: ("location", "Primary location: address and shop type"),
    lanyard.PART_PHOTOS: ("location", "Primary location: photos"),
    lanyard.PART_CERTIFICATE: ("certificate", "Resale certificate or permit"),
}
_CHECK_SECTIONS = {
    lanyard.CHECK_BUSINESS_REGISTRATION: "business",
    lanyard.CHECK_EIN: "business",
    lanyard.CHECK_SANCTIONS: "business",
    lanyard.CHECK_ADDRESS: "location",
    lanyard.CHECK_GOOGLE_LISTING: "location",
    lanyard.CHECK_RESALE_PERMIT: "certificate",
    lanyard.CHECK_PHOTOS: "location",
    lanyard.CHECK_CONTROL: "business",
    lanyard.CHECK_PHONE_LINE: "business",
    lanyard.CHECK_ONLINE_CHANNEL: "what-you-do",
}
# Checks that wait on the shop while pending (it sends and enters the code); other pending checks are with our team.
_SHOP_MOVES = {lanyard.CHECK_CONTROL}


def _with_us(check_key: str, status: str | None) -> bool:
    """True when the check needs nothing from the shop: our team (or a provider) has it."""
    if status == lanyard.CHECK_NEEDS_REVIEW:
        return True
    return status in (None, lanyard.CHECK_PENDING) and check_key not in _SHOP_MOVES


def _iso(value: datetime.datetime | None) -> str | None:
    return lanyard._iso(value) if value else None


def _user_label(user: auth_models.User | None) -> dict | None:
    if user is None:
        return None
    return {"name": (user.get_full_name() or "").strip() or None, "email": user.email or None}


def shop_level(profile: src_models.LanyardProfile | None) -> int:
    """0 until the Lanyard is submitted; then its level (0 to 4: a submitted shop is at 0 until its email is
    confirmed, or after nobody is left who can act for it)."""
    if profile is None or profile.submitted_at is None:
        return 0
    return profile.level


def _active_share(profile: src_models.LanyardProfile | None, provider_id: int) -> src_models.LanyardShare | None:
    if profile is None:
        return None
    return src_models.LanyardShare.objects.filter(
        profile=profile, provider_id=provider_id, revoked_at__isnull=True
    ).first()


# ---------------------------------------------------------------------------------------------------------------------
# What a brand sees


def _check_entry(check: src_models.LanyardCheck | None, key: str, where: str, level: int = 2) -> dict:
    status = check.status if check else None
    return {
        "key": key,
        "level": level,
        "label": lanyard.CHECK_LABELS.get(key, key),
        "where": where,
        "state": _CHECK_STATES.get(status, "pending"),
        "checked_at": _iso(check.checked_at) if check and status in _CHECK_STATES else None,
    }


def brand_view(profile: src_models.LanyardProfile) -> dict:
    """The shop's Lanyard as a brand sees it (scopes basic and contact). No EIN, evidence or notes."""
    company = profile.company
    documents = list(profile.documents.order_by("-created_at", "-id"))
    checks = list(profile.checks.all())
    locations = [
        lanyard._location_payload(location, index == 0, documents, checks, profile.submitted_at, profile)
        for index, location in enumerate(lanyard.company_locations(profile.company_id))
    ]
    by_key = {(check.location_id, check.check_key): check for check in checks}
    lists = lanyard.level_lists(profile)
    summary = [_check_entry(by_key.get((None, key)), key, "Business") for key in lists[2][0]]
    for location in locations:
        for key in lists[2][1]:
            check = by_key.get((location["id"], key))
            # Other locations never block Level 2; show their checks only once they exist.
            if location["is_primary"] or check is not None:
                where = location["label"] or location["city"] or "Location"
                # Other locations' checks show on their own; only the main location's count toward the level.
                summary.append(_check_entry(check, key, where, 2 if location["is_primary"] else 0))
    # Level 4 (6.5): each check's state once it exists, never what's behind it (who the people are, the report, the
    # Street View image, the address the code went to). Risk flags are never shown.
    for key in lists[4][0]:
        if key == lanyard.CHECK_PEOPLE_SANCTIONS:
            continue  # brands see the company's sanctions line; the people's stays with us
        check = by_key.get((None, key))
        if check is not None:
            summary.append(_check_entry(check, key, "Business", 4))
    primary = locations[0] if locations else None
    for key in lists[4][1]:
        check = by_key.get((primary["id"], key)) if primary else None
        if check is not None:
            summary.append(_check_entry(check, key, primary["label"] or primary["city"] or "Location", 4))
    contact = profile.main_contact
    primary = locations[0] if locations else None
    level = shop_level(profile)
    trade = lanyard.trade_check(profile, checks)
    trade_proof = None
    if level >= 3 and trade is not None:
        summary.append(_check_entry(trade, lanyard.CHECK_TRADE, "Business", 3))
        trade_proof = {
            "kind": (trade.evidence or {}).get("proof"),
            "label": TRADE_PROOF_LABELS.get((trade.evidence or {}).get("proof"), "Buys parts regularly"),
            "checked_at": _iso(trade.checked_at),
        }
    return {
        "level": level,
        "level_label": BRAND_LEVEL_LABELS.get(level, NOT_VERIFIED_YET),
        "ladder": _brand_ladder(level, summary),
        "level3_since": _iso(profile.level3_since) if level >= 3 else None,
        "last_order_on": ((trade.evidence or {}).get("last_order_on") if trade else None) if level >= 3 else None,
        "trade_proof": trade_proof,
        "status": profile.status,
        "submitted_at": _iso(profile.submitted_at),
        "business": {
            "trade_name": company.name or None,
            "legal_name": profile.legal_name,
            "entity_type": profile.entity_type,
            "registration_state": profile.registration_state,
            "founded_year": profile.founded_year,
            # CR-9: from the state registry's formation date, once a registry answer gave one.
            "age": lanyard_registry.business_age(profile),
            "shop_type": primary["location_type"] if primary else None,
            "city": primary["city"] if primary else (company.city or None),
            "state": primary["state"] if primary else (company.state_province or None),
        },
        "contact": {
            "name": lanyard._member_name(contact) if contact else None,
            "email": contact.user.email if contact else None,
            "phone": company.phone or None,
            "ap_email": profile.ap_email,
            "website": company.website or None,
        },
        "checks": summary,
        # CR-11: what the business is, where it sells online (checked channels only) and confirmed related businesses.
        "what_you_do": _what_you_do(profile),
        "locations": [
            {
                "id": location["id"],
                "label": location["label"],
                "is_primary": location["is_primary"],
                "address1": location["address1"],
                "address2": location["address2"],
                "city": location["city"],
                "state": location["state"],
                "postal_code": location["postal_code"],
                "location_type": location["location_type"],
                # CR-8: every location's address is checked; brands see whether it has been.
                "address_checked": (by_key.get((location["id"], lanyard.CHECK_ADDRESS)) is not None)
                and by_key[(location["id"], lanyard.CHECK_ADDRESS)].status in lanyard.CHECK_OK,
                "photos": [{"type": photo["type"], "file_url": photo["file_url"]} for photo in location["photos"]],
            }
            for location in locations
        ],
    }


def _what_you_do(profile: src_models.LanyardProfile) -> dict:
    """Type, stock, the channels a check has passed (badges) and confirmed related businesses. Never the evidence."""
    facts = lanyard_facts.payload(profile)
    return {
        "business_type": (facts.get(lanyard_facts.KEY_BUSINESS_TYPE) or {}).get("value"),
        "fulfillment": (facts.get(lanyard_facts.KEY_FULFILLMENT) or {}).get("value"),
        "segments": (facts.get(lanyard_facts.KEY_SEGMENTS) or {}).get("value") or [],
        "channels": [
            {
                "kind": channel["kind"],
                "host": channel["host"],
                "is_primary": channel["is_primary"],
                "checked_at": channel["checked_at"],
            }
            for channel in lanyard_channels.payload(profile)
            if channel["status"] in lanyard.CHECK_OK
        ],
        "related": lanyard_links.confirmed_names(profile),
    }


def _brand_ladder(level: int, summary: list[dict]) -> list[dict]:
    """Levels 2 to 4 as a brand reads them (Level 1 is never shown): what each means, whether this shop holds it, and
    for the levels it holds the checks behind them with their dates."""
    from src.api.services import (
        lanyard_levels,  # imports lanyard_sharing's siblings only
    )

    out = []
    for item in lanyard_levels.LEVELS:
        number = item["level"]
        if number < lanyard_levels.LEVEL_VERIFIED_BUSINESS:
            continue
        held = level >= number
        out.append(
            {
                "level": number,
                "name": item["name"],
                "meaning": item["meaning"],
                "held": held,
                "checks": [entry for entry in summary if entry["level"] == number] if held else [],
            }
        )
    return out


# ---------------------------------------------------------------------------------------------------------------------
# Shop: requirements, sharing, revoking


def _missing(profile: src_models.LanyardProfile, user: auth_models.User, level: int, min_level: int) -> list[dict]:
    """What stands between the shop and the brand's minimum: unfinished parts and the submit (Level 1), the Level 2
    checks not yet passed, and for a Level 3 minimum the trade proof."""
    if level >= min_level:
        return []
    if level == 0 and profile.submitted_at is not None:
        return [
            {
                "key": item["check_key"],
                "label": lanyard.CHECK_LABELS.get(item["check_key"], item["check_key"]),
                "section": "overview",
                "status": item["status"] or lanyard.CHECK_PENDING,
            }
            for item in lanyard.level1_missing(profile)
        ]
    if level == 0:
        payload = lanyard.profile_payload(profile, user)
        missing = []
        for part in payload["parts"]:
            if part["status"] != lanyard.PART_DONE:
                section, label = _PART_SECTIONS[part["key"]]
                missing.append({"key": part["key"], "label": label, "section": section})
        missing.append({"key": "submit", "label": "Submit your Lanyard for review", "section": "submit"})
        return missing
    missing = [
        {
            "key": item["check_key"],
            "label": lanyard.CHECK_LABELS.get(item["check_key"], item["check_key"]),
            "section": _CHECK_SECTIONS.get(item["check_key"], "overview"),
            "status": item["status"] or lanyard.CHECK_PENDING,
            "with_us": _with_us(item["check_key"], item["status"]),
        }
        for item in lanyard.level2_missing(profile)
    ]
    trade = lanyard.trade_check(profile) if min_level >= 3 else None
    if min_level >= 3 and (trade is None or trade.status != lanyard.CHECK_PASSED):
        missing.append(
            {
                "key": lanyard.CHECK_TRADE,
                "label": "Verified trade: a distributor account, a dealer approval or 3 months of orders",
                "section": "connections",
                "status": trade.status if trade else lanyard.CHECK_NOT_PROVIDED,
            }
        )
    return missing


def requirements(company_id: int, user: auth_models.User, provider_id: int) -> dict:
    """What asking this brand for access takes: its minimum level, where the shop stands, what is missing, what would
    be shared, and the preview of what the brand would see."""
    from src.api.services import lanyard_flags  # imports lanyard

    provider, direct_brand = lanyard_certificates._direct_brand_provider(provider_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    min_level = direct_brand.lanyard_min_level if direct_brand else 0
    level = shop_level(profile)
    share = _active_share(profile, provider.id)
    return {
        "provider_id": provider.id,
        "brand_name": lanyard_certificates._supplier_name(provider),
        "min_level": min_level,
        "min_level_label": LEVEL_LABELS.get(min_level, LEVEL_LABELS[0]),
        "level": level,
        "status": profile.status,
        "meets_minimum": level >= min_level,
        "can_share": level >= 1,
        # A brand with a minimum reviews requests by the Lanyard, so a request to it always shares it.
        "share_required": min_level > 0,
        "can_edit": lanyard.can_edit(user, company_id),
        # New sharing waits while we check something (an open risk flag); the shop isn't told what.
        "sharing_paused": level >= 1 and lanyard_flags.has_open(profile),
        "missing": _missing(profile, user, level, min_level),
        "shared": share is not None,
        "shared_at": _iso(share.consented_at) if share else None,
        "scopes": [{"key": key, **SCOPE_DETAILS[key]} for key in SCOPES],
        "not_shared": NOT_SHARED,
        "preview": brand_view(profile) if level >= 1 else None,
    }


def check_minimum(
    company_id: int, user: auth_models.User, direct_brand: src_models.DirectBrand | None, shared: bool
) -> None:
    """Raises 409 lanyard_required when the shop is below the brand's minimum, or doesn't share its Lanyard with a
    brand that has one (the brand reviews requests by it)."""
    min_level = direct_brand.lanyard_min_level if direct_brand else 0
    if not min_level:
        return
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if shop_level(profile) < min_level:
        raise LanyardError(
            "{} asks for a {} first.".format(
                lanyard_certificates._supplier_name(direct_brand.provider), LEVEL_LABELS[min_level]
            ),
            ERROR_LANYARD_REQUIRED,
            409,
        )
    if not shared:
        raise LanyardError(
            "{} reviews requests by your Lanyard. Share it to send your request.".format(
                lanyard_certificates._supplier_name(direct_brand.provider)
            ),
            ERROR_LANYARD_REQUIRED,
            409,
        )


def share(company_id: int, user: auth_models.User, provider_id: int, message: str | None) -> src_models.LanyardShare:
    """Owner or Admin shares the Lanyard with a brand (called inside request_access's transaction). Sharing again
    refreshes the consent and the message."""
    lanyard.require_editor(user, company_id)
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if shop_level(profile) < 1:
        if profile is not None and profile.submitted_at is not None:
            raise LanyardError(
                "Your Lanyard needs Level 1 first: confirm your email (see Overview)", ERROR_NOT_SUBMITTED, 409
            )
        raise LanyardError("Submit your Lanyard before you share it", ERROR_NOT_SUBMITTED, 409)
    from src.api.services import lanyard_flags  # imports lanyard

    lanyard_flags.require_no_open_flag(profile)
    now = timezone.now()
    row, _ = src_models.LanyardShare.objects.update_or_create(
        profile=profile,
        provider_id=provider_id,
        defaults={
            "scopes": list(SCOPES),
            "message": (message or "").strip() or None,
            "consented_by": user,
            "consented_at": now,
            "revoked_at": None,
            "revoked_by": None,
        },
    )
    lanyard.log_event(profile, user, EVENT_SHARED, provider_id=provider_id, scopes=list(SCOPES))
    return row


def revoke_share(company_id: int, user: auth_models.User, provider_id: int) -> dict:
    """Owner or Admin stops sharing with a brand. Certificates already given stay with the brand."""
    lanyard.require_editor(user, company_id)
    with transaction.atomic():
        row = (
            src_models.LanyardShare.objects.select_for_update(of=("self",))
            .select_related("profile__company", "provider")
            .filter(profile__company_id=company_id, provider_id=provider_id, revoked_at__isnull=True)
            .first()
        )
        if row is None:
            raise LanyardError("You're not sharing your Lanyard with that brand", lanyard.ERROR_NOT_FOUND, 404)
        row.revoked_at = timezone.now()
        row.revoked_by = user
        row.save(update_fields=["revoked_at", "revoked_by"])
        lanyard.log_event(row.profile, user, EVENT_SHARE_REVOKED, provider_id=provider_id)
        shop = row.profile.company.name
        lanyard_certificates._send_later(
            lanyard_certificates._brand_email(
                provider_id,
                "{} stopped sharing its Lanyard".format(shop),
                [
                    "{} stopped sharing its Lanyard with you, so its profile is no longer in Brand Portal.".format(
                        shop
                    ),
                    "Resale certificates it signed for you stay in Certificates.",
                ],
            )
        )
    return list_shares(company_id, user)


# ---------------------------------------------------------------------------------------------------------------------
# Questions


def _question_payload(question: src_models.LanyardBrandQuestion) -> dict:
    if question.closed_at and not question.answered_at:
        state = "closed"
    elif question.answered_at:
        state = "answered"
    else:
        state = "open"
    return {
        "id": question.id,
        "request_id": question.request_id,
        "state": state,
        "message": question.message,
        "asked_by": _user_label(question.asked_by),
        "asked_at": _iso(question.asked_at),
        "reply": question.reply,
        "answered_by": _user_label(question.answered_by),
        "answered_at": _iso(question.answered_at),
    }


def _questions(request_ids: list[int]) -> dict[int, list[dict]]:
    rows = (
        src_models.LanyardBrandQuestion.objects.filter(request_id__in=request_ids)
        .select_related("asked_by", "answered_by")
        .order_by("asked_at", "id")
    )
    result: dict[int, list[dict]] = {}
    for row in rows:
        result.setdefault(row.request_id, []).append(_question_payload(row))
    return result


def close_questions(request_row: src_models.IntegrationRequest) -> None:
    """A decision on the request closes what is still open."""
    src_models.LanyardBrandQuestion.objects.filter(
        request=request_row, answered_at__isnull=True, closed_at__isnull=True
    ).update(closed_at=timezone.now())


def ask(provider_id: int, user: auth_models.User, request_id: int, message: str) -> dict:
    """The brand asks the shop something about a pending request. One open question at a time; the shop's Owners and
    Admins get an email and a to-do. Returns brand_request_lanyard's payload (without logging a view)."""
    with transaction.atomic():
        row = (
            src_models.IntegrationRequest.objects.select_for_update(of=("self",))
            .select_related("company", "provider")
            .filter(id=request_id, provider_id=provider_id, status__isnull=False)
            .first()
        )
        if row is None:
            raise LanyardError("Request not found", lanyard.ERROR_NOT_FOUND, 404)
        if row.status != src_models.IntegrationRequest.STATUS_PENDING:
            raise LanyardError("You can ask only while the request is pending", "invalid_status", 400)
        if src_models.LanyardBrandQuestion.objects.filter(
            request=row, answered_at__isnull=True, closed_at__isnull=True
        ).exists():
            raise LanyardError("The shop hasn't answered your last question yet", ERROR_QUESTION_OPEN, 409)
        question = src_models.LanyardBrandQuestion.objects.create(request=row, message=message.strip(), asked_by=user)
        profile = src_models.LanyardProfile.objects.filter(company_id=row.company_id).first()
        if profile:
            lanyard.log_event(profile, user, EVENT_BRAND_ASKED, provider_id=provider_id, question_id=question.id)
        brand = lanyard_certificates._supplier_name(row.provider)
        lanyard_certificates._send_later(
            (
                row.company_id,
                None,
                "{} has a question about your request".format(brand),
                [
                    "{} is reviewing {}'s request for dealer access and asks:".format(brand, row.company.name),
                    '"{}"'.format(question.message),
                    "Reply in Settings, Lanyard, Sharing. {} gets your answer by email.".format(brand),
                ],
                "Reply",
                "/settings/lanyard?section=sharing",
            )
        )
    return brand_request_lanyard(provider_id, user, request_id, log_view=False)


def reply(company_id: int, user: auth_models.User, question_id: int, text: str) -> dict:
    """Owner or Admin answers a brand's question; the brand gets it by email."""
    lanyard.require_editor(user, company_id)
    with transaction.atomic():
        question = (
            src_models.LanyardBrandQuestion.objects.select_for_update(of=("self",))
            .select_related("request__company", "request__provider")
            .filter(id=question_id, request__company_id=company_id, answered_at__isnull=True, closed_at__isnull=True)
            .first()
        )
        if question is None:
            raise LanyardError("That question is no longer open", lanyard.ERROR_NOT_FOUND, 404)
        question.reply = text.strip()
        question.answered_at = timezone.now()
        question.answered_by = user
        question.save(update_fields=["reply", "answered_at", "answered_by"])
        request_row = question.request
        profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
        if profile:
            lanyard.log_event(
                profile, user, EVENT_BRAND_ANSWERED, provider_id=request_row.provider_id, question_id=question.id
            )
        shop = request_row.company.name
        lanyard_certificates._send_later(
            lanyard_certificates._brand_email(
                request_row.provider_id,
                "{} answered your question".format(shop),
                ['You asked: "{}"'.format(question.message), '{} replied: "{}"'.format(shop, question.reply)],
            )
        )
    return list_shares(company_id, user)


# ---------------------------------------------------------------------------------------------------------------------
# Brand side


def request_summaries(provider_id: int, rows: list[src_models.IntegrationRequest]) -> dict[int, dict]:
    """Per request id: {shared, level, status, open_question} for the Brand Portal requests table."""
    company_ids = [row.company_id for row in rows]
    profiles = {p.company_id: p for p in src_models.LanyardProfile.objects.filter(company_id__in=company_ids)}
    shared = set(
        src_models.LanyardShare.objects.filter(
            provider_id=provider_id, profile__company_id__in=company_ids, revoked_at__isnull=True
        ).values_list("profile__company_id", flat=True)
    )
    open_questions = set(
        src_models.LanyardBrandQuestion.objects.filter(
            request_id__in=[row.id for row in rows], answered_at__isnull=True, closed_at__isnull=True
        ).values_list("request_id", flat=True)
    )
    answered = set(
        src_models.LanyardBrandQuestion.objects.filter(
            request_id__in=[row.id for row in rows], answered_at__isnull=False
        ).values_list("request_id", flat=True)
    )
    result = {}
    for row in rows:
        profile = profiles.get(row.company_id)
        is_shared = row.company_id in shared
        result[row.id] = {
            "shared": is_shared,
            "level": shop_level(profile) if is_shared else None,
            "status": profile.status if is_shared and profile else None,
            "open_question": row.id in open_questions,
            "has_answer": row.id in answered,
        }
    return result


def brand_request_lanyard(provider_id: int, user: auth_models.User, request_id: int, log_view: bool = True) -> dict:
    """The shop's Lanyard on one access request, if the shop shared it with this brand, plus the questions. Each
    open is logged on the shop's Lanyard. Another brand's request is 404."""
    row = (
        src_models.IntegrationRequest.objects.select_related("company")
        .filter(id=request_id, provider_id=provider_id, status__isnull=False)
        .first()
    )
    if row is None:
        raise LanyardError("Request not found", lanyard.ERROR_NOT_FOUND, 404)
    profile = src_models.LanyardProfile.objects.filter(company_id=row.company_id).select_related("company").first()
    share_row = _active_share(profile, provider_id)
    payload = {
        "request_id": row.id,
        "shared": share_row is not None,
        "shared_at": _iso(share_row.consented_at) if share_row else None,
        "message": share_row.message if share_row else None,
        "scopes": share_row.scopes if share_row else [],
        "profile": brand_view(profile) if share_row else None,
        "questions": _questions([row.id]).get(row.id, []),
    }
    if share_row and log_view:
        lanyard.log_event(profile, user, EVENT_PROFILE_VIEWED, provider_id=provider_id, request_id=row.id)
    return payload


# ---------------------------------------------------------------------------------------------------------------------
# Shop: the Sharing section


def _access_log(profile: src_models.LanyardProfile, provider_id: int) -> list[dict]:
    events = (
        profile.events.filter(action__in=ACCESS_LOG_EVENTS, details__provider_id=provider_id)
        .select_related("actor")
        .order_by("-at", "-id")[:ACCESS_LOG_LIMIT]
    )
    return [
        {
            "action": event.action,
            "at": _iso(event.at),
            "who": _user_label(event.actor),
            "certificate": event.details.get("certificate"),
        }
        for event in events
    ]


def list_shares(company_id: int, user: auth_models.User) -> dict:
    """Every brand the shop shares with (or did, or that asked it something): what is shared, by whom and when, who
    at the brand looked, and the questions."""
    lanyard_certificates._require_member(user, company_id)
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    shares = {
        row.provider_id: row
        for row in (
            src_models.LanyardShare.objects.filter(profile=profile).select_related("provider", "consented_by")
            if profile
            else []
        )
    }
    requests = {
        row.provider_id: row
        for row in src_models.IntegrationRequest.objects.filter(company_id=company_id, status__isnull=False)
        .select_related("provider")
        .order_by("id")
    }
    questions = _questions([row.id for row in requests.values()])
    brands = []
    for provider_id in sorted(set(shares) | {pid for pid, row in requests.items() if questions.get(row.id)}):
        share_row = shares.get(provider_id)
        request_row = requests.get(provider_id)
        provider = share_row.provider if share_row else request_row.provider
        brands.append(
            {
                "provider_id": provider_id,
                "brand_name": lanyard_certificates._supplier_name(provider),
                "shared": bool(share_row and share_row.revoked_at is None),
                "scopes": [{"key": key, **SCOPE_DETAILS[key]} for key in (share_row.scopes if share_row else [])],
                "message": share_row.message if share_row else None,
                "shared_by": _user_label(share_row.consented_by) if share_row else None,
                "shared_at": _iso(share_row.consented_at) if share_row else None,
                "revoked_at": _iso(share_row.revoked_at) if share_row else None,
                "request_status": request_row.status if request_row else None,
                "questions": questions.get(request_row.id, []) if request_row else [],
                "access_log": _access_log(profile, provider_id) if profile and share_row else [],
            }
        )
    return {
        "brands": brands,
        "can_edit": lanyard.can_edit(user, company_id),
        "open_questions": sum(1 for b in brands for q in b["questions"] if q["state"] == "open"),
    }


def open_questions_by_provider(company_id: int) -> set[int]:
    """Brands with a question the shop hasn't answered (the Direct brands card line)."""
    return set(
        src_models.LanyardBrandQuestion.objects.filter(
            request__company_id=company_id, answered_at__isnull=True, closed_at__isnull=True
        ).values_list("request__provider_id", flat=True)
    )
