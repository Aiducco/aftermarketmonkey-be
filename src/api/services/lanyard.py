"""Lanyard: a shop's verified business profile (build step 1: Settings, Lanyard).

One profile per company, created as a Draft the first time someone opens it. Trade name, phone and website stay on
Company (shared with General Info). Each place the shop operates is a CompanyLocation (shared with Shop Locations) with
its own address, Google listing, shop type, photos and checks; the primary one must be complete to submit, the others
are verified when filled in. The profile row holds only the legal entity's new facts. Owners and Admins (UserProfile.is_company_admin) edit and submit; Members read.
"""

import datetime
import difflib
import hashlib
import logging
import re
import threading
import uuid

from cryptography import fernet
from django.conf import settings
from django.contrib.auth import models as auth_models
from django.core import signing
from django.db import IntegrityError, close_old_connections, transaction
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import lanyard_registry, lanyard_trade
from src.domain import lanyard_certificates as certificate_rules
from src.domain import lanyard_lookups
from src.integrations.services import (
    cobalt,
    google_places,
    lanyard_ai,
    lanyard_storage,
    notifications,
    smarty,
    twilio_lookup,
)

logger = logging.getLogger(__name__)

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_FOUND = "not_found"
ERROR_INVALID_FIELD = "invalid_field"
ERROR_NOT_CONFIGURED = "not_configured"
ERROR_PROVIDER = "provider_error"
ERROR_INCOMPLETE = "incomplete"
ERROR_ALREADY_SUBMITTED = "already_submitted"
ERROR_RATE_LIMITED = "rate_limited"
ERROR_OPEN_QUESTIONS = "open_questions"

PART_BUSINESS = "business"
PART_WHAT_YOU_DO = "what_you_do"
PART_LOCATION = "location"
PART_PHOTOS = "photos"
PART_CERTIFICATE = "certificate"
PARTS = [PART_BUSINESS, PART_WHAT_YOU_DO, PART_LOCATION, PART_PHOTOS, PART_CERTIFICATE]

PART_TODO = "todo"
PART_PARTIAL = "partial"
PART_DONE = "done"

DOC_RESALE_CERTIFICATE = "resale_certificate"
DOC_SALES_TAX_PERMIT = "sales_tax_permit"
DOC_EIN_LETTER = "ein_letter"
DOC_PHOTO_STOREFRONT = "photo_storefront"
DOC_PHOTO_BAYS = "photo_bays"
DOC_PHOTO_INSIDE = "photo_inside"
# CR-11: the photos for a store, a mobile installer and an online store.
DOC_PHOTO_SALES_FLOOR = "photo_sales_floor"
DOC_PHOTO_STOCK_AREA = "photo_stock_area"
DOC_PHOTO_VEHICLE = "photo_vehicle"
DOC_PHOTO_SETUP = "photo_setup"
DOC_PHOTO_INSTALL = "photo_install"
DOC_PHOTO_FULFILLMENT = "photo_fulfillment"
DOC_PHOTO_PACKING = "photo_packing"
# A resale certificate the state itself issues (FL, WA, LA, ME, MS): shared with suppliers as is.
DOC_STATE_ISSUED = "state_issued_certificate"
# The photos each kind of location shows (its shop type, CompanyLocation.location_type): (required, optional). A
# location with no type yet gets the shop-with-bays set, the one every shop had before CR-11.
PHOTO_SETS = {
    "shop_bays": ([DOC_PHOTO_STOREFRONT, DOC_PHOTO_BAYS, DOC_PHOTO_INSIDE], []),
    "retail": ([DOC_PHOTO_STOREFRONT, DOC_PHOTO_SALES_FLOOR, DOC_PHOTO_STOCK_AREA], []),
    "mobile": ([DOC_PHOTO_VEHICLE, DOC_PHOTO_SETUP, DOC_PHOTO_INSTALL], []),
    "online": ([DOC_PHOTO_FULFILLMENT, DOC_PHOTO_STOCK_AREA], [DOC_PHOTO_PACKING]),
}
DEFAULT_PHOTO_SET = "shop_bays"
# Every photo type, whatever the location (uploads, the duplicate-photo flag).
PHOTO_TYPES = [
    DOC_PHOTO_STOREFRONT,
    DOC_PHOTO_BAYS,
    DOC_PHOTO_INSIDE,
    DOC_PHOTO_SALES_FLOOR,
    DOC_PHOTO_STOCK_AREA,
    DOC_PHOTO_VEHICLE,
    DOC_PHOTO_SETUP,
    DOC_PHOTO_INSTALL,
    DOC_PHOTO_FULFILLMENT,
    DOC_PHOTO_PACKING,
]
CERTIFICATE_TYPES = [DOC_RESALE_CERTIFICATE, DOC_SALES_TAX_PERMIT]
# Which certificate: the state's own form or permit, the Multistate Tax Commission one, or the Streamlined one.
CERTIFICATE_FORMS = ["state_form", "mtc", "sst"]

DOC_UPLOADED = "uploaded"
DOC_READING = "reading"
DOC_READ = "read"
DOC_READ_FAILED = "read_failed"
DOC_CONFIRMED = "confirmed"
DOC_VERIFIED = "verified"

# The certificate fields the shop confirms, in screen order (lanyard_ai reads the same keys).
CERTIFICATE_FIELDS = [
    "document_title",
    "purchaser_name",
    "purchaser_address",
    "permit_number",
    "signed_by",
    "signed_on",
    "valid_until",
]

# Business fields that must be filled for the part to be done. The Google listing is optional ("Continue without a
# listing"); trade name, phone and website live on Company.
_BUSINESS_REQUIRED = [
    "trade_name",
    "legal_name",
    "entity_type",
    "ein_last4",
    "registration_state",
    "phone",
    "main_contact_id",
    "ap_email",
]
_ADDRESS_REQUIRED = ["address1", "city", "state", "postal_code"]

EVENT_CREATED = "profile_created"
EVENT_BUSINESS_SAVED = "business_saved"
EVENT_LISTING_LINKED = "listing_linked"
EVENT_LISTING_UNLINKED = "listing_unlinked"
EVENT_CHECK = "check_updated"
EVENT_LOCATION_SAVED = "location_saved"
EVENT_LOCATION_CREATED = "location_created"
EVENT_DOCUMENT_UPLOADED = "document_uploaded"
EVENT_DOCUMENT_READ = "document_read"
EVENT_DOCUMENT_CONFIRMED = "document_confirmed"
EVENT_TAX_DETAILS_SAVED = "tax_details_saved"
EVENT_SUBMITTED = "submitted"
EVENT_RESUBMITTED = "resubmitted"

# Check states (build plan, "Check states").
CHECK_PENDING = "pending"
CHECK_PASSED = "passed"
CHECK_NEEDS_REVIEW = "needs_review"
CHECK_VERIFIED = "verified"
CHECK_FAILED = "failed"
CHECK_NOT_PROVIDED = "not_provided"
CHECK_EXPIRED = "expired"

# Location checks (one per location): the listing and the address.
CHECK_GOOGLE_LISTING = "google_listing"
CHECK_ADDRESS = "address_commercial"
# The location's permit number looked up with the state that issued it (by a person on the state's website for
# now; a state API later). The AI only reads the certificate; it never verifies it.
CHECK_RESALE_PERMIT = "resale_permit"
PROVIDER_STATE_REGISTRY = "state_registry"
# Checked by a person on submit (from step 2, Cobalt's registry and EIN checks run here first).
CHECK_BUSINESS_REGISTRATION = "business_registration"
CHECK_EIN = "ein"
CHECK_SANCTIONS = "sanctions"
# The business phone (General Info's phone) is a landline or mobile, not an internet number: Twilio line type, a person
# for anything else (step 6).
CHECK_PHONE_LINE = "phone_line"
# The location's three photos show a real shop: a person looks (step 6). The value checked is the three photo ids, so
# a replaced photo is looked at again.
CHECK_PHOTOS = "photos"
PROVIDER_MANUAL = "manual"

# Level 2, Verified business: every one of these Passed or Verified. Business checks, plus the main location's checks;
# other locations never block.
LEVEL2_BUSINESS_CHECKS = [CHECK_BUSINESS_REGISTRATION, CHECK_EIN, CHECK_SANCTIONS, CHECK_PHONE_LINE]
LEVEL2_LOCATION_CHECKS = [CHECK_ADDRESS, CHECK_GOOGLE_LISTING, CHECK_RESALE_PERMIT, CHECK_PHOTOS]
CHECK_OK = (CHECK_PASSED, CHECK_VERIFIED)
LEVEL_HOLD_DAYS = 14

# Level 3, Verified trade: Level 2 plus the trade check, written by refresh_trade from lanyard_trade.level3_proof.
# Passed while a proof holds and there is an order in the last 90 days, or a dealer approval under 90 days old;
# Expired when the proof is there but neither holds; Not provided when there is no proof yet. Never set by a person.
CHECK_TRADE = "trade"
# People (step 6.3), written by lanyard_people; part of Level 4.
CHECK_PEOPLE_MATCH = "people_match"
CHECK_PEOPLE_SANCTIONS = "people_sanctions"
PROVIDER_AUTO = "auto"

# Level 4, Fully verified (step 6.5): Level 3 for LEVEL4_DAYS in a row, plus every one of these Passed or Verified
# (lanyard_level4 writes the website and Street View checks, lanyard_reputation the report). Like Level 2, a Level 4
# shop whose Level 4 check is back in review keeps Level 4 for LEVEL_HOLD_DAYS; a Failed one drops it to Level 3.
CHECK_WEBSITE_CONTROL = "website_control"
CHECK_STREETVIEW = "streetview_match"
CHECK_REPUTATION = "reputation"
# People sanctions isn't a Level 4 check (levels review CR-7): a possible hit opens a sanctions_possible risk flag, which
# holds every level (lanyard_flags). Website control leaves too while control is on (fixed_lists).
LEVEL4_BUSINESS_CHECKS = [CHECK_PEOPLE_MATCH, CHECK_WEBSITE_CONTROL, CHECK_REPUTATION]
LEVEL4_LOCATION_CHECKS = [CHECK_STREETVIEW]
LEVEL4_DAYS = 90

# CR-1 / CR-11. control: the shop confirmed it runs the business (a code at its own domain, or our team on a call);
# Level 2 for every type while LANYARD_CONTROL_CHECK is on (lanyard_control). online_channel: the main online channel
# checked (a website read, or our team on a marketplace page); Level 2 for an online store while LANYARD_TYPE_LEVELS is
# on, in place of the Google listing (lanyard_channels). not_needed: our team says a check doesn't apply, with a
# reason; only for a dropship-only store's photos, and it counts only while LANYARD_TYPE_LEVELS is on.
CHECK_CONTROL = "control"
CHECK_ONLINE_CHANNEL = "online_channel"
CHECK_NOT_NEEDED = "not_needed"

# Level 1, Registered (levels review, Part 0): submitted, plus these two. email_confirmed: the submitter opened the
# link we emailed at submit. can_act: an Owner or Admin can act for the business; when the last one leaves it goes to
# review and the shop keeps Level 1 for LEVEL_HOLD_DAYS, then drops to Level 0.
CHECK_EMAIL_CONFIRMED = "email_confirmed"
CHECK_CAN_ACT = "can_act"
LEVEL1_BUSINESS_CHECKS = [CHECK_EMAIL_CONFIRMED, CHECK_CAN_ACT]
EMAIL_CONFIRM_SALT = "lanyard-email-confirm"
EMAIL_CONFIRM_DAYS = 7
EMAIL_CONFIRM_SENDS_PER_HOUR = 3
EVENT_EMAIL_CONFIRM_SENT = "email_confirm_sent"
EVENT_EMAIL_CONFIRMED = "email_confirmed"
# A failed or expired check drops the level at once (no hold). A Level 2 check failed this long without a fix turns
# the status to Not verified.
CHECK_SETTLED_BAD = (CHECK_FAILED, CHECK_EXPIRED)
NOT_VERIFIED_DAYS = 14

EVENT_REQUEST_ANSWERED = "request_answered"
EVENT_LEVEL = "level_changed"
EVENT_MAIN_LOCATION = "main_location_changed"


class LanyardError(Exception):
    def __init__(self, message: str, error_code: str, status: int = 400, field: str | None = None):
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.status = status
        self.field = field


# ---------------------------------------------------------------------------------------------------------------------
# Access


def _profile_for(user: auth_models.User, company_id: int) -> src_models.UserProfile | None:
    return (
        src_models.UserProfile.objects.filter(user_id=user.id, company_id=company_id, suspended_at__isnull=True)
        .select_related("user")
        .first()
    )


def can_edit(user: auth_models.User, company_id: int) -> bool:
    """Owners and Admins edit and submit. There is no separate Owner role: both are is_company_admin."""
    user_profile = _profile_for(user, company_id)
    return bool(user_profile and user_profile.is_company_admin)


def require_editor(user: auth_models.User, company_id: int) -> None:
    """Admin check from the DB (never from the token)."""
    if not can_edit(user, company_id):
        raise LanyardError("Only an owner or admin can change Lanyard", ERROR_ADMIN_REQUIRED, 403)


# ---------------------------------------------------------------------------------------------------------------------
# Profile


def primary_location(company_id: int) -> src_models.CompanyLocation | None:
    """The shop's main address: the primary location, else the main space's, else the oldest."""
    locations = src_models.CompanyLocation.objects.filter(company_id=company_id)
    location = locations.filter(is_primary=True).order_by("id").first()
    if location:
        return location
    main_space = src_models.Space.objects.filter(company_id=company_id, is_main=True).first()
    if main_space and main_space.location_id:
        return main_space.location
    return locations.order_by("id").first()


def _flag_certificates(profile: src_models.LanyardProfile, actor, what: str, states: list[str] | None = None) -> None:
    """Signed resale certificates that no longer match need re-signing; ``what`` changed (e.g. "business address").
    Imported here: lanyard_certificates builds on this module."""
    from src.api.services import lanyard_certificates

    lanyard_certificates.flag_resign(
        profile,
        actor,
        "Your {} changed".format(what),
        states=states,
        brand_reason="their {} changed".format(what),
    )


def log_event(profile: src_models.LanyardProfile, actor: auth_models.User | None, action: str, **details) -> None:
    src_models.LanyardEvent.objects.create(profile=profile, actor=actor, action=action, details=details)


def _default_main_contact(company_id: int, user: auth_models.User) -> src_models.UserProfile | None:
    """The person opening Lanyard when they are an admin, else the company's first admin."""
    admins = src_models.UserProfile.objects.filter(
        company_id=company_id, is_company_admin=True, suspended_at__isnull=True
    ).order_by("id")
    return admins.filter(user_id=user.id).first() or admins.first()


def get_or_create_profile(company_id: int, user: auth_models.User) -> src_models.LanyardProfile:
    """The company's profile, created as a Draft on first open and pre-filled from what we already know."""
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile:
        return profile
    company = src_models.Company.objects.get(id=company_id)
    location = primary_location(company_id)
    main_contact = _default_main_contact(company_id, user)
    registration_state = state_code(location.state if location else None) or state_code(company.state_province)
    try:
        with transaction.atomic():
            profile = src_models.LanyardProfile.objects.create(
                company_id=company_id,
                main_contact=main_contact,
                registration_state=registration_state,
            )
            prefilled = []
            # Phone is shared with General Info; a shop that only ever gave one on its location starts with that.
            if not company.phone and location and location.phone:
                company.phone = location.phone
                company.save(update_fields=["phone", "updated_at"])
                prefilled.append("phone")
            log_event(
                profile,
                user,
                EVENT_CREATED,
                prefilled=prefilled,
                main_contact_id=main_contact.id if main_contact else None,
                location_id=location.id if location else None,
            )
    except IntegrityError:
        # Two first opens at once: the other request created it.
        profile = src_models.LanyardProfile.objects.get(company_id=company_id)
    return profile


# ---------------------------------------------------------------------------------------------------------------------
# Payload


def _iso(value: datetime.datetime) -> str:
    """Timestamps are naive UTC here (USE_TZ = False, TIME_ZONE = "UTC"); say so, or browsers read them as local."""
    return value.isoformat() + ("Z" if value.tzinfo is None else "")


def _member_label(user_profile: src_models.UserProfile) -> str:
    return "Admin" if user_profile.is_company_admin else "Member"


def _member_name(user_profile: src_models.UserProfile) -> str:
    user = user_profile.user
    return user.get_full_name() or user.email or user.username


def _members(company_id: int) -> list[dict]:
    rows = (
        src_models.UserProfile.objects.filter(company_id=company_id, suspended_at__isnull=True)
        .select_related("user")
        .order_by("-is_company_admin", "id")
    )
    return [
        {
            "id": row.id,
            "name": _member_name(row),
            "email": row.user.email,
            "role": "Owner" if row.is_company_admin and (row.role or "") == "owner" else _member_label(row),
        }
        for row in rows
    ]


def _document_payload(document: src_models.LanyardDocument) -> dict:
    return {
        "id": document.id,
        "type": document.type,
        "status": document.status,
        "location_id": document.location_id,
        "state": document.state,
        "form": document.form,
        "number": document.number,
        "expires_on": document.expires_on.isoformat() if document.expires_on else None,
        "file_name": document.file_name,
        "mime": document.mime,
        "size": document.size,
        "extracted": document.extracted or None,
        "created_at": _iso(document.created_at),
        # Short-lived (lanyard_storage.LINK_TTL_SECONDS); the screen asks GET /lanyard/documents/<id>/file/ again.
        "file_url": lanyard_storage.link(document.file_key, document.file_name),
    }


def _business_payload(profile: src_models.LanyardProfile, company: src_models.Company) -> dict:
    """The legal entity: it may be registered in a different state from where it operates."""
    return {
        "trade_name": company.name or None,
        "legal_name": profile.legal_name,
        "entity_type": profile.entity_type,
        "ein_last4": profile.ein_last4,
        "registration_state": profile.registration_state,
        "dba_names": profile.dba_names or [],
        "founded_year": profile.founded_year,
        "website": company.website,
        "phone": company.phone,
        "main_contact_id": profile.main_contact_id,
        "ap_email": profile.ap_email,
    }


def company_locations(company_id: int) -> list[src_models.CompanyLocation]:
    """Every Shop Location of the company, the primary one first."""
    primary = primary_location(company_id)
    others = src_models.CompanyLocation.objects.filter(company_id=company_id).order_by("id")
    if primary is None:
        return list(others)
    return [primary] + list(others.exclude(id=primary.id))


def _check_payload(
    check: src_models.LanyardCheck,
    submitted_at: datetime.datetime | None = None,
    profile: src_models.LanyardProfile | None = None,
) -> dict:
    """What the shop sees of a check: status, when, where the answer came from and what it found, and the note meant
    for it. Never the evidence itself or the internal note (lanyard_sources). `changed`: the checked value changed
    after the last submit, so we check it again."""
    from src.api.services import lanyard_sources  # imports this module

    return {
        "status": check.status,
        "changed": bool(check.changed_at and submitted_at and check.changed_at >= submitted_at),
        "checked_at": _iso(check.checked_at) if check.checked_at else None,
        "verified_by_team": lanyard_sources.verified_by_team(check),
        "source_label": lanyard_sources.source_label(profile or check.profile, check),
        "result_summary": lanyard_sources.result_summary(check),
        "details": lanyard_sources.details(check),
        "note": check.note_to_shop,
        # A scheduled re-check found something different (lanyard_alerts): the Overview lists it as a to-do. Never for
        # sanctions, which the shop only sees as in review.
        "found_on_recheck": bool(
            check.check_key not in (CHECK_SANCTIONS, CHECK_PEOPLE_SANCTIONS)
            and check.status == CHECK_NEEDS_REVIEW
            and check.changed_at
            and check.last_rechecked_at
            and check.changed_at >= check.last_rechecked_at
        ),
    }


def required_photo_types(location_type: str | None) -> list[str]:
    """The photos a location of this shop type must show."""
    return PHOTO_SETS.get(location_type or DEFAULT_PHOTO_SET, PHOTO_SETS[DEFAULT_PHOTO_SET])[0]


def photo_slots(location_type: str | None) -> list[dict]:
    """The photo slots the location screen shows, in order: [{type, required}]."""
    required, optional = PHOTO_SETS.get(location_type or DEFAULT_PHOTO_SET, PHOTO_SETS[DEFAULT_PHOTO_SET])
    return [{"type": kind, "required": True} for kind in required] + [
        {"type": kind, "required": False} for kind in optional
    ]


def _location_status(location: dict) -> tuple[str, list[str]]:
    """Address and shop type, and for the primary location its required photos (optional elsewhere)."""
    keys = _ADDRESS_REQUIRED + ["location_type"]
    missing = [key for key in keys if not location.get(key)]
    total = len(keys)
    if location["is_primary"]:
        photo_types = {photo["type"] for photo in location["photos"]}
        required = required_photo_types(location.get("location_type"))
        missing += [photo_type for photo_type in required if photo_type not in photo_types]
        total += len(required)
    return _part_status(total - len(missing), total), missing


def _location_payload(
    location: src_models.CompanyLocation,
    is_primary: bool,
    documents: list[src_models.LanyardDocument],
    checks: list[src_models.LanyardCheck],
    submitted_at: datetime.datetime | None = None,
    profile: src_models.LanyardProfile | None = None,
) -> dict:
    # Newest photo of each kind wins; older files stay for the record.
    photos = []
    seen_photo_types = set()
    # Only the photos its shop type takes: a bays photo stays on file but leaves the screen once it's a store.
    slot_types = [slot["type"] for slot in photo_slots(location.location_type)]
    for document in documents:
        if document.location_id == location.id and document.type in slot_types:
            if document.type not in seen_photo_types:
                seen_photo_types.add(document.type)
                photos.append(_document_payload(document))
    payload = {
        "id": location.id,
        "label": location.label,
        "is_primary": is_primary,
        "address1": location.address1 or None,
        "address2": location.address2,
        "city": location.city or None,
        "state": location.state or None,
        "postal_code": location.postal_code or None,
        "country": location.country,
        "location_type": location.location_type,
        "photo_slots": photo_slots(location.location_type),
        "google_place_id": location.google_place_id,
        "google_place": location.google_place,
        "address_type": location.address_type,
        "is_mailbox": location.is_mailbox,
        "address_checked_at": _iso(location.address_checked_at) if location.address_checked_at else None,
        "facts": _location_facts(profile, location.id),
        "photos": photos,
        "checks": {
            check.check_key: _check_payload(check, submitted_at, profile)
            for check in checks
            if check.location_id == location.id
        },
    }
    payload["status"], payload["missing"] = _location_status(payload)
    return payload


def _location_facts(profile: src_models.LanyardProfile | None, location_id: int) -> dict:
    """The location's facts from providers (its Google hours and type); none before there's a profile."""
    if profile is None:
        return {}
    from src.api.services import lanyard_facts  # imports this module

    return lanyard_facts.location_payload(profile, location_id)


def _part_status(filled: int, required: int) -> str:
    if filled >= required:
        return PART_DONE
    return PART_PARTIAL if filled else PART_TODO


def _line_street_key(address: str | None) -> str:
    """The street number and ZIP of a one-line address ("2420 W Buckeye Rd, Phoenix, AZ 85009")."""
    words = re.sub(r"[^a-z0-9 ]+", " ", (address or "").lower()).split()
    number = words[0] if words and words[0].isdigit() else ""
    zips = re.findall(r"\b(\d{5})(?:-\d{4})?\b", address or "")
    return "{}|{}".format(number, zips[-1] if zips else "")


def _certificate_marks(
    document: src_models.LanyardDocument, profile: src_models.LanyardProfile, location: dict | None
) -> dict:
    """Per field: the value to show (confirmed, else read), how sure the read was, and a match mark for the shop."""
    extracted = document.extracted or {}
    read = extracted.get("fields") or {}
    confirmed = extracted.get("confirmed") or {}
    company = profile.company
    fields = {}
    for key in CERTIFICATE_FIELDS:
        read_field = read.get(key) or {}
        value = confirmed[key] if key in confirmed else read_field.get("value")
        confidence = None if key in confirmed else read_field.get("confidence")
        mark, note = None, None
        if key == "purchaser_name" and value:
            if _names_match(value, company.name, profile.legal_name, *(profile.dba_names or [])):
                mark, note = "ok", "Matches your legal name"
            else:
                mark, note = "warn", "Different from your legal name"
        elif key == "purchaser_address" and value:
            line_key = _line_street_key(value)
            if location and line_key != "|" and _street_key(location["address1"], location["postal_code"]) == line_key:
                mark, note = "ok", "Matches this location"
            else:
                mark, note = "warn", "Not this location's address"
        elif key == "valid_until" and value:
            try:
                expired = datetime.date.fromisoformat(value) < timezone.now().date()
            except ValueError:
                expired = False
            if expired:
                mark, note = "warn", "Expired"
        if mark is None and confidence:
            mark, note = ("ok", "Read clearly") if confidence == "high" else ("warn", "Please check")
        fields[key] = {"value": value, "confidence": confidence, "mark": mark, "note": note}
    read_state = (read.get("issuing_state") or {}).get("value")
    return {
        "fields": fields,
        "read_state": read_state,
        "state_matches": (read_state or "").upper() == (document.state or "").upper() if read_state else None,
        "is_certificate": extracted.get("is_certificate"),
        "read_error": extracted.get("error"),
    }


def _certificates(profile: src_models.LanyardProfile, documents: list, locations: list[dict]) -> list[dict]:
    """The newest certificate for each location, with the fields to confirm and their match marks."""
    by_id = {location["id"]: location for location in locations}
    newest = {}
    for document in documents:
        if document.type in CERTIFICATE_TYPES and document.location_id in by_id:
            newest.setdefault(document.location_id, document)
    return [
        {**_document_payload(document), **_certificate_marks(document, profile, by_id[location_id])}
        for location_id, document in newest.items()
    ]


def _certificate_locations(locations: list[dict], certificates: list[dict]) -> list[dict]:
    """Each location's certificate: the primary location's is required to submit, the others are optional and each
    shows its own status, with its own permit lookup."""
    by_location = {certificate["location_id"]: certificate for certificate in certificates}
    entries = []
    for location in locations:
        certificate = by_location.get(location["id"])
        entries.append(
            {
                "location_id": location["id"],
                "label": location["label"],
                "state": location["state"],
                "required": location["is_primary"],
                "certificate_id": certificate["id"] if certificate else None,
                "status": certificate["status"] if certificate else None,
                "permit_check": location["checks"].get(CHECK_RESALE_PERMIT),
            }
        )
    return entries


def _tax_registration(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation
) -> src_models.LanyardTaxRegistration:
    registration, _ = src_models.LanyardTaxRegistration.objects.get_or_create(
        profile=profile, location=location, defaults={"state": (location.state or "").upper()}
    )
    return registration


def _tax_details(profile: src_models.LanyardProfile, locations: list[dict], documents: list) -> dict:
    """Tax details for resale certificates: each location's permit and our check of it, and per state whether
    certificates can be made yet (a location there has its permit check Passed or Verified)."""
    registrations = {row.location_id: row for row in profile.tax_registrations.all()}
    documents_by_id = {document.id: document for document in documents}
    rows, states = [], {}
    for location in locations:
        registration = registrations.get(location["id"])
        state = (location["state"] or "").upper()
        check = location["checks"].get(CHECK_RESALE_PERMIT)
        state_issued_document = (
            documents_by_id.get(registration.state_issued_document_id)
            if registration and registration.state_issued_document_id
            else None
        )
        rows.append(
            {
                "location_id": location["id"],
                "label": location["label"],
                "state": state or None,
                "permit_number": registration.permit_number if registration else None,
                "proof_document_id": registration.proof_document_id if registration else None,
                "permit_check": check,
                "state_issues_certificate": certificate_rules.is_state_issued(state),
                "state_issued_name": certificate_rules.STATE_ISSUED_STATES.get(state),
                "state_issued_document": (_document_payload(state_issued_document) if state_issued_document else None),
            }
        )
        if not state:
            continue
        entry = states.setdefault(
            state, {"state": state, "location_ids": [], "permit_numbers": [], "validated": False, "checking": False}
        )
        entry["location_ids"].append(location["id"])
        if registration and registration.permit_number and registration.permit_number not in entry["permit_numbers"]:
            entry["permit_numbers"].append(registration.permit_number)
        status = (check or {}).get("status")
        if status in CHECK_OK:
            entry["validated"] = True
        elif registration and registration.permit_number:
            entry["checking"] = True
    for entry in states.values():
        entry["checking"] = entry["checking"] and not entry["validated"]
        # Locations in one state share its permit; more than one number is worth a look.
        entry["numbers_differ"] = len(entry["permit_numbers"]) > 1
    primary_type = locations[0]["location_type"] if locations else None
    return {
        "business_type": profile.resale_business_type,
        "items_description": profile.resale_items_description,
        "business_type_default": certificate_rules.default_business_type(primary_type),
        "items_description_default": certificate_rules.DEFAULT_ITEMS_DESCRIPTION,
        "locations": rows,
        "states": sorted(states.values(), key=lambda entry: entry["state"]),
        "signers": [member for member in _members(profile.company_id) if member["role"] in ("Owner", "Admin")],
    }


def _parts(
    business: dict,
    locations: list[dict],
    certificate_locations: list[dict],
    profile: src_models.LanyardProfile | None = None,
    facts: dict | None = None,
) -> list[dict]:
    """Business, What you do, the primary location (address and shop type), its photos, and its certificate. What you
    do is optional for a profile submitted before it shipped (a to-do on the Overview, not a blocker)."""
    from src.api.services import lanyard_facts  # imports this module

    business_missing = [key for key in _BUSINESS_REQUIRED if not business.get(key)]
    business_filled = [key for key in _BUSINESS_REQUIRED if business.get(key)]

    primary = locations[0] if locations else None
    location_keys = _ADDRESS_REQUIRED + ["location_type"]
    location_missing = [key for key in location_keys if not (primary or {}).get(key)]
    photo_types = {photo["type"] for photo in (primary or {}).get("photos", [])}
    required_photos = required_photo_types((primary or {}).get("location_type"))
    photos_missing = [photo_type for photo_type in required_photos if photo_type not in photo_types]
    what_missing = lanyard_facts.missing(profile, facts) if profile is not None else []
    what_total = len(lanyard_facts.REQUIRED) + sum(1 for key in what_missing if key not in lanyard_facts.REQUIRED)

    required = [entry for entry in certificate_locations if entry["required"]]
    certificate_done = any(entry["status"] in (DOC_CONFIRMED, DOC_VERIFIED) for entry in required)
    started = any(entry["status"] for entry in required)
    certificate_status = PART_DONE if certificate_done else (PART_PARTIAL if started else PART_TODO)

    return [
        {
            "key": PART_BUSINESS,
            "status": _part_status(len(business_filled), len(_BUSINESS_REQUIRED)),
            "missing": business_missing,
        },
        {
            "key": PART_WHAT_YOU_DO,
            "status": _part_status(what_total - len(what_missing), what_total),
            "missing": what_missing,
            # Already submitted (before What you do shipped): a to-do, not needed to send it again.
            "optional": bool(profile is not None and profile.submitted_at),
        },
        {
            "key": PART_LOCATION,
            "status": _part_status(len(location_keys) - len(location_missing), len(location_keys)),
            "missing": location_missing,
        },
        {
            "key": PART_PHOTOS,
            "status": _part_status(len(required_photos) - len(photos_missing), len(required_photos)),
            "missing": photos_missing,
        },
        {
            "key": PART_CERTIFICATE,
            "status": certificate_status,
            "missing": [] if certificate_done else ["certificate"],
        },
    ]


def _prefilled(business: dict, locations: list[dict], company: src_models.Company, profile) -> list[dict]:
    """What came from elsewhere, and from where (Overview's "Filled in for you")."""
    items = []
    if business.get("trade_name") or business.get("phone") or business.get("website"):
        items.append({"key": "trade_name_phone_website", "source": "general_info"})
    if locations:
        items.append({"key": "address", "source": "shop_locations"})
    elif company.city:
        items.append({"key": "address", "source": "signup"})
    if any(location["google_place_id"] for location in locations):
        items.append({"key": "google_listing", "source": "google"})
    if profile.main_contact_id:
        items.append({"key": "main_contact", "source": "members"})
    return items


def profile_payload(profile: src_models.LanyardProfile, user: auth_models.User) -> dict:
    company = profile.company
    documents = list(profile.documents.order_by("-created_at", "-id"))
    checks = list(profile.checks.all())
    locations = [
        _location_payload(location, index == 0, documents, checks, profile.submitted_at, profile)
        for index, location in enumerate(company_locations(profile.company_id))
    ]
    certificates = _certificates(profile, documents, locations)
    certificate_locations = _certificate_locations(locations, certificates)
    ein_letter_row = next((document for document in documents if document.type == DOC_EIN_LETTER), None)

    business = _business_payload(profile, company)
    from src.api.services import (  # import this module
        lanyard_channels,
        lanyard_control,
        lanyard_facts,
        lanyard_links,
    )

    facts = lanyard_facts.payload(profile)
    parts = _parts(business, locations, certificate_locations, profile, facts)
    submitted_by = profile.submitted_by
    return {
        "id": profile.id,
        "status": profile.status,
        "level": profile.level,
        "can_edit": can_edit(user, profile.company_id),
        "company_name": company.name,
        "business": business,
        "locations": locations,
        # What sign-up gave us, to start the first location when the shop has none.
        "signup_address": {
            "city": company.city or None,
            "state": state_code(company.state_province),
            "postal_code": company.postal_code or None,
        },
        # Newest certificate per location, and each location's certificate status (the primary's is required).
        "certificates": certificates,
        "certificate_locations": certificate_locations,
        "tax_details": _tax_details(profile, locations, documents),
        "ein_letter": _document_payload(ein_letter_row) if ein_letter_row else None,
        "parts": parts,
        "parts_done": sum(1 for part in parts if part["status"] == PART_DONE),
        "prefilled": _prefilled(business, locations, company, profile),
        "members": _members(profile.company_id),
        "people": _people_payload(profile),
        "facts": facts,
        "channels": lanyard_channels.payload(profile),
        "related": lanyard_links.payload(profile),
        # CR-1: "Confirm you run this business" (the control check), while LANYARD_CONTROL_CHECK is on.
        "control": lanyard_control.payload(profile),
        # The type-based Level 2 rules (CR-11) are on: an online store needs no Google listing, and so on.
        "type_levels": bool(getattr(settings, "LANYARD_TYPE_LEVELS", False)),
        "checks": {
            check.check_key: _check_payload(check, profile.submitted_at, profile)
            for check in checks
            if check.location_id is None and check.check_key != CHECK_TRADE
        },
        "trade": _trade_payload(profile, checks),
        "updated_at": _iso(profile.updated_at),
        "submitted_at": _iso(profile.submitted_at) if profile.submitted_at else None,
        "submitted_by_name": (submitted_by.get_full_name() or submitted_by.email) if submitted_by else None,
        "started": profile.events.exclude(action=EVENT_CREATED).exists(),
        # What our reviewer asked for: open ones first, then the answered ones still waiting for us.
        "requests": [
            _request_payload(request)
            for request in profile.requests.filter(closed_at__isnull=True).select_related("check_item")
        ],
        "level2_missing": level2_missing(profile, checks),
        "level4": _level4_payload(profile, checks),
        "ladder": _ladder(profile, checks),
        "submit": _submit_payload(profile, checks),
        # A risk flag is open (lanyard_flags): the shop only sees that we're checking something, never what.
        "under_check": profile.risk_flags.filter(status=src_models.LanyardRiskFlag.STATUS_OPEN).exists(),
        "level_changed_at": _iso(profile.level_changed_at) if profile.level_changed_at else None,
        # CR-9: business age from the state registry's formation date (None until a registry answer gave one).
        "business_age": lanyard_registry.business_age(profile),
    }


def _fix_first(profile: src_models.LanyardProfile, checks: list) -> list[dict]:
    """The Level 2 checks we failed (or that expired) and that the shop hasn't changed since: what it must fix before
    it can send its Lanyard for review again."""
    by_key = {(check.location_id, check.check_key): check for check in checks}
    labels = {location.id: location.label for location in company_locations(profile.company_id)}
    items = []
    for item in level2_missing(profile, checks):
        if item["status"] not in CHECK_SETTLED_BAD:
            continue
        check = by_key.get((item["location_id"], item["check_key"]))
        items.append(
            {
                "key": item["check_key"],
                "location_id": item["location_id"],
                "label": CHECK_LABELS.get(item["check_key"], item["check_key"]),
                "where": labels.get(item["location_id"], "Business") if item["location_id"] else "Business",
                "status": item["status"],
                "note": check.note_to_shop if check else None,
            }
        )
    return items


def _submit_payload(profile: src_models.LanyardProfile, checks: list) -> dict:
    """What Review and submit needs beyond the parts: questions still to answer, what to fix before sending it for
    review again (Not verified), the Level 1 checks that keep a submitted shop at Level 0, and the last resubmit."""
    resubmitted = profile.events.filter(action=EVENT_RESUBMITTED).order_by("-at").first()
    fix_first = _fix_first(profile, checks) if profile.submitted_at else []
    return {
        "open_questions": profile.requests.filter(answered_at__isnull=True, closed_at__isnull=True).count(),
        "fix_first": fix_first,
        "can_resubmit": profile.status == src_models.LanyardProfile.STATUS_NOT_VERIFIED and not fix_first,
        "level1_missing": [
            {"key": item["check_key"], "label": CHECK_LABELS.get(item["check_key"], item["check_key"])}
            for item in (level1_missing(profile, checks) if profile.submitted_at else [])
        ],
        "resubmitted_at": _iso(resubmitted.at) if resubmitted else None,
    }


def _ladder(profile: src_models.LanyardProfile, checks: list) -> list[dict]:
    from src.api.services import lanyard_levels  # imports this module

    return lanyard_levels.ladder(profile, checks)


def _level4_payload(profile: src_models.LanyardProfile, checks: list) -> dict:
    """Where the shop stands on Level 4: days at Level 3 and what's still open. Risk flags and the report's content
    are never shown to the shop."""
    from src.api.services import lanyard_level4  # imports this module

    return {
        "days_at_level3": level4_days(profile),
        "days_needed": LEVEL4_DAYS,
        "level3_since": _iso(profile.level3_since) if profile.level3_since else None,
        "hold_until": _iso(profile.level4_hold_until) if profile.level4_hold_until else None,
        "missing": level4_missing(profile, checks) if profile.level >= 3 else [],
        "website": lanyard_level4.website_payload(profile),
    }


def _people_payload(profile: src_models.LanyardProfile) -> list[dict]:
    """The owners and officers the shop declared (Lanyard People)."""
    return [
        {
            "id": person.id,
            "full_name": person.full_name,
            "title": person.title,
            "is_owner": person.is_owner,
            "is_officer": person.is_officer,
            "ownership_percent": person.ownership_percent,
            "email": person.email,
        }
        for person in profile.people.order_by("id")
    ]


def _trade_payload(profile: src_models.LanyardProfile, checks: list) -> dict:
    """Level 3 for the Overview: the trade check (refresh_trade keeps it current) and whether the mailbox needs a
    reconnect. proof is lanyard_trade.level3_proof as of checked_at."""
    check = trade_check(profile, checks)
    connection = src_models.LanyardEmailConnection.objects.filter(company_id=profile.company_id).first()
    return {
        "status": check.status if check else None,
        "checked_at": _iso(check.checked_at) if check and check.checked_at else None,
        "proof": check.evidence if check else None,
        "current_days": lanyard_trade.CURRENT_DAYS,
        "email_status": connection.status if connection else None,
    }


def get_profile(company_id: int, user: auth_models.User) -> dict:
    profile = get_or_create_profile(company_id, user)
    if profile.submitted_at is not None and trade_check(profile) is None:
        # First look after step 4 shipped: work out the trade check now rather than wait for the daily run.
        refresh_trade(profile, None)
    return profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# EIN


def _fernet() -> fernet.Fernet:
    key = getattr(settings, "LANYARD_FERNET_KEY", "")
    if not key:
        raise LanyardError("We can't store an EIN right now. Please try again later.", ERROR_NOT_CONFIGURED, 503)
    return fernet.Fernet(key.encode() if isinstance(key, str) else key)


def _normalize_ein(raw: str) -> str:
    digits = re.sub(r"\D", "", raw or "")
    if len(digits) != 9:
        raise LanyardError("An EIN has 9 digits, like 12-3456789", ERROR_INVALID_FIELD, 400, field="ein")
    return digits


# ---------------------------------------------------------------------------------------------------------------------
# Business


def _clean(value: str | None) -> str | None:
    if value is None:
        return None
    return value.strip() or None


def _phone_digits(value: str | None) -> str:
    return re.sub(r"\D", "", value or "")


def update_business(company_id: int, user: auth_models.User, data: dict) -> dict:
    """Saves the Business section. Trade name, phone and website go to Company (shared with General Info); the rest
    to the profile. Fields not sent are left as they are."""
    require_editor(user, company_id)
    since = timezone.now()
    profile = get_or_create_profile(company_id, user)
    company = profile.company
    changed = []

    if "phone" in data:
        phone = _clean(data["phone"])
        if phone and len(_phone_digits(phone)) < 10:
            raise LanyardError("Enter a phone number with area code", ERROR_INVALID_FIELD, 400, field="phone")
    if "main_contact_id" in data and data["main_contact_id"] is not None:
        if not src_models.UserProfile.objects.filter(
            id=data["main_contact_id"], company_id=company_id, suspended_at__isnull=True
        ).exists():
            raise LanyardError("Pick someone from your team", ERROR_INVALID_FIELD, 400, field="main_contact_id")
    ein_digits = _normalize_ein(data["ein"]) if _clean(data.get("ein")) else None

    with transaction.atomic():
        company_fields = []
        if "trade_name" in data and _clean(data["trade_name"]) and _clean(data["trade_name"]) != company.name:
            company.name = _clean(data["trade_name"])
            company_fields.append("name")
        for key in ("phone", "website"):
            if key in data and _clean(data[key]) != getattr(company, key):
                setattr(company, key, _clean(data[key]))
                company_fields.append(key)
        if company_fields:
            company.save(update_fields=company_fields + ["updated_at"])
            changed += ["trade_name" if key == "name" else key for key in company_fields]

        for key in ("legal_name", "entity_type", "ap_email"):
            if key in data and _clean(data[key]) != getattr(profile, key):
                setattr(profile, key, _clean(data[key]))
                changed.append(key)
        if "registration_state" in data:
            state = (_clean(data["registration_state"]) or "").upper() or None
            if state != profile.registration_state:
                profile.registration_state = state
                changed.append("registration_state")
        if "founded_year" in data and data["founded_year"] != profile.founded_year:
            profile.founded_year = data["founded_year"]
            changed.append("founded_year")
        if "main_contact_id" in data and data["main_contact_id"] != profile.main_contact_id:
            profile.main_contact_id = data["main_contact_id"]
            changed.append("main_contact_id")
        if "dba_names" in data:
            dba_names = _clean_dba_names(data["dba_names"], profile.legal_name, company.name)
            if dba_names != (profile.dba_names or []):
                profile.dba_names = dba_names
                changed.append("dba_names")
        if ein_digits and ein_digits != _decrypt_ein(profile):
            from src.api.services import lanyard_flags  # imports this module

            profile.ein_encrypted = _fernet().encrypt(ein_digits.encode()).decode()
            profile.ein_last4 = ein_digits[-4:]
            profile.ein_hash = lanyard_flags.ein_hash(ein_digits)
            changed.append("ein")
        profile.save()

        # Listing checks compare names; a new trade or legal name runs them again on the stored listings (no call).
        if {"trade_name", "legal_name", "dba_names"} & set(changed):
            for location in company_locations(company_id):
                if location.google_place:
                    _run_listing_check(profile, location, location.google_place)
        if "phone" in changed and profile.submitted_at:
            _run_phone_check(profile)
        if "website" in changed:
            from src.api.services import lanyard_level4  # imports this module

            lanyard_level4.sync_website_check(profile, only_if_exists=True)
            from src.api.services import lanyard_control  # imports this module

            lanyard_control.sync_domain(profile)
        # After submit, a new legal name, entity, state or EIN goes back to a person.
        if profile.submitted_at and {"legal_name", "entity_type", "registration_state", "ein"} & set(changed):
            _queue_business_checks(profile)
        # The buyer's name on a certificate is the legal name, else the trade name.
        if "legal_name" in changed or ("trade_name" in changed and not profile.legal_name):
            _flag_certificates(profile, user, "business name")
        log_event(profile, user, EVENT_BUSINESS_SAVED, fields=changed)
    _refresh_flags(profile)
    _report_changes(profile, since, user)
    return profile_payload(profile, user)


def _refresh_flags(profile: src_models.LanyardProfile) -> None:
    """Risk flags compare this profile with other accounts (lanyard_flags); never breaks the save."""
    from src.api.services import lanyard_flags  # imports this module

    lanyard_flags.refresh(profile)


DBA_NAMES_MAX = 5


def _clean_dba_names(raw: list | None, legal_name: str | None, trade_name: str | None) -> list[str]:
    """Up to 5 other names the business trades as: trimmed, no duplicates, none equal to the legal or trade name."""
    if raw is None:
        return []
    names: list[str] = []
    taken = {_name_key(legal_name), _name_key(trade_name)} - {""}
    for value in raw:
        name = _clean(value if isinstance(value, str) else None)
        if not name:
            continue
        key = _name_key(name)
        if key and key not in taken:
            taken.add(key)
            names.append(name[:255])
    if len(names) > DBA_NAMES_MAX:
        raise LanyardError(
            "Add up to {} other names".format(DBA_NAMES_MAX), ERROR_INVALID_FIELD, 400, field="dba_names"
        )
    return names


def _decrypt_ein(profile: src_models.LanyardProfile) -> str:
    if not profile.ein_encrypted:
        return ""
    try:
        return _fernet().decrypt(profile.ein_encrypted.encode()).decode()
    except (fernet.InvalidToken, LanyardError):
        return ""


# ---------------------------------------------------------------------------------------------------------------------
# Google listing


def search_places(company_id: int, user: auth_models.User, query: str, session_token: str) -> dict:
    require_editor(user, company_id)
    if not google_places.is_configured():
        return {"available": False, "suggestions": []}
    query = (query or "").strip()
    if len(query) < 3:
        return {"available": True, "suggestions": []}
    try:
        return {"available": True, "suggestions": google_places.autocomplete(query, session_token)}
    except google_places.GooglePlacesError as e:
        raise LanyardError(str(e), ERROR_PROVIDER, 502)


_NAME_SUFFIXES = {"llc", "inc", "corp", "corporation", "co", "company", "ltd", "lp", "llp", "pllc", "the"}


def _name_key(name: str | None) -> str:
    words = re.sub(r"[^a-z0-9 ]+", " ", (name or "").lower()).split()
    return " ".join(word for word in words if word not in _NAME_SUFFIXES)


def _names_match(listing_name: str, *names: str | None) -> bool:
    listing_key = _name_key(listing_name)
    for name in names:
        key = _name_key(name)
        if not key or not listing_key:
            continue
        if key in listing_key or listing_key in key:
            return True
        if difflib.SequenceMatcher(None, key, listing_key).ratio() >= 0.75:
            return True
    return False


def _street_key(address1: str | None, postal_code: str | None) -> str:
    words = re.sub(r"[^a-z0-9 ]+", " ", (address1 or "").lower()).split()
    number = words[0] if words and words[0].isdigit() else ""
    return "{}|{}".format(number, (postal_code or "")[:5])


def _write_check(
    profile: src_models.LanyardProfile,
    location_id: int | None,
    check_key: str,
    defaults: dict,
    mark_changed: bool = True,
) -> src_models.LanyardCheck:
    """Writes one check. After submit, a check whose checked value changes, or that is new, is marked changed: the
    shop sees "Changed, we'll check it again" and our staff hear about it (see _report_changes). `mark_changed=False`
    is for checks that settle themselves and that no person looks at (the Level 1 email and can-act on submit)."""
    existing = src_models.LanyardCheck.objects.filter(
        profile=profile, location_id=location_id, check_key=check_key
    ).first()
    submitted = profile.status != src_models.LanyardProfile.STATUS_DRAFT and profile.submitted_at is not None
    if mark_changed and submitted and (existing is None or existing.value_checked != defaults.get("value_checked")):
        defaults = {**defaults, "changed_at": timezone.now()}
    check, _ = src_models.LanyardCheck.objects.update_or_create(
        profile=profile, location_id=location_id, check_key=check_key, defaults=defaults
    )
    return check


def _report_changes(
    profile: src_models.LanyardProfile,
    since: datetime.datetime,
    user: auth_models.User,
    resent_check_ids: list[int] | None = None,
) -> None:
    """After an edit to a submitted Lanyard: one staff notice listing the checks it sent back (none if nothing did).
    Open requests about a changed check, or about one the shop re-sent (`resent_check_ids`, e.g. a clearer copy of
    the same certificate), count as answered; then the level and status follow the checks again."""
    if profile.status == src_models.LanyardProfile.STATUS_DRAFT or profile.submitted_at is None:
        return
    check_ids = list(profile.checks.filter(changed_at__gte=since).values_list("id", flat=True))
    answered = _answer_requests_by_change(profile, user, check_ids + list(resent_check_ids or []))
    if not check_ids and not answered:
        return
    compute_level(profile, user)
    if check_ids:
        transaction.on_commit(lambda: _notify_change_in_background(profile.id, check_ids))
    elif answered:
        transaction.on_commit(lambda: _notify_change_in_background(profile.id, list(resent_check_ids or [])))


def _answer_requests_by_change(profile: src_models.LanyardProfile, user: auth_models.User, check_ids: list[int]) -> int:
    """Open requests about these checks are answered by the change itself."""
    if not check_ids:
        return 0
    now = timezone.now()
    requests = list(
        profile.requests.filter(check_item_id__in=check_ids, answered_at__isnull=True, closed_at__isnull=True)
    )
    for request in requests:
        request.answered_at = now
        request.answered_by = user
        request.save(update_fields=["answered_at", "answered_by"])
        log_event(profile, user, EVENT_REQUEST_ANSWERED, request_id=request.id, by_change=True)
    return len(requests)


def _run_listing_check(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation, place: dict
) -> src_models.LanyardCheck:
    """Google listing at that address, open (Level 2), per location: open, the location's address and a name like the
    trade or legal name passes; anything else goes to our review with a note, and never blocks the shop."""
    from src.api.services import lanyard_facts  # imports this module

    lanyard_facts.write_google(profile, location, place)
    status, value, evidence, note = _listing_result(profile, location, place)
    check = _write_check(
        profile,
        location.id,
        CHECK_GOOGLE_LISTING,
        {
            "level": 2,
            "status": status,
            "provider": "google_places",
            "value_checked": value,
            "evidence": evidence,
            "checked_at": timezone.now(),
            "note_to_shop": note,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_GOOGLE_LISTING, location_id=location.id, status=status)
    return check


def _listing_result(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation, place: dict
) -> tuple[str, dict, dict, str | None]:
    """(status, value checked, evidence, note to the shop) for a Google listing answer."""
    company = profile.company
    parts = place.get("address_parts") or {}
    is_open = place.get("business_status") == "OPERATIONAL"
    name_ok = _names_match(place.get("name"), company.name, profile.legal_name, *(profile.dba_names or []))
    address_known = bool(location.address1)
    address_ok = (not address_known) or _street_key(location.address1, location.postal_code) == _street_key(
        parts.get("address1"), parts.get("postal_code")
    )
    notes = []
    if not is_open:
        notes.append("Google shows this listing as not open.")
    if not name_ok:
        notes.append("The name on Google is different from your business name.")
    if not address_ok:
        notes.append("The address on Google is different from this address.")
    status = CHECK_PASSED if (is_open and name_ok and address_ok) else CHECK_NEEDS_REVIEW
    value = {
        "place_id": place.get("place_id"),
        "trade_name": company.name,
        "legal_name": profile.legal_name,
        "address1": location.address1,
        "postal_code": location.postal_code,
    }
    evidence = {
        "name": place.get("name"),
        "address": place.get("address"),
        "business_status": place.get("business_status"),
        "name_matches": name_ok,
        "address_matches": address_ok if address_known else None,
    }
    return status, value, evidence, " ".join(notes) or None


def _location_for(company_id: int, location_id: int) -> src_models.CompanyLocation:
    location = src_models.CompanyLocation.objects.filter(id=location_id, company_id=company_id).first()
    if location is None:
        raise LanyardError("Location not found", ERROR_NOT_FOUND, 404)
    return location


def _place_details(place_id: str, session_token: str | None) -> dict:
    if not google_places.is_configured():
        raise LanyardError("Business search isn't available yet", ERROR_NOT_CONFIGURED, 503)
    try:
        return google_places.details(place_id, session_token)
    except google_places.GooglePlacesError as e:
        raise LanyardError(str(e), ERROR_PROVIDER, 502)


def _require_unlinked(company_id: int, place_id: str, location_id: int | None = None) -> None:
    """One listing belongs to one place: the same listing on two locations would make both checks meaningless."""
    other = (
        src_models.CompanyLocation.objects.filter(company_id=company_id, google_place_id=place_id)
        .exclude(id=location_id)
        .first()
    )
    if other:
        raise LanyardError(
            "That listing is already linked to {}".format(other.label), ERROR_INVALID_FIELD, 400, field="place_id"
        )


def _fill_company_from_place(company: src_models.Company, place: dict) -> list[str]:
    """Website and phone, shared with General Info, when the company has none yet."""
    filled = []
    if not company.website and place.get("website"):
        company.website = place["website"]
        filled.append("website")
    if not company.phone and place.get("phone"):
        company.phone = place["phone"]
        filled.append("phone")
    if filled:
        company.save(update_fields=filled + ["updated_at"])
    return filled


def set_listing(
    company_id: int, user: auth_models.User, location_id: int, place_id: str, session_token: str | None
) -> dict:
    """Links a location's Google listing: stores it on the location, fills the company's website and phone when
    empty, and runs the listing check for that location."""
    require_editor(user, company_id)
    since = timezone.now()
    location = _location_for(company_id, location_id)
    _require_unlinked(company_id, place_id, location.id)
    profile = get_or_create_profile(company_id, user)
    place = _place_details(place_id, session_token)
    with transaction.atomic():
        filled = _fill_company_from_place(profile.company, place)
        location.google_place_id = place["place_id"]
        location.google_place = place
        location.save(update_fields=["google_place_id", "google_place", "updated_at"])
        profile.save(update_fields=["updated_at"])
        _run_listing_check(profile, location, place)
        log_event(
            profile, user, EVENT_LISTING_LINKED, location_id=location.id, place_id=place["place_id"], filled=filled
        )
    _refresh_flags(profile)
    _report_changes(profile, since, user)
    return profile_payload(profile, user)


def clear_listing(company_id: int, user: auth_models.User, location_id: int) -> dict:
    """Unlinks a location's listing ("Change" or "Not on Google"); its check goes back to not provided."""
    require_editor(user, company_id)
    since = timezone.now()
    location = _location_for(company_id, location_id)
    profile = get_or_create_profile(company_id, user)
    with transaction.atomic():
        old_place_id = location.google_place_id
        location.google_place_id = None
        location.google_place = None
        location.save(update_fields=["google_place_id", "google_place", "updated_at"])
        profile.save(update_fields=["updated_at"])
        if profile.checks.filter(location=location, check_key=CHECK_GOOGLE_LISTING).exists():
            _write_check(
                profile,
                location.id,
                CHECK_GOOGLE_LISTING,
                {
                    "status": CHECK_NOT_PROVIDED,
                    "checked_at": timezone.now(),
                    "note_to_shop": None,
                    "value_checked": None,
                },
            )
        log_event(profile, user, EVENT_LISTING_UNLINKED, location_id=location.id, place_id=old_place_id)
    _refresh_flags(profile)
    _report_changes(profile, since, user)
    return profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Location and the address check

_US_STATES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA",
    "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR",
    "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "PR",
}  # fmt: skip
_STATE_CODES_BY_NAME = {name.upper(): code for code, name in lanyard_lookups.STATE_NAMES.items()}
_ADDRESS_FIELDS = ["address1", "address2", "city", "state", "postal_code"]


def state_code(value: str | None) -> str | None:
    """A US state as its 2-letter code, from a code or a full name in any case ("az", "Arizona"); None otherwise.
    Sign-up keeps the state as typed, so it can be either."""
    text = " ".join((value or "").split()).upper()
    if text in _US_STATES:
        return text
    return _STATE_CODES_BY_NAME.get(text)


def _address_note(result: dict) -> str | None:
    """What the shop sees when the address needs a person: the fact only (the screen says who looks, and when)."""
    if result.get("is_mailbox"):
        return "This looks like a mailbox store."
    if result.get("address_type") == "residential":
        return "This looks like a home address."
    return None


def _address_value(location: src_models.CompanyLocation) -> dict:
    return {key: (getattr(location, key) or "").strip().upper() for key in _ADDRESS_FIELDS}


def _run_address_check(profile: src_models.LanyardProfile, location: src_models.CompanyLocation) -> None:
    """Commercial address, not a mailbox store (Level 2), per location. Smarty answers once per address value: the answer is kept
    on the location. Without Smarty, or when it fails, the check waits for our review and never blocks the shop."""
    value = _address_value(location)
    stored = location.address_check or {}
    result = stored.get("result") if stored.get("value") == value else None
    provider = "smarty" if smarty.is_configured() else None
    if result is None and smarty.is_configured():
        try:
            result = smarty.check_address(
                location.address1, location.address2, location.city, location.state, location.postal_code
            )
        except smarty.SmartyError:
            result = None
        if result is not None:
            location.address_check = {"value": value, "result": result}
            location.address_type = result["address_type"]
            location.is_mailbox = result["is_mailbox"]
            location.address_checked_at = timezone.now()
            location.save(
                update_fields=["address_check", "address_type", "is_mailbox", "address_checked_at", "updated_at"]
            )

    if result is None:
        status, note = CHECK_PENDING, None
    elif not result.get("found"):
        status, note = CHECK_NEEDS_REVIEW, "We couldn't find this address."
    elif result["address_type"] == "commercial" and result["is_mailbox"] is False:
        status, note = CHECK_PASSED, None
    else:
        status, note = CHECK_NEEDS_REVIEW, _address_note(result)
    _write_check(
        profile,
        location.id,
        CHECK_ADDRESS,
        {
            "level": 2,
            "status": status,
            "provider": provider,
            "value_checked": value,
            "evidence": (
                {"address_type": result["address_type"], "is_mailbox": result["is_mailbox"], "found": result["found"]}
                if result
                else None
            ),
            "checked_at": timezone.now() if result else None,
            "note_to_shop": note,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_ADDRESS, location_id=location.id, status=status)


def _newest_photos(location: src_models.CompanyLocation) -> dict[str, int]:
    """The newest photo id of each kind at a location (any kind)."""
    newest: dict[str, int] = {}
    rows = src_models.LanyardDocument.objects.filter(location=location, type__in=PHOTO_TYPES).order_by(
        "-created_at", "-id"
    )
    for document_type, document_id in rows.values_list("type", "id"):
        newest.setdefault(document_type, document_id)
    return newest


def _run_photos_check(profile: src_models.LanyardProfile, location: src_models.CompanyLocation) -> None:
    """Photos show a real business (Level 2 on the main location): once every photo its shop type needs is there a
    person looks. A replaced photo changes the value checked, so after submit it is looked at again (_write_check marks
    it changed). Nothing is written until the set is complete; an unchanged set keeps its state. A new shop type with
    photos still to add (CR-11) sends an existing check back to Not provided until they're in."""
    newest = _newest_photos(location)
    required = required_photo_types(location.location_type)
    existing = profile.checks.filter(location=location, check_key=CHECK_PHOTOS).first()
    if any(photo_type not in newest for photo_type in required):
        # Not needed (a dropship store, our team's call) stands until a full set comes in.
        if existing is not None and existing.status not in (CHECK_NOT_PROVIDED, CHECK_NOT_NEEDED):
            _write_check(
                profile,
                location.id,
                CHECK_PHOTOS,
                {
                    "level": 2,
                    "status": CHECK_NOT_PROVIDED,
                    "provider": PROVIDER_MANUAL,
                    "value_checked": {photo_type: newest.get(photo_type) for photo_type in required},
                    "evidence": None,
                    "checked_by": None,
                    "checked_at": None,
                    "note_to_shop": "Add the photos for this kind of location",
                },
            )
            log_event(
                profile, None, EVENT_CHECK, check_key=CHECK_PHOTOS, location_id=location.id, status=CHECK_NOT_PROVIDED
            )
        return
    value = {photo_type: newest[photo_type] for photo_type in required}
    if existing and existing.value_checked == value:
        return
    _write_check(
        profile,
        location.id,
        CHECK_PHOTOS,
        {
            "level": 2,
            "status": CHECK_NEEDS_REVIEW,
            "provider": PROVIDER_MANUAL,
            "value_checked": value,
            "evidence": None,
            "checked_by": None,
            "checked_at": None,
            "note_to_shop": None,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_PHOTOS, location_id=location.id, status=CHECK_NEEDS_REVIEW)


def _phone_result(number: str) -> tuple[str, str | None, dict | None, str | None]:
    """(status, note to the shop, Twilio's answer, provider) for an E.164 number. Pending when Twilio isn't set up or
    doesn't answer."""
    provider = "twilio" if twilio_lookup.is_configured() else None
    result = None
    if provider:
        try:
            result = twilio_lookup.line_type(number)
        except twilio_lookup.TwilioLookupError:
            result = None
    if result is None:
        return CHECK_PENDING, None, None, provider
    if not result["valid"]:
        return CHECK_NEEDS_REVIEW, "We couldn't find this number. Check it in Business.", result, provider
    if result["line_type"] in twilio_lookup.PASS_TYPES:
        return CHECK_PASSED, None, result, provider
    return CHECK_NEEDS_REVIEW, PHONE_NOT_FIXED_NOTE, result, provider


PHONE_NOT_FIXED_NOTE = "This looks like an internet or toll-free number; we'll take a look."


def _run_phone_check(profile: src_models.LanyardProfile, force: bool = False) -> None:
    """Business phone is a landline or mobile (Level 2). Twilio answers once per number: the answer is kept on the
    check with the number, so an unchanged number is never looked up again (force: a reviewer's rerun). Without Twilio,
    or when it fails, the check waits for our review and never blocks the shop."""
    company = profile.company
    number = twilio_lookup.e164(company.phone)
    existing = profile.checks.filter(location__isnull=True, check_key=CHECK_PHONE_LINE).first()
    value = {"phone": number}
    if number is None:
        status, note, result, provider = CHECK_NOT_PROVIDED, "Add your business phone in Business.", None, None
    else:
        if not force and existing and existing.value_checked == value and existing.evidence:
            return
        status, note, result, provider = _phone_result(number)
        from src.api.services import lanyard_facts  # imports this module

        lanyard_facts.write_phone_line_type(profile, number, result)
    _write_check(
        profile,
        None,
        CHECK_PHONE_LINE,
        {
            "level": 2,
            "status": status,
            "provider": provider,
            "value_checked": value,
            "evidence": result,
            "checked_by": None,
            "checked_at": timezone.now() if result else None,
            "note_to_shop": note,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_PHONE_LINE, status=status)


def _clean_address(data: dict) -> dict:
    """The address fields sent, trimmed and validated (US state, 5 or 9 digit ZIP, required ones not blank)."""
    cleaned = {key: _clean(data.get(key)) for key in _ADDRESS_FIELDS if key in data}
    if cleaned.get("state"):
        cleaned["state"] = cleaned["state"].upper()
        if cleaned["state"] not in _US_STATES:
            raise LanyardError("Pick a US state", ERROR_INVALID_FIELD, 400, field="state")
    if cleaned.get("postal_code") and not re.fullmatch(r"\d{5}(-?\d{4})?", cleaned["postal_code"]):
        raise LanyardError("Enter a 5-digit ZIP code", ERROR_INVALID_FIELD, 400, field="postal_code")
    for key in _ADDRESS_REQUIRED:
        if key in cleaned and not cleaned[key]:
            raise LanyardError("This field is required", ERROR_INVALID_FIELD, 400, field=key)
    return cleaned


def _apply_address(location: src_models.CompanyLocation, cleaned: dict) -> bool:
    """Writes the address fields; True when the address changed (its stored check no longer applies)."""
    before = _address_value(location) if location.pk else None
    for key, value in cleaned.items():
        setattr(location, key, value if key == "address2" else (value or ""))
    changed = before != _address_value(location)
    if changed:
        location.address_type = None
        location.is_mailbox = None
        location.address_checked_at = None
    return changed


def _run_location_checks(profile: src_models.LanyardProfile, location: src_models.CompanyLocation) -> None:
    _run_address_check(profile, location)
    if location.google_place:
        _run_listing_check(profile, location, location.google_place)
    from src.api.services import lanyard_level4  # imports this module

    lanyard_level4.on_location_change(profile, location)


def on_main_location_changed(company_id: int, user: auth_models.User | None, old_location_id: int | None) -> None:
    """CR-8: after another location becomes the main one (Shop Locations, or the main one was removed). On a
    submitted Lanyard the checks that count toward the level now come from the new main location, so each of them it
    already has is marked changed (staff look again; the level holds 14 days while one is open) and any it lacks runs.
    """
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile is None or profile.submitted_at is None or profile.status == src_models.LanyardProfile.STATUS_DRAFT:
        return
    primary = primary_location(company_id)
    if primary is None or primary.id == old_location_id:
        return
    since = timezone.now()
    lists = level_lists(profile, primary)
    keys = sorted(set(lists[2][1]) | set(lists[4][1]))
    with transaction.atomic():
        profile.checks.filter(location=primary, check_key__in=keys).update(changed_at=since)
        if not profile.checks.filter(location=primary, check_key=CHECK_ADDRESS).exists():
            _run_location_checks(profile, primary)
        if not profile.checks.filter(location=primary, check_key=CHECK_PHOTOS).exists():
            _run_photos_check(profile, primary)
        log_event(profile, user, EVENT_MAIN_LOCATION, location_id=primary.id, previous_location_id=old_location_id)
    _refresh_flags(profile)
    if user is not None:
        _report_changes(profile, since, user)
    else:
        compute_level(profile, None)


def update_location(company_id: int, user: auth_models.User, location_id: int, data: dict) -> dict:
    """Saves one location (shared with Shop Locations): its address, name and shop type. A new address runs the
    address check and, with a linked listing, the listing check again."""
    require_editor(user, company_id)
    since = timezone.now()
    location = _location_for(company_id, location_id)
    profile = get_or_create_profile(company_id, user)
    cleaned = _clean_address(data)
    with transaction.atomic():
        address_changed = _apply_address(location, cleaned)
        type_changed = "location_type" in data and data["location_type"] != location.location_type
        if "location_type" in data:
            location.location_type = data["location_type"]
        if _clean(data.get("label")):
            location.label = _clean(data["label"])
        location.save()
        profile.save(update_fields=["updated_at"])
        log_event(
            profile,
            user,
            EVENT_LOCATION_SAVED,
            location_id=location.id,
            fields=sorted(set(data) - {"place_id", "session_token"}),
            address_changed=address_changed,
        )
        primary = primary_location(company_id)
        if address_changed and primary is not None and primary.id == location.id:
            _flag_certificates(profile, user, "business address")
        has_check = profile.checks.filter(location=location, check_key=CHECK_ADDRESS).exists()
        if address_changed or not has_check:
            _run_location_checks(profile, location)
        if type_changed:
            _run_photos_check(profile, location)  # the photos it needs follow its shop type
    _refresh_flags(profile)
    _report_changes(profile, since, user)
    return profile_payload(profile, user)


def create_location(company_id: int, user: auth_models.User, data: dict) -> dict:
    """Adds a location (it shows in Shop Locations too), from a Google listing, an address, or both (typed fields
    win over the listing's). The company's first location becomes its primary one."""
    require_editor(user, company_id)
    since = timezone.now()
    profile = get_or_create_profile(company_id, user)
    if data.get("place_id"):
        _require_unlinked(company_id, data["place_id"])
    place = _place_details(data["place_id"], data.get("session_token")) if data.get("place_id") else None
    from_place = {key: value for key, value in ((place or {}).get("address_parts") or {}).items() if value}
    cleaned = _clean_address({**{key: from_place.get(key) for key in _ADDRESS_FIELDS}, **data})
    missing = [key for key in _ADDRESS_REQUIRED if not cleaned.get(key)]
    if missing:
        message = "That listing has no full street address. Type it below." if place else "This field is required"
        raise LanyardError(message, ERROR_INVALID_FIELD, 400, field=missing[0])

    company = profile.company
    is_first = not src_models.CompanyLocation.objects.filter(company_id=company_id).exists()
    count = src_models.CompanyLocation.objects.filter(company_id=company_id).count()
    with transaction.atomic():
        location = src_models.CompanyLocation(
            company_id=company_id,
            label=_clean(data.get("label"))
            or ("Main shop" if is_first else cleaned.get("city") or "Location {}".format(count + 1)),
            name=company.name,
            is_primary=is_first,
            country="US",
            phone=(place or {}).get("phone") or (company.phone if is_first else None),
            location_type=data.get("location_type"),
        )
        _apply_address(location, cleaned)
        filled = []
        if place:
            location.google_place_id = place["place_id"]
            location.google_place = place
            filled = _fill_company_from_place(company, place)
        location.save()
        profile.save(update_fields=["updated_at"])
        log_event(
            profile,
            user,
            EVENT_LOCATION_CREATED,
            location_id=location.id,
            place_id=place["place_id"] if place else None,
            filled=filled,
        )
        _run_location_checks(profile, location)
    _refresh_flags(profile)
    _report_changes(profile, since, user)
    return profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Documents

MAX_UPLOAD_BYTES = 15 * 1024 * 1024
_IMAGE_MIMES = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp", "image/heic": "heic"}
_PDF_MIMES = {"application/pdf": "pdf"}
DOCUMENT_TYPES = PHOTO_TYPES + CERTIFICATE_TYPES + [DOC_EIN_LETTER, DOC_STATE_ISSUED]


def _sniff_mime(head: bytes) -> str | None:
    """The file's real type from its first bytes; the browser's claim is not trusted."""
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[4:8] == b"ftyp" and head[8:12] in (b"heic", b"heix", b"mif1", b"msf1", b"heif"):
        return "image/heic"
    if head.startswith(b"%PDF-"):
        return "application/pdf"
    return None


def upload_document(
    company_id: int,
    user: auth_models.User,
    document_type: str,
    upload,
    location_id: int | None = None,
    form: str | None = None,
) -> dict:
    """Stores one file privately and records it. The newest file of each type is the one the profile uses (photos
    and certificates: per location); older ones stay for the record. Photos and certificates need their location; a
    certificate is for that location's state. It is read after the upload commits, when reading is set up."""
    require_editor(user, company_id)
    if document_type not in DOCUMENT_TYPES:
        raise LanyardError("Unknown document type", ERROR_INVALID_FIELD, 400, field="type")
    location, state = None, None
    if document_type in PHOTO_TYPES or document_type in CERTIFICATE_TYPES or document_type == DOC_STATE_ISSUED:
        if not location_id:
            raise LanyardError("Which location is this for?", ERROR_INVALID_FIELD, 400, field="location_id")
        location = _location_for(company_id, location_id)
    if document_type in PHOTO_TYPES and document_type not in [
        slot["type"] for slot in photo_slots(location.location_type)
    ]:
        raise LanyardError("This kind of location doesn't take that photo", ERROR_INVALID_FIELD, 400, field="type")
    if document_type in CERTIFICATE_TYPES:
        state = (location.state or "").upper()
        if state not in _US_STATES:
            raise LanyardError("Add this location's address first", ERROR_INVALID_FIELD, 400, field="location_id")
        if form not in CERTIFICATE_FORMS:
            raise LanyardError("Pick which certificate this is", ERROR_INVALID_FIELD, 400, field="form")
    elif document_type == DOC_STATE_ISSUED:
        state = (location.state or "").upper()
        if not certificate_rules.is_state_issued(state):
            raise LanyardError(
                "This state doesn't issue its own resale certificate", ERROR_INVALID_FIELD, 400, field="type"
            )
        form = None
    else:
        form = None
    if not lanyard_storage.is_configured():
        raise LanyardError("File uploads aren't set up yet", ERROR_NOT_CONFIGURED, 503)
    if upload is None:
        raise LanyardError("Choose a file to upload", ERROR_INVALID_FIELD, 400, field="file")
    if upload.size > MAX_UPLOAD_BYTES:
        raise LanyardError("That file is over 15 MB", ERROR_INVALID_FIELD, 400, field="file")
    data = upload.read()
    mime = _sniff_mime(data[:16])
    allowed = _IMAGE_MIMES if document_type in PHOTO_TYPES else {**_PDF_MIMES, **_IMAGE_MIMES}
    if mime not in allowed:
        message = "Upload a photo (JPG, PNG, WebP or HEIC)" if document_type in PHOTO_TYPES else "Upload a PDF or photo"
        raise LanyardError(message, ERROR_INVALID_FIELD, 400, field="file")

    profile = get_or_create_profile(company_id, user)
    key = "lanyard/{}/{}.{}".format(company_id, uuid.uuid4().hex, allowed[mime])
    try:
        lanyard_storage.put(key, data, mime)
    except lanyard_storage.LanyardStorageError as e:
        raise LanyardError(str(e), ERROR_PROVIDER, 502)
    will_read = document_type in CERTIFICATE_TYPES and lanyard_ai.is_configured() and mime != "image/heic"
    with transaction.atomic():
        document = src_models.LanyardDocument.objects.create(
            profile=profile,
            location=location,
            type=document_type,
            state=state,
            form=form,
            file_key=key,
            file_name=(upload.name or "")[:255] or None,
            mime=mime,
            size=len(data),
            sha256=hashlib.sha256(data).hexdigest(),
            status=DOC_READING if will_read else DOC_UPLOADED,
            uploaded_by=user,
        )
        profile.save(update_fields=["updated_at"])
        if document_type == DOC_STATE_ISSUED:
            registration = _tax_registration(profile, location)
            registration.state_issued_document = document
            registration.save(update_fields=["state_issued_document", "updated_at"])
        log_event(
            profile,
            user,
            EVENT_DOCUMENT_UPLOADED,
            document_id=document.id,
            type=document_type,
            location_id=location.id if location else None,
            state=state,
        )
        if will_read:
            transaction.on_commit(lambda: _read_in_background(document.id))
        if document_type in PHOTO_TYPES:
            _run_photos_check(profile, location)
            if document_type == DOC_PHOTO_STOREFRONT:
                from src.api.services import lanyard_level4  # imports this module

                lanyard_level4.on_location_change(profile, location)
    _refresh_flags(profile)
    return profile_payload(profile, user)


def _read_in_background(document_id: int) -> None:
    """No job queue here: a daemon thread reads the certificate; the screen polls GET /lanyard/ meanwhile. A read
    left in `reading` (the process restarted) is picked up again by read_document from a shell or command."""

    def _run() -> None:
        close_old_connections()
        try:
            read_document(document_id)
        except Exception:
            logger.exception("Lanyard certificate read crashed for document %s", document_id)
        finally:
            close_old_connections()

    threading.Thread(target=_run, daemon=True).start()


def read_document(document_id: int) -> None:
    """Reads a certificate with lanyard_ai and stores what it found; a failed read leaves the fields for the shop."""
    document = src_models.LanyardDocument.objects.select_related("profile").get(id=document_id)
    if document.status != DOC_READING:
        return
    try:
        extracted = lanyard_ai.read_certificate(lanyard_storage.read(document.file_key), document.mime, document.state)
        status = DOC_READ
    except (lanyard_ai.LanyardAIError, lanyard_storage.LanyardStorageError, OSError) as e:
        extracted, status = {"error": str(e)}, DOC_READ_FAILED
    # Only the read writes here; a shop that replaced or confirmed the file meanwhile keeps its version.
    updated = src_models.LanyardDocument.objects.filter(id=document.id, status=DOC_READING).update(
        extracted=extracted, status=status, updated_at=timezone.now()
    )
    if updated:
        log_event(document.profile, None, EVENT_DOCUMENT_READ, document_id=document.id, status=status)


def confirm_certificate(company_id: int, user: auth_models.User, document_id: int, data: dict) -> dict:
    """The shop confirms (or corrects) what was read; the certificate then counts for its location. The AI read is
    only a convenience: the permit number is looked up with the state (check resale_permit, pending until then),
    and a person checks the file after submit."""
    require_editor(user, company_id)
    since = timezone.now()
    document = src_models.LanyardDocument.objects.filter(
        id=document_id, profile__company_id=company_id, type__in=CERTIFICATE_TYPES
    ).first()
    if document is None:
        raise LanyardError("Certificate not found", ERROR_NOT_FOUND, 404)
    if document.status == DOC_READING:
        raise LanyardError("We're still reading this file", ERROR_INVALID_FIELD, 409)
    fields = {key: _clean(data.get(key)) for key in CERTIFICATE_FIELDS}
    for key in ("purchaser_name", "permit_number"):
        if not fields[key]:
            raise LanyardError("This field is required", ERROR_INVALID_FIELD, 400, field=key)
    dates = {}
    for key in ("signed_on", "valid_until"):
        if fields[key]:
            try:
                dates[key] = datetime.date.fromisoformat(fields[key])
            except ValueError:
                raise LanyardError("Use a date like 2027-03-31", ERROR_INVALID_FIELD, 400, field=key)
    if dates.get("valid_until") and dates["valid_until"] < timezone.now().date():
        raise LanyardError(
            "This certificate has expired. Upload a current one.", ERROR_INVALID_FIELD, 400, field="valid_until"
        )
    profile = document.profile
    with transaction.atomic():
        document.extracted = {**(document.extracted or {}), "confirmed": fields}
        document.number = fields["permit_number"][:64]
        document.issued_on = dates.get("signed_on")
        document.expires_on = dates.get("valid_until")
        document.status = DOC_CONFIRMED
        document.save()
        if document.location_id:
            registration = _tax_registration(profile, document.location)
            if registration.permit_number and registration.permit_number != document.number:
                state = (document.state or registration.state or "").upper()
                _flag_certificates(
                    profile,
                    user,
                    "{} permit number".format(lanyard_lookups.STATE_NAMES.get(state, state or "resale")),
                    [state],
                )
            registration.state = document.state or registration.state
            registration.permit_number = document.number
            registration.proof_document = document
            registration.save()
            _queue_permit_check(profile, document)
        profile.save(update_fields=["updated_at"])
        log_event(profile, user, EVENT_DOCUMENT_CONFIRMED, document_id=document.id, state=document.state)
    permit_check_ids = list(
        profile.checks.filter(location_id=document.location_id, check_key=CHECK_RESALE_PERMIT).values_list(
            "id", flat=True
        )
    )
    _report_changes(profile, since, user, resent_check_ids=permit_check_ids)
    return profile_payload(profile, user)


def update_tax_details(company_id: int, user: auth_models.User, data: dict) -> dict:
    """The type of business and what it buys for resale, as written on its certificates (empty means our default)."""
    require_editor(user, company_id)
    profile = get_or_create_profile(company_id, user)
    changed = []
    with transaction.atomic():
        for key, field in (
            ("business_type", "resale_business_type"),
            ("items_description", "resale_items_description"),
        ):
            if key in data and _clean(data[key]) != getattr(profile, field):
                setattr(profile, field, _clean(data[key]))
                changed.append(key)
        if changed:
            profile.save()
            log_event(profile, user, EVENT_TAX_DETAILS_SAVED, fields=changed)
    return profile_payload(profile, user)


def _queue_check(
    profile: src_models.LanyardProfile,
    location_id: int | None,
    check_key: str,
    value: dict,
    compare: tuple[str, ...],
    provider: str,
) -> None:
    """A check a person settles (later an API): pending until then. Kept as it is while the compared values are
    unchanged, so an earlier result stands; a change sends it back to pending."""
    existing = src_models.LanyardCheck.objects.filter(
        profile=profile, location_id=location_id, check_key=check_key
    ).first()
    if existing and all((existing.value_checked or {}).get(key) == value.get(key) for key in compare):
        if existing.value_checked != value:
            existing.value_checked = value
            existing.save(update_fields=["value_checked"])
        return
    _write_check(
        profile,
        location_id,
        check_key,
        {
            "level": 2,
            "status": CHECK_PENDING,
            "provider": provider,
            "value_checked": value,
            "evidence": None,
            "checked_by": None,
            "checked_at": None,
            "note_to_shop": None,
            "note_internal": None,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=check_key, location_id=location_id, status=CHECK_PENDING)


def _queue_permit_check(profile: src_models.LanyardProfile, document: src_models.LanyardDocument) -> None:
    """The location's permit number looked up with the state (by a person on the state's website for now)."""
    value = {
        "state": document.state,
        "permit_number": document.number,
        "purchaser_name": (document.extracted or {}).get("confirmed", {}).get("purchaser_name"),
        "expires_on": document.expires_on.isoformat() if document.expires_on else None,
        "document_id": document.id,
    }
    _queue_check(
        profile,
        document.location_id,
        CHECK_RESALE_PERMIT,
        value,
        ("state", "permit_number", "purchaser_name", "expires_on"),  # a renewed permit is looked at again
        PROVIDER_STATE_REGISTRY,
    )
    # The permit's own end date (read from it and confirmed by the shop): the check expires on that day.
    src_models.LanyardCheck.objects.filter(
        profile=profile, location_id=document.location_id, check_key=CHECK_RESALE_PERMIT
    ).update(expires_at=permit_expires_at(document.expires_on))


def permit_expires_at(expires_on: datetime.date | None) -> datetime.datetime | None:
    """A permit valid until a date stops counting at the start of that date (UTC); None: it doesn't expire."""
    if expires_on is None:
        return None
    return datetime.datetime.combine(expires_on, datetime.time.min, tzinfo=datetime.timezone.utc)


def _expire_checks(profile: src_models.LanyardProfile, now: datetime.datetime) -> None:
    """A resale permit past its end date: expired, which drops the level at once (no hold). Uploading the renewed
    permit queues the check again."""
    due = profile.checks.filter(check_key=CHECK_RESALE_PERMIT, expires_at__lte=now).exclude(
        status__in=CHECK_SETTLED_BAD
    )
    for check in due:
        check.status = CHECK_EXPIRED
        check.note_to_shop = "Your resale permit expired on {}. Upload the renewed permit in Tax details.".format(
            "{:%b} {}, {:%Y}".format(check.expires_at, check.expires_at.day, check.expires_at)
        )
        check.save(update_fields=["status", "note_to_shop"])
        log_event(
            profile, None, EVENT_CHECK, check_key=check.check_key, location_id=check.location_id, status=CHECK_EXPIRED
        )


def document_link(company_id: int, user: auth_models.User, document_id: int) -> dict:
    """A fresh short-lived link to one of the company's files (Members may view)."""
    document = src_models.LanyardDocument.objects.filter(id=document_id, profile__company_id=company_id).first()
    if document is None:
        raise LanyardError("File not found", ERROR_NOT_FOUND, 404)
    url = lanyard_storage.link(document.file_key, document.file_name)
    if url is None:
        raise LanyardError("File uploads aren't set up yet", ERROR_NOT_CONFIGURED, 503)
    return {"url": url, "expires_in": lanyard_storage.LINK_TTL_SECONDS}


# ---------------------------------------------------------------------------------------------------------------------
# Submit


def _run_submit_checks(profile: src_models.LanyardProfile, payload: dict) -> None:
    """Every check a reviewer needs: the location checks that have not run yet, a listing marked not provided where
    there is none, each confirmed certificate's permit lookup, and the business registration and EIN."""
    for location in company_locations(profile.company_id):
        keys = set(profile.checks.filter(location=location).values_list("check_key", flat=True))
        if CHECK_ADDRESS not in keys and location.address1:
            _run_address_check(profile, location)
        if CHECK_GOOGLE_LISTING not in keys and not location.google_place_id:
            _write_check(profile, location.id, CHECK_GOOGLE_LISTING, {"level": 2, "status": CHECK_NOT_PROVIDED})
        if CHECK_PHOTOS not in keys:
            _run_photos_check(profile, location)
    if not profile.checks.filter(location__isnull=True, check_key=CHECK_PHONE_LINE).exists():
        _run_phone_check(profile)
    certificate_ids = [
        certificate["id"]
        for certificate in payload["certificates"]
        if certificate["status"] in (DOC_CONFIRMED, DOC_VERIFIED)
    ]
    for document in src_models.LanyardDocument.objects.filter(id__in=certificate_ids):
        _queue_permit_check(profile, document)
    _queue_business_checks(profile)
    from src.api.services import lanyard_people  # imports this module

    lanyard_people.queue_checks(profile)


def _queue_business_checks(profile: src_models.LanyardProfile) -> None:
    """The legal entity's registration with its state, the EIN and the sanctions lists: a person checks them (Cobalt
    first once it is set up).
    Run on submit, and again when the shop changes these details later."""
    company = profile.company
    _queue_check(
        profile,
        None,
        CHECK_BUSINESS_REGISTRATION,
        {
            "legal_name": profile.legal_name,
            "entity_type": profile.entity_type,
            "registration_state": profile.registration_state,
            "trade_name": company.name,
        },
        ("legal_name", "entity_type", "registration_state"),
        PROVIDER_STATE_REGISTRY,
    )
    _queue_check(
        profile,
        None,
        CHECK_EIN,
        {"ein_last4": profile.ein_last4, "legal_name": profile.legal_name},
        ("ein_last4", "legal_name"),
        PROVIDER_MANUAL,
    )
    _queue_check(
        profile,
        None,
        CHECK_SANCTIONS,
        {"legal_name": profile.legal_name, "trade_name": company.name},
        ("legal_name", "trade_name"),
        PROVIDER_MANUAL,
    )
    if cobalt.is_configured():
        profile_id = profile.id
        transaction.on_commit(lambda: _run_cobalt_in_background(profile_id))


# ---------------------------------------------------------------------------------------------------------------------
# Cobalt: registry, EIN and sanctions

PROVIDER_COBALT = "cobalt"
COBALT_CHECKS = (CHECK_BUSINESS_REGISTRATION, CHECK_EIN, CHECK_SANCTIONS, CHECK_PEOPLE_SANCTIONS)
COBALT_BACKGROUND_WAIT_SECONDS = 300  # a slow state's search; the case page can collect it later by its retry id


def _run_cobalt_in_background(profile_id: int) -> None:
    def _run() -> None:
        close_old_connections()
        try:
            run_cobalt_checks(profile_id, wait_seconds=COBALT_BACKGROUND_WAIT_SECONDS)
        except Exception:
            logger.exception("Lanyard Cobalt checks crashed for profile %s", profile_id)
        finally:
            close_old_connections()

    threading.Thread(target=_run, daemon=True).start()


def run_cobalt_checks(
    profile_id: int,
    keys: tuple[str, ...] = COBALT_CHECKS,
    actor: auth_models.User | None = None,
    wait_seconds: int = 0,
) -> None:
    """Runs the pending business checks through Cobalt and writes each answer. A match Passes; anything else goes to
    Needs review with what Cobalt found (never Failed: a person decides). A call that errors, or a search or IRS check
    still running, leaves the check pending with its retry id, so running it again costs nothing extra."""
    if not cobalt.is_configured():
        return
    profile = src_models.LanyardProfile.objects.select_related("company").get(id=profile_id)
    checks = profile.checks.filter(location__isnull=True, check_key__in=keys, status=CHECK_PENDING)
    for check in checks:
        try:
            if check.check_key == CHECK_BUSINESS_REGISTRATION:
                status, evidence = _cobalt_registration(profile, check, wait_seconds)
            elif check.check_key == CHECK_EIN:
                status, evidence = _cobalt_ein(profile, check)
            elif check.check_key == CHECK_PEOPLE_SANCTIONS:
                status, evidence = _cobalt_people_sanctions(profile, check)
            else:
                status, evidence = _cobalt_sanctions(profile, check)
        except cobalt.CobaltError as e:
            status, evidence = CHECK_PENDING, {"error": str(e)}
        _write_cobalt_result(profile, check, status, evidence, actor)
    profile.refresh_from_db()
    if CHECK_BUSINESS_REGISTRATION in keys:
        from src.api.services import lanyard_people  # imports this module

        lanyard_people.run_match(profile)  # the registry's officers just came in
    compute_level(profile, actor)


def _cobalt_registration(
    profile: src_models.LanyardProfile, check: src_models.LanyardCheck, wait_seconds: int
) -> tuple[str, dict]:
    value = check.value_checked or {}
    legal_name = value.get("legal_name") or profile.legal_name or ""
    state = value.get("registration_state") or profile.registration_state or ""
    retry_id = (check.evidence or {}).get("retry_id")
    facts = cobalt.registration(legal_name, state, retry_id=retry_id, wait_seconds=wait_seconds)
    if facts["state"] == cobalt.SEARCH_WAITING:
        return CHECK_PENDING, {"waiting": True, "retry_id": facts.get("retry_id")}
    if facts["state"] == cobalt.SEARCH_FAILED:
        return CHECK_PENDING, {"error": facts.get("message") or "The state search failed"}
    record = facts.get("record") or {}
    found_status = (record.get("status") or "").lower()
    is_active = found_status == "active"
    accepted = {_name_key(name) for name in [legal_name, *(profile.dba_names or [])]} - {""}
    name_ok = bool(record) and bool(accepted) and _name_key(record.get("name")) in accepted
    state_ok = bool(record) and (record.get("state") or "").upper() == state.upper()
    notes = []
    if not facts.get("found"):
        notes.append("Not found in the state's registry under this name.")
    else:
        if not is_active:
            notes.append("The registry shows it as {}.".format(record.get("status") or "not active"))
        if not name_ok:
            notes.append("The registry name is different from the legal name.")
        if not state_ok:
            notes.append("The registry state is different.")
    evidence = {
        **facts,
        "active": is_active if record else None,
        "name_matches": name_ok if record else None,
        "state_matches": state_ok if record else None,
        "notes": notes,
    }
    evidence.pop("state", None)
    status = CHECK_PASSED if (facts.get("found") and is_active and name_ok and state_ok) else CHECK_NEEDS_REVIEW
    return status, evidence


def _cobalt_ein(profile: src_models.LanyardProfile, check: src_models.LanyardCheck) -> tuple[str, dict]:
    ein = _decrypt_ein(profile)
    if not ein:
        return CHECK_PENDING, {"error": "No EIN stored to check"}
    legal_name = (check.value_checked or {}).get("legal_name") or profile.legal_name or ""
    retry_id = (check.evidence or {}).get("retry_id")
    facts = cobalt.tin(ein, legal_name, retry_id=retry_id)
    if facts["result"] == cobalt.TIN_PENDING:
        return CHECK_PENDING, {"waiting": True, **facts}
    status = CHECK_PASSED if facts["result"] == cobalt.TIN_MATCHED else CHECK_NEEDS_REVIEW
    return status, facts


def _cobalt_sanctions(profile: src_models.LanyardProfile, check: src_models.LanyardCheck) -> tuple[str, dict]:
    value = check.value_checked or {}
    names: list[str] = []
    for name in (value.get("legal_name") or profile.legal_name, value.get("trade_name") or profile.company.name):
        if name and _name_key(name) not in {_name_key(n) for n in names}:
            names.append(name)
    facts = cobalt.sanctions(names)
    return (CHECK_NEEDS_REVIEW if facts["hits"] else CHECK_PASSED), facts


def _cobalt_people_sanctions(profile: src_models.LanyardProfile, check: src_models.LanyardCheck) -> tuple[str, dict]:
    """Each declared owner and officer, screened as a person."""
    names = (check.value_checked or {}).get("names") or []
    facts = cobalt.sanctions(names, "individual")
    return (CHECK_NEEDS_REVIEW if facts["hits"] else CHECK_PASSED), facts


def _write_cobalt_result(
    profile: src_models.LanyardProfile,
    check: src_models.LanyardCheck,
    status: str,
    evidence: dict,
    actor: auth_models.User | None,
) -> None:
    """Writes the answer unless the check moved on meanwhile (the shop changed the detail, or a person settled it)."""
    with transaction.atomic():
        current = src_models.LanyardCheck.objects.select_for_update().filter(id=check.id).first()
        if current is None or current.status != CHECK_PENDING or current.value_checked != check.value_checked:
            return
        current.status = status
        current.provider = PROVIDER_COBALT
        current.evidence = evidence
        current.checked_at = timezone.now()
        fields = ["status", "provider", "evidence", "checked_at"]
        if status == CHECK_PASSED:  # nothing left for a person to look at again
            current.changed_at = None
            fields.append("changed_at")
        current.save(update_fields=fields)
        log_event(profile, actor, EVENT_CHECK, check_key=check.check_key, status=status, provider=PROVIDER_COBALT)
        if check.check_key == CHECK_BUSINESS_REGISTRATION and check.location_id is None:
            from src.api.services import lanyard_sources  # imports this module

            lanyard_registry.record(profile, evidence, lanyard_sources.source_label(profile, current))
    if check.check_key in (CHECK_SANCTIONS, CHECK_PEOPLE_SANCTIONS):
        _refresh_flags(profile)


def submit_profile(company_id: int, user: auth_models.User, data: dict) -> dict:
    """Owner or Admin sends the Lanyard for review: every part must be done and the shop confirms it may act for the
    business. Sets In review, writes the checks a person settles, logs it and tells our staff; the level follows.
    A Not verified shop sends it again the same way once nothing we failed is left unfixed (the first submit date
    stays). While we wait for an answer to our question, the answer is what moves it on, not a submit."""
    require_editor(user, company_id)
    if not data.get("attest"):
        raise LanyardError("Confirm that you can act for the business", ERROR_INVALID_FIELD, 400, field="attest")
    profile = get_or_create_profile(company_id, user)
    with transaction.atomic():
        profile = src_models.LanyardProfile.objects.select_for_update().get(id=profile.id)
        if profile.status in (src_models.LanyardProfile.STATUS_IN_REVIEW, src_models.LanyardProfile.STATUS_VERIFIED):
            raise LanyardError("Your Lanyard is already submitted", ERROR_ALREADY_SUBMITTED, 409)
        if profile.requests.filter(answered_at__isnull=True, closed_at__isnull=True).exists():
            raise LanyardError("Answer our questions first: your answer sends it back to us", ERROR_OPEN_QUESTIONS, 409)
        resubmit = profile.submitted_at is not None
        if resubmit:
            fix_first = _fix_first(profile, list(profile.checks.all()))
            if fix_first:
                raise LanyardError(
                    "Fix this first: {}".format("; ".join("{} ({})".format(i["label"], i["where"]) for i in fix_first)),
                    ERROR_INCOMPLETE,
                    400,
                    field="fix_first",
                )
        payload = profile_payload(profile, user)
        missing = [part["key"] for part in payload["parts"] if part["status"] != PART_DONE and not part.get("optional")]
        if missing:
            raise LanyardError("Finish every part before you submit", ERROR_INCOMPLETE, 400, field=",".join(missing))
        _run_submit_checks(profile, payload)
        now = timezone.now()
        profile.status = src_models.LanyardProfile.STATUS_IN_REVIEW
        if not resubmit:
            profile.submitted_at = now
            profile.submitted_by = user
        profile.attested_at = now
        profile.save()
        log_event(
            profile, user, EVENT_RESUBMITTED if resubmit else EVENT_SUBMITTED, locations=len(payload["locations"])
        )
        _write_level1_checks(profile, user)
        from src.api.services import (  # both import this module
            lanyard_channels,
            lanyard_control,
        )

        lanyard_control.ensure_check(profile)
        compute_level(profile, user)
        _refresh_flags(profile)
        profile_id = profile.id
        lanyard_channels.check_in_background(profile_id)
        transaction.on_commit(lambda: _notify_staff_in_background(profile_id, resubmit))
    return profile_payload(profile, user)


def _notify_staff_in_background(profile_id: int, resubmit: bool = False) -> None:
    thread = threading.Thread(target=_notify_staff, args=(profile_id, resubmit), daemon=True)
    thread.start()


def _notify_staff(profile_id: int, resubmit: bool = False) -> None:
    """Emails our support list that a Lanyard waits for review, with what needs a person."""
    try:
        profile = src_models.LanyardProfile.objects.select_related("company", "submitted_by").get(id=profile_id)
        company = profile.company
        submitter = profile.submitted_by
        lines = [
            "{} (company {}) {} its Lanyard (profile {}).".format(
                company.name, company.id, "sent back for review" if resubmit else "submitted", profile.id
            ),
            "Submitted by {} <{}>.".format(
                (submitter.get_full_name() or submitter.email) if submitter else "?",
                submitter.email if submitter else "?",
            ),
            "Legal name: {} ({}, registered in {}).".format(
                profile.legal_name or "-", profile.entity_type or "-", profile.registration_state or "-"
            ),
            "Checks waiting for a person:",
        ]
        labels = {location.id: location.label for location in company_locations(company.id)}
        open_checks = profile.checks.exclude(status__in=[CHECK_PASSED, CHECK_VERIFIED, CHECK_NOT_PROVIDED])
        for check in open_checks.order_by("location_id", "check_key"):
            where = labels.get(check.location_id, "Business") if check.location_id else "Business"
            lines.append("- {}: {} ({})".format(where, check.check_key, check.status))
        subject = "Lanyard sent back for review: {}" if resubmit else "Lanyard submitted: {}"
        notifications.send_staff_notice(subject.format(company.name), lines)
    except Exception:
        logger.exception("Lanyard staff notice failed for profile %s", profile_id)
    finally:
        close_old_connections()


def _notify_change_in_background(profile_id: int, check_ids: list[int]) -> None:
    thread = threading.Thread(target=_notify_change, args=(profile_id, check_ids), daemon=True)
    thread.start()


def _notify_change(profile_id: int, check_ids: list[int]) -> None:
    """Emails our support list that a submitted Lanyard changed, with the checks that went back for review."""
    try:
        profile = src_models.LanyardProfile.objects.select_related("company").get(id=profile_id)
        company = profile.company
        labels = {location.id: location.label for location in company_locations(company.id)}
        lines = [
            "{} (company {}) changed its Lanyard (profile {}, {}).".format(
                company.name, company.id, profile.id, profile.get_status_display()
            ),
            "Checks to look at again:",
        ]
        for check in profile.checks.filter(id__in=check_ids).order_by("location_id", "check_key"):
            where = labels.get(check.location_id, "Location") if check.location_id else "Business"
            lines.append("- {}: {} ({})".format(where, check.check_key, check.status))
        notifications.send_staff_notice("Lanyard changed during review: {}".format(company.name), lines)
    except Exception:
        logger.exception("Lanyard change notice failed for profile %s", profile_id)
    finally:
        close_old_connections()


# ---------------------------------------------------------------------------------------------------------------------
# Review: levels, status and what we asked the shop for (build step 2)

CHECK_LABELS = {
    CHECK_EMAIL_CONFIRMED: "Account email confirmed",
    CHECK_CAN_ACT: "An Owner or Admin can act for the business",
    CHECK_BUSINESS_REGISTRATION: "Registration active in its state",
    CHECK_EIN: "EIN matches the legal name",
    CHECK_SANCTIONS: "Not on sanctions lists",
    CHECK_ADDRESS: "Commercial address, not a mailbox store",
    CHECK_GOOGLE_LISTING: "Google listing at that address, open",
    CHECK_RESALE_PERMIT: "Valid resale certificate or permit",
    CHECK_PHONE_LINE: "Business phone is a landline or mobile",
    CHECK_PHOTOS: "Photos show a real shop",
    CHECK_TRADE: "Buys parts regularly",
    CHECK_PEOPLE_MATCH: "Owners and officers declared and matched with the state",
    CHECK_PEOPLE_SANCTIONS: "Owners and officers not on sanctions lists",
    CHECK_WEBSITE_CONTROL: "Controls its website",
    CHECK_STREETVIEW: "Street View matches the shop's photos",
    CHECK_REPUTATION: "Online reputation reviewed",
    CHECK_CONTROL: "Confirmed they run the business",
    CHECK_ONLINE_CHANNEL: "Main online store checked",
}


def _request_payload(request: src_models.LanyardRequest) -> dict:
    check = request.check_item
    if request.closed_at:
        state = "closed"
    elif request.answered_at:
        state = "answered"
    else:
        state = "open"
    return {
        "id": request.id,
        "state": state,
        "message": request.message,
        "check_key": check.check_key if check else None,
        "location_id": check.location_id if check else None,
        "asked_at": _iso(request.asked_at),
        "reply": request.reply,
        "answered_at": _iso(request.answered_at) if request.answered_at else None,
    }


def level1_missing(
    profile: src_models.LanyardProfile, checks: list | None = None, now: datetime.datetime | None = None
) -> list[dict]:
    """The Level 1 checks that don't hold, like level2_missing. can_act in review holds for LEVEL_HOLD_DAYS from
    when it changed (the last Owner or Admin left)."""
    if checks is None:
        checks = list(profile.checks.all())
    now = now or timezone.now()
    by_key = {check.check_key: check for check in checks if check.location_id is None}
    missing = []
    for key in LEVEL1_BUSINESS_CHECKS:
        check = by_key.get(key)
        if check is not None and check.status in CHECK_OK:
            continue
        if (
            check is not None
            and key == CHECK_CAN_ACT
            and check.status == CHECK_NEEDS_REVIEW
            and check.changed_at
            and check.changed_at > now - datetime.timedelta(days=LEVEL_HOLD_DAYS)
        ):
            continue
        missing.append({"check_key": key, "location_id": None, "status": check.status if check else None})
    return missing


def _company_admin_ids(company_id: int) -> list[int]:
    return sorted(
        src_models.UserProfile.objects.filter(
            company_id=company_id, is_company_admin=True, suspended_at__isnull=True, user__is_active=True
        ).values_list("user_id", flat=True)
    )


def sync_can_act(profile: src_models.LanyardProfile) -> None:
    """Keeps can_act in step with the shop's Owners and Admins: passed while there is one; in review (14 days' grace)
    when none is left. A change of who they are, with someone still there, is recorded without marking it changed."""
    if profile.submitted_at is None:
        return
    admins = _company_admin_ids(profile.company_id)
    current = profile.checks.filter(location__isnull=True, check_key=CHECK_CAN_ACT).first()
    value = {"admins": admins}
    if current is not None and current.value_checked == value:
        return
    status = CHECK_PASSED if admins else CHECK_NEEDS_REVIEW
    if current is not None and current.status in CHECK_OK and admins:
        src_models.LanyardCheck.objects.filter(id=current.id).update(value_checked=value)
        return
    _write_check(
        profile,
        None,
        CHECK_CAN_ACT,
        {
            "level": 1,
            "status": status,
            "provider": PROVIDER_AUTO,
            "value_checked": value,
            "evidence": {"admins": len(admins)},
            "checked_by": None,
            "checked_at": timezone.now(),
            "note_to_shop": None
            if admins
            else "Nobody at your shop can act for the business: add an Owner or Admin within {} days.".format(
                LEVEL_HOLD_DAYS
            ),
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_CAN_ACT, status=status, admins=len(admins))


def on_members_changed(company_id: int) -> None:
    """After an Owner or Admin is added, removed or changes role: can_act and the level follow at once."""
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id, submitted_at__isnull=False).first()
    if profile is not None:
        compute_level(profile, None)


def _write_level1_checks(profile: src_models.LanyardProfile, user: auth_models.User) -> None:
    """On submit: can_act passes (an Owner or Admin attested), and the submitter's email needs confirming unless it
    already was for this Lanyard."""
    now = timezone.now()
    admins = _company_admin_ids(profile.company_id)
    _write_check(
        profile,
        None,
        CHECK_CAN_ACT,
        {
            "level": 1,
            "status": CHECK_PASSED,
            "provider": PROVIDER_AUTO,
            "value_checked": {"admins": admins},
            "evidence": {"admins": len(admins), "attested_by": user.id},
            "checked_by": None,
            "checked_at": now,
            "note_to_shop": None,
        },
        mark_changed=False,
    )
    email = (user.email or "").strip().lower()
    current = profile.checks.filter(location__isnull=True, check_key=CHECK_EMAIL_CONFIRMED).first()
    if current is not None and current.status in CHECK_OK and (current.value_checked or {}).get("email") == email:
        return
    _start_email_confirmation(profile, user, email)


def _start_email_confirmation(profile: src_models.LanyardProfile, user: auth_models.User, email: str) -> None:
    _write_check(
        profile,
        None,
        CHECK_EMAIL_CONFIRMED,
        {
            "level": 1,
            "status": CHECK_PENDING,
            "provider": PROVIDER_AUTO,
            "value_checked": {"email": email},
            "evidence": None,
            "checked_by": None,
            "checked_at": None,
            "note_to_shop": "We emailed a link to {}. Open it to confirm your email.".format(email),
        },
        mark_changed=False,
    )
    token = signing.dumps({"p": profile.id, "e": email}, salt=EMAIL_CONFIRM_SALT)
    log_event(profile, user, EVENT_EMAIL_CONFIRM_SENT, email=email)
    company = profile.company
    url = "{}/lanyard/confirm-email?token={}".format(settings.FRONTEND_BASE_URL.rstrip("/"), token)
    context = {
        "subject": "Confirm your email for your Lanyard",
        "lines": [
            "You submitted the Lanyard for {} on AftermarketScout.".format(company.name),
            "Confirm this is your email to reach Level 1 (Registered). The link works for {} days.".format(
                EMAIL_CONFIRM_DAYS
            ),
            "If you didn't expect this, you can ignore it.",
        ],
        "button": "Confirm my email",
        "app_url": url,
    }
    transaction.on_commit(lambda: notifications.send_lanyard_email_confirm(email, company, context))


def resend_email_confirmation(company_id: int, user: auth_models.User) -> dict:
    """A new confirm link to the signed-in Owner or Admin's email (at most EMAIL_CONFIRM_SENDS_PER_HOUR an hour)."""
    require_editor(user, company_id)
    profile = get_or_create_profile(company_id, user)
    if profile.submitted_at is None:
        raise LanyardError("Submit your Lanyard first", ERROR_INVALID_FIELD, 400)
    email = (user.email or "").strip().lower()
    current = profile.checks.filter(location__isnull=True, check_key=CHECK_EMAIL_CONFIRMED).first()
    if current is not None and current.status in CHECK_OK:
        return profile_payload(profile, user)
    sent = profile.events.filter(
        action=EVENT_EMAIL_CONFIRM_SENT, at__gte=timezone.now() - datetime.timedelta(hours=1)
    ).count()
    if sent >= EMAIL_CONFIRM_SENDS_PER_HOUR:
        raise LanyardError("We sent a few links already. Try again in an hour.", ERROR_RATE_LIMITED, 429)
    with transaction.atomic():
        _start_email_confirmation(profile, user, email)
    return profile_payload(profile, user)


def confirm_email(token: str) -> dict:
    """The link from the confirm email (no sign-in needed: the signed token is the proof). Passes email_confirmed
    when the address still matches, then the level follows."""
    try:
        data = signing.loads(token, salt=EMAIL_CONFIRM_SALT, max_age=EMAIL_CONFIRM_DAYS * 24 * 3600)
    except signing.SignatureExpired:
        raise LanyardError("This link has expired. Open your Lanyard to get a new one.", ERROR_INVALID_FIELD, 400)
    except signing.BadSignature:
        raise LanyardError("This link isn't valid. Open your Lanyard to get a new one.", ERROR_INVALID_FIELD, 400)
    profile = src_models.LanyardProfile.objects.filter(id=data.get("p")).select_related("company").first()
    if profile is None:
        raise LanyardError("This link isn't valid. Open your Lanyard to get a new one.", ERROR_INVALID_FIELD, 400)
    with transaction.atomic():
        check = (
            src_models.LanyardCheck.objects.select_for_update()
            .filter(profile=profile, location__isnull=True, check_key=CHECK_EMAIL_CONFIRMED)
            .first()
        )
        if check is None or (check.value_checked or {}).get("email") != data.get("e"):
            raise LanyardError(
                "This link is for an older request. Open your Lanyard to get a new one.", ERROR_INVALID_FIELD, 400
            )
        already = check.status in CHECK_OK
        if not already:
            now = timezone.now()
            check.status = CHECK_PASSED
            check.checked_at = now
            check.evidence = {"confirmed_at": _iso(now)}
            check.note_to_shop = None
            check.save(update_fields=["status", "checked_at", "evidence", "note_to_shop"])
            log_event(profile, None, EVENT_EMAIL_CONFIRMED, email=data.get("e"))
            compute_level(profile, None)
    return {"company_name": profile.company.name, "email": data.get("e"), "already": already}


def type_levels_on() -> bool:
    return bool(getattr(settings, "LANYARD_TYPE_LEVELS", False))


def control_on() -> bool:
    return bool(getattr(settings, "LANYARD_CONTROL_CHECK", False))


def fixed_lists() -> dict[int, tuple[list[str], list[str]]]:
    """{2: (business checks, main-location checks), 4: (...)} before the business type picks. While control is on
    (CR-1, CR-7) control joins Level 2 and the phone line leaves it (its line type stays as a fact), and Level 4 drops
    website control, which control proves."""
    business2, location2 = list(LEVEL2_BUSINESS_CHECKS), list(LEVEL2_LOCATION_CHECKS)
    business4, location4 = list(LEVEL4_BUSINESS_CHECKS), list(LEVEL4_LOCATION_CHECKS)
    if control_on():
        business2 = [key for key in business2 if key != CHECK_PHONE_LINE] + [CHECK_CONTROL]
        business4 = [key for key in business4 if key != CHECK_WEBSITE_CONTROL]
    return {2: (business2, location2), 4: (business4, location4)}


def level_lists(
    profile: src_models.LanyardProfile, primary: src_models.CompanyLocation | None = None
) -> dict[int, tuple[list[str], list[str]]]:
    """{2: (business checks, main-location checks), 4: (...)}: what Levels 2 and 4 need for this business. With
    LANYARD_TYPE_LEVELS off it is the fixed lists (plus control while LANYARD_CONTROL_CHECK is on). With it on, the
    business type picks (CR-11): an online store needs its main channel checked instead of a Google listing and has no
    Street View; a business whose main location is mobile or online has no Street View either."""
    fixed = fixed_lists()
    business2, location2 = list(fixed[2][0]), list(fixed[2][1])
    business4, location4 = list(fixed[4][0]), list(fixed[4][1])
    if type_levels_on():
        from src.api.services import lanyard_facts  # imports this module

        kind = lanyard_facts.effective_type(profile)
        if primary is None:
            primary = primary_location(profile.company_id)
        if kind == lanyard_facts.TYPE_ONLINE:
            location2.remove(CHECK_GOOGLE_LISTING)
            business2.append(CHECK_ONLINE_CHANNEL)
        if kind == lanyard_facts.TYPE_ONLINE or (primary is not None and primary.location_type in ("mobile", "online")):
            location4.remove(CHECK_STREETVIEW)
    return {2: (business2, location2), 4: (business4, location4)}


def satisfied(check_key: str, status: str | None) -> bool:
    """Passed or Verified; a dropship store's photos marked not needed count while LANYARD_TYPE_LEVELS is on."""
    if status in CHECK_OK:
        return True
    return status == CHECK_NOT_NEEDED and check_key == CHECK_PHOTOS and type_levels_on()


def level2_missing(profile: src_models.LanyardProfile, checks: list | None = None) -> list[dict]:
    """The Level 2 checks not yet Passed or Verified: [{check_key, location_id, status}] (status None: not written)."""
    if checks is None:
        checks = list(profile.checks.all())
    primary = primary_location(profile.company_id)
    business, location = level_lists(profile, primary)[2]
    by_key = {(check.location_id, check.check_key): check for check in checks}
    wanted = [(None, key) for key in business]
    wanted += [(primary.id if primary else None, key) for key in location]
    missing = []
    for location_id, key in wanted:
        check = by_key.get((location_id, key)) if (location_id or key in business) else None
        if check is None or not satisfied(key, check.status):
            missing.append({"check_key": key, "location_id": location_id, "status": check.status if check else None})
    return missing


def level4_missing(profile: src_models.LanyardProfile, checks: list | None = None) -> list[dict]:
    """The Level 4 checks not yet Passed or Verified, like level2_missing."""
    if checks is None:
        checks = list(profile.checks.all())
    primary = primary_location(profile.company_id)
    business, location = level_lists(profile, primary)[4]
    by_key = {(check.location_id, check.check_key): check for check in checks}
    wanted = [(None, key) for key in business]
    wanted += [(primary.id, key) for key in location] if primary else []
    missing = []
    for location_id, key in wanted:
        check = by_key.get((location_id, key))
        if check is None or not satisfied(key, check.status):
            missing.append({"check_key": key, "location_id": location_id, "status": check.status if check else None})
    if not primary:
        missing += [{"check_key": key, "location_id": None, "status": None} for key in location]
    return missing


def level4_days(profile: src_models.LanyardProfile, now: datetime.datetime | None = None) -> int:
    """Whole days the shop has held Level 3 without a break (0 below Level 3)."""
    if profile.level3_since is None:
        return 0
    return max(0, ((now or timezone.now()) - profile.level3_since).days)


def trade_check(profile: src_models.LanyardProfile, checks: list | None = None) -> src_models.LanyardCheck | None:
    if checks is None:
        return profile.checks.filter(location__isnull=True, check_key=CHECK_TRADE).first()
    return next((c for c in checks if c.location_id is None and c.check_key == CHECK_TRADE), None)


def refresh_trade(profile: src_models.LanyardProfile, actor: auth_models.User | None = None) -> dict:
    """Re-reads the trade proof (lanyard_trade.level3_proof), writes the trade check and recomputes the level. Run
    daily (refresh_lanyard_levels), after an email sync, an excluded sender, and a direct brand's approval. Returns the
    proof."""
    proof = lanyard_trade.level3_proof(profile.company_id)
    if proof["proof"] and proof["current"]:
        status = CHECK_PASSED
    elif proof["proof"]:
        status = CHECK_EXPIRED
    else:
        status = CHECK_NOT_PROVIDED
    existing = trade_check(profile)
    now = timezone.now()
    defaults = {
        "level": 3,
        "status": status,
        "provider": PROVIDER_AUTO,
        "value_checked": {"proof": proof["proof"]},
        "evidence": proof,
        # When the state last changed; unchanged days keep the date the shop first earned (or lost) it.
        "checked_at": existing.checked_at if existing and existing.status == status and existing.checked_at else now,
    }
    src_models.LanyardCheck.objects.update_or_create(
        profile=profile, location=None, check_key=CHECK_TRADE, defaults=defaults
    )
    if existing is None or existing.status != status:
        log_event(profile, actor, EVENT_CHECK, check_key=CHECK_TRADE, status=status, proof=proof["proof"])
    compute_level(profile, actor)
    return proof


def refresh_trade_for_company(company_id: int, actor: auth_models.User | None = None) -> None:
    """refresh_trade for a company's submitted Lanyard, if it has one; failures are logged, never raised (callers are
    other flows that must not fail because of Level 3)."""
    try:
        profile = src_models.LanyardProfile.objects.filter(company_id=company_id, submitted_at__isnull=False).first()
        if profile is not None:
            refresh_trade(profile, actor)
    except Exception:
        logger.exception("Lanyard trade refresh failed for company %s", company_id)


_LEVEL_FIELDS = [
    "status",
    "level",
    "level_hold_until",
    "level3_since",
    "level4_hold_until",
    "level_changed_at",
    "submitted_at",
]


def compute_level(profile: src_models.LanyardProfile, actor: auth_models.User | None) -> tuple[str, int]:
    """Sets the level and status from the checks and open requests (a reviewer never sets a level by hand), with the
    profile row locked so two jobs can't race. See "Lanyard level data flow":
    - Level 1 once submitted with the email confirmed and an Owner or Admin who can act (Level 0 otherwise); Level 2
      when every Level 2 check is Passed or Verified; Level 3 when, on top of Level 2, the trade check is Passed
      (refresh_trade keeps it current); Level 4 after 90 days at Level 3 with every Level 4 check settled.
    - A Level 2 shop whose check is back in review (a changed detail) keeps Level 2 for 14 days, with the status In
      review; a Failed or Expired Level 2 check, or the 14 days running out, drops it at once.
    - Needs info while any request is open; Verified at Level 2 with nothing held; else In review. Not verified when a
      Level 2 check has been Failed for 14 days without a fix (or a reviewer said so); it stays until Level 2.
    Every level change writes a LanyardLevelHistory row with the check keys that caused it.
    Returns the (old status, old level); the caller tells the shop about a change."""
    Profile = src_models.LanyardProfile
    if profile.status == Profile.STATUS_DRAFT or profile.submitted_at is None:
        return (profile.status, profile.level)
    with transaction.atomic():
        list(Profile.objects.select_for_update().filter(id=profile.id).values_list("id", flat=True))
        profile.refresh_from_db(fields=_LEVEL_FIELDS)
        return _compute_level(profile, actor)


def _compute_level(profile: src_models.LanyardProfile, actor: auth_models.User | None) -> tuple[str, int]:
    Profile = src_models.LanyardProfile
    old = (profile.status, profile.level)
    if profile.status == Profile.STATUS_DRAFT or profile.submitted_at is None:
        return old
    now = timezone.now()
    sync_can_act(profile)
    if control_on():
        from src.api.services import lanyard_control  # imports this module

        lanyard_control.sync_holder(profile)
    _expire_checks(profile, now)
    checks = list(profile.checks.all())
    missing1 = level1_missing(profile, checks, now)
    missing = level2_missing(profile, checks)
    failed = any(item["status"] in CHECK_SETTLED_BAD for item in missing)
    open_requests = profile.requests.filter(answered_at__isnull=True, closed_at__isnull=True).exists()

    if missing1:
        level, hold = 0, None
    elif not missing:
        level, hold = 2, None
    elif profile.level >= 2 and not failed and (profile.level_hold_until is None or profile.level_hold_until > now):
        level, hold = 2, profile.level_hold_until or now + datetime.timedelta(days=LEVEL_HOLD_DAYS)
    else:
        level, hold = 1, None
    trade = trade_check(profile, checks)
    if level == 2 and trade is not None and trade.status == CHECK_PASSED:
        level = 3

    # Level 4: Level 3 for LEVEL4_DAYS in a row and every Level 4 check settled, with the same 14-day hold as Level 2.
    level3_since = (profile.level3_since or now) if level >= 3 else None
    hold4 = None
    level4_open: list[dict] = []
    if level == 3:
        level4_open = level4_missing(profile, checks)
        long_enough = level3_since <= now - datetime.timedelta(days=LEVEL4_DAYS)
        failed4 = any(item["status"] in CHECK_SETTLED_BAD for item in level4_open)
        held = profile.level4_hold_until
        if long_enough and not level4_open:
            level = 4
        elif long_enough and profile.level == 4 and not failed4 and (held is None or held > now):
            level, hold4 = 4, held or now + datetime.timedelta(days=LEVEL_HOLD_DAYS)

    # Risk flags (lanyard_flags): while one is open the level can't rise (it can still drop); a flag our team
    # confirmed with "close" keeps the shop Not verified at Level 1 at most.
    from src.api.services import lanyard_flags  # imports this module

    flag_open, flag_closed = lanyard_flags.level_effect(profile)
    if flag_open and level > old[1]:
        level = old[1]
    if flag_closed:
        level = min(level, 1)
    if level < 4:
        hold4 = None
    if level < 3:
        level3_since = None
    if level < 2:
        hold = None

    if flag_closed:
        status = Profile.STATUS_NOT_VERIFIED
    elif open_requests:
        status = Profile.STATUS_NEEDS_INFO
    elif level >= 2 and hold is None:
        status = Profile.STATUS_VERIFIED
    elif level >= 2:
        status = Profile.STATUS_IN_REVIEW  # the level holds while a person looks at the changed detail again
    elif profile.status == Profile.STATUS_NOT_VERIFIED or _failed_too_long(checks, missing, now):
        status = Profile.STATUS_NOT_VERIFIED
    else:
        status = Profile.STATUS_IN_REVIEW

    reached3 = level >= 3 and old[1] < 3
    current = (profile.status, profile.level, profile.level_hold_until, profile.level3_since, profile.level4_hold_until)
    if (status, level, hold, level3_since, hold4) != current:
        profile.status, profile.level, profile.level_hold_until = status, level, hold
        profile.level3_since, profile.level4_hold_until = level3_since, hold4
        fields = ["status", "level", "level_hold_until", "level3_since", "level4_hold_until", "updated_at"]
        if level != old[1]:
            profile.level_changed_at = now
            fields.append("level_changed_at")
        profile.save(update_fields=fields)
        if level != old[1]:
            src_models.LanyardLevelHistory.objects.create(
                profile=profile,
                from_level=old[1],
                to_level=level,
                cause_check_keys=(
                    ["risk_flag"]
                    if flag_closed and level < old[1]
                    else _level_cause(profile, old[1], level, checks, missing1, missing, level4_open, now)
                ),
                actor=actor,
                at=now,
            )
        if old != (status, level):
            log_event(
                profile,
                actor,
                EVENT_LEVEL,
                status_from=old[0],
                status_to=status,
                level_from=old[1],
                level_to=level,
                hold_until=hold,
            )
            profile_id = profile.id
            if status == Profile.STATUS_VERIFIED and old[0] != Profile.STATUS_VERIFIED and old[1] < 2:
                transaction.on_commit(lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_VERIFIED, {}))
            elif level == 4 and old[1] < 4:
                transaction.on_commit(lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_FULLY_VERIFIED, {}))
            elif level == 3 and old[1] == 4:
                why4 = _level4_drop_reason(level4_open)
                transaction.on_commit(
                    lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_LEVEL4_DROPPED, {"reason": why4})
                )
            elif level == 3 and old[1] < 3:
                transaction.on_commit(lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_TRADE_VERIFIED, {}))
            elif level == 2 and old[1] >= 3:
                reason = trade_drop_reason(trade)
                transaction.on_commit(
                    lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_TRADE_DROPPED, {"reason": reason})
                )
            elif level == 1 and old[1] >= 2:
                why = _level2_drop_reason(missing)
                transaction.on_commit(
                    lambda: _email_shop_in_background(profile_id, SHOP_EMAIL_LEVEL_DROPPED, {"reason": why, "level": 1})
                )
            elif level == 0 and old[1] >= 1:
                why0 = _level1_drop_reason(missing1)
                transaction.on_commit(
                    lambda: _email_shop_in_background(
                        profile_id, SHOP_EMAIL_LEVEL_DROPPED, {"reason": why0, "level": 0, "level_from": old[1]}
                    )
                )
            # Brands see Levels 2 to 4 and the status: a drop from Level 1 to 0 changes nothing they see.
            dropped = level < old[1] and old[1] >= 2
            not_verified = status == Profile.STATUS_NOT_VERIFIED and old[0] != status and old[1] >= 1
            if dropped or not_verified:
                from src.api.services import lanyard_alerts  # imports this module

                lanyard_alerts.tell_brands(profile, old[1], level, status)
    if reached3:
        # The Level 4 checks start once a shop has Level 3 (nothing is spent on shops below it).
        from src.api.services import lanyard_level4  # imports this module

        lanyard_level4.start_in_background(profile.id)
    return old


def _failed_too_long(checks: list, missing: list[dict], now: datetime.datetime) -> bool:
    """A Level 2 check Failed NOT_VERIFIED_DAYS ago or more and still not fixed."""
    by_key = {(check.location_id, check.check_key): check for check in checks}
    cutoff = now - datetime.timedelta(days=NOT_VERIFIED_DAYS)
    for item in missing:
        check = by_key.get((item["location_id"], item["check_key"]))
        if check is not None and check.status == CHECK_FAILED and check.checked_at and check.checked_at <= cutoff:
            return True
    return False


def _level_cause(
    profile: src_models.LanyardProfile,
    old_level: int,
    level: int,
    checks: list,
    missing1: list[dict],
    missing: list[dict],
    level4_open: list[dict],
    now: datetime.datetime,
) -> list[str]:
    """The check keys behind a level change: for a drop, what no longer holds at the level lost (failed ones first);
    for a rise, the check that completed the new level (or "days_at_level3" when the 90 days did)."""
    if level < old_level:
        if level < 1:
            items = missing1
        elif level < 2:
            items = [item for item in missing if item["status"] in CHECK_SETTLED_BAD] or missing
        elif level < 3:
            return [CHECK_TRADE]
        else:
            items = [item for item in level4_open if item["status"] in CHECK_SETTLED_BAD] or level4_open
        return sorted({item["check_key"] for item in items})
    lists = level_lists(profile)
    by_level = {1: LEVEL1_BUSINESS_CHECKS, 2: lists[2][0] + lists[2][1], 3: [CHECK_TRADE], 4: lists[4][0] + lists[4][1]}
    # Every level gained counts: a shop back from 1 to 3 rose because of the Level 2 check settled last.
    keys = [key for number in range(max(old_level, 0) + 1, level + 1) for key in by_level[number]]
    settled = [check for check in checks if check.check_key in keys and satisfied(check.check_key, check.status)]
    never = now - datetime.timedelta(days=36500)  # sorts first; naive or aware like the stored times
    latest = max(settled, key=lambda check: check.checked_at or never, default=None)
    if level == 4 and profile.level3_since:
        day90 = profile.level3_since + datetime.timedelta(days=LEVEL4_DAYS)
        if latest is None or (latest.checked_at or never) < day90:
            return ["days_at_level3"]
    return [latest.check_key] if latest else []


def _level4_drop_reason(missing: list[dict]) -> str:
    """Why Level 4 no longer holds, in the shop's words."""
    failed = [item for item in missing if item["status"] == CHECK_FAILED]
    labels = sorted({CHECK_LABELS.get(item["check_key"], item["check_key"]) for item in (failed or missing)})
    if failed:
        return "This check didn't pass: {}.".format("; ".join(labels))
    if missing:
        return "These checks were still open after {} days: {}.".format(LEVEL_HOLD_DAYS, "; ".join(labels))
    return "A risk flag on your Lanyard is open while we look."


def _level1_drop_reason(missing: list[dict]) -> str:
    keys = {item["check_key"] for item in missing}
    if CHECK_CAN_ACT in keys:
        return "Nobody at your shop can act for the business on AftermarketScout: an Owner or Admin has to be added."
    return "Your account email isn't confirmed yet. Open the link we emailed you, or ask for a new one in Lanyard."


def _level2_drop_reason(missing: list[dict]) -> str:
    """Why Level 2 no longer holds, in the shop's words: a failed check, or checks still open when the 14 days ran
    out."""
    failed = [item for item in missing if item["status"] in CHECK_SETTLED_BAD]
    items = failed or missing
    labels = sorted({CHECK_LABELS.get(item["check_key"], item["check_key"]) for item in items})
    if any(item["status"] == CHECK_EXPIRED for item in failed):
        return "This has expired: {}.".format("; ".join(labels))
    if failed:
        return "This check didn't pass: {}.".format("; ".join(labels))
    return "These checks were still open after {} days: {}.".format(LEVEL_HOLD_DAYS, "; ".join(labels))


def trade_drop_reason(trade: src_models.LanyardCheck | None) -> str:
    """Why the trade check no longer holds, in the shop's words."""
    proof = (trade.evidence or {}) if trade else {}
    if proof.get("proof") and not proof.get("current"):
        last = proof.get("last_order_on")
        when = datetime.date.fromisoformat(last).strftime("%b %-d, %Y") if last else None
        return "We haven't seen an order in the last {} days{}.".format(
            lanyard_trade.CURRENT_DAYS, " (the last one was on {})".format(when) if when else ""
        )
    return "The proof of regular trade we had no longer holds (a connection or approval ended, or orders stopped)."


def reply_request(company_id: int, user: auth_models.User, request_id: int, data: dict) -> dict:
    """Owner or Admin answers something our reviewer asked; with none left open the profile is back In review."""
    require_editor(user, company_id)
    with transaction.atomic():
        request = (
            src_models.LanyardRequest.objects.select_for_update()
            .filter(id=request_id, profile__company_id=company_id, closed_at__isnull=True)
            .first()
        )
        if request is None:
            raise LanyardError("That request is no longer open", ERROR_NOT_FOUND, 404)
        profile = request.profile
        request.reply = data["reply"].strip()
        request.answered_at = timezone.now()
        request.answered_by = user
        request.save(update_fields=["reply", "answered_at", "answered_by"])
        log_event(profile, user, EVENT_REQUEST_ANSWERED, request_id=request.id)
        compute_level(profile, user)
        profile_id, request_pk = profile.id, request.id
        transaction.on_commit(lambda: _notify_reply_in_background(profile_id, request_pk))
    return profile_payload(profile, user)


def _notify_reply_in_background(profile_id: int, request_id: int) -> None:
    threading.Thread(target=_notify_reply, args=(profile_id, request_id), daemon=True).start()


def _notify_reply(profile_id: int, request_id: int) -> None:
    try:
        request = src_models.LanyardRequest.objects.select_related("profile__company").get(id=request_id)
        company = request.profile.company
        notifications.send_staff_notice(
            "Lanyard reply: {}".format(company.name),
            [
                "{} (company {}) answered a request on its Lanyard (profile {}).".format(
                    company.name, company.id, profile_id
                ),
                "We asked: {}".format(request.message),
                "They replied: {}".format(request.reply or "-"),
            ],
        )
    except Exception:
        logger.exception("Lanyard reply notice failed for profile %s", profile_id)
    finally:
        close_old_connections()


SHOP_EMAIL_VERIFIED = "verified"
SHOP_EMAIL_NEEDS_INFO = "needs_info"
SHOP_EMAIL_CHECK_FAILED = "check_failed"
SHOP_EMAIL_TRADE_VERIFIED = "trade_verified"
SHOP_EMAIL_TRADE_DROPPED = "trade_dropped"
SHOP_EMAIL_LEVEL_DROPPED = "level_dropped"
SHOP_EMAIL_RECHECK = "recheck"
SHOP_EMAIL_FULLY_VERIFIED = "fully_verified"
SHOP_EMAIL_LEVEL4_DROPPED = "level4_dropped"
SHOP_EMAIL_CONTROL_NEEDED = "control_needed"


# Management commands set this to False: a daemon thread dies with the process before the email goes out.
SEND_IN_THREAD = True


def _email_shop_in_background(profile_id: int, kind: str, context: dict) -> None:
    if not SEND_IN_THREAD:
        _email_shop(profile_id, kind, context)
        return
    threading.Thread(target=_email_shop, args=(profile_id, kind, context), daemon=True).start()


def _email_shop(profile_id: int, kind: str, context: dict) -> None:
    """Tells the shop's Owners and Admins: we need something, a check failed (with the reason), or it is verified."""
    try:
        profile = src_models.LanyardProfile.objects.select_related("company").get(id=profile_id)
        company = profile.company
        url = "{}/settings/lanyard".format(settings.FRONTEND_BASE_URL.rstrip("/"))
        if kind == SHOP_EMAIL_VERIFIED:
            subject = "{} is verified on AftermarketScout".format(company.name)
            lines = [
                "We checked your Lanyard and {} is now a Verified business (Level 2).".format(company.name),
                "Brands that sell direct can see your level when you apply to them.",
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_NEEDS_INFO:
            subject = "We need something for your Lanyard"
            lines = ["We're checking the Lanyard for {} and need one thing from you:".format(company.name)]
            lines += ['"{}"'.format(context.get("message", ""))]
            lines += ["Reply or update it in Settings, Lanyard. We'll pick it up from there."]
            button = "Answer in Lanyard"
        elif kind == SHOP_EMAIL_TRADE_VERIFIED:
            subject = "{} is a Verified trade shop on AftermarketScout".format(company.name)
            lines = [
                "{} now has Verified trade (Level 3) on its Lanyard: we can see it buys parts regularly.".format(
                    company.name
                ),
                "It holds while we see at least one order every {} days.".format(lanyard_trade.CURRENT_DAYS),
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_LEVEL_DROPPED and context.get("level") == 0:
            subject = "Your Lanyard is no longer registered"
            lines = [
                "{} is no longer Registered (Level 1) on its Lanyard.".format(company.name),
                context.get("reason", ""),
                "Open your Lanyard to see what's left; it comes back once it's done.",
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_LEVEL_DROPPED:
            subject = "Your Lanyard is back to Level 1"
            lines = [
                "{} is no longer a Verified business (Level 2).".format(company.name),
                context.get("reason", ""),
                "Open your Lanyard to see what's left; it comes back once the checks pass.",
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_RECHECK:
            subject = context.get("subject") or "Something changed on your Lanyard"
            lines = list(context.get("lines") or [])
            lines.append("You keep your level for {} days while we look.".format(LEVEL_HOLD_DAYS))
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_FULLY_VERIFIED:
            subject = "{} is Fully verified on AftermarketScout".format(company.name)
            lines = [
                "{} is now Fully verified (Level 4), the highest level on Lanyard.".format(company.name),
                "Brands you share your Lanyard with can see it, and brands that ask for Level 4 can approve you.",
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_LEVEL4_DROPPED:
            subject = "Your Lanyard is back to Verified trade (Level 3)"
            lines = [
                "{} is no longer Fully verified (Level 4).".format(company.name),
                context.get("reason", ""),
                "Open your Lanyard to see what's left; Level 4 comes back once it's settled.",
            ]
            button = "Open your Lanyard"
        elif kind == SHOP_EMAIL_CONTROL_NEEDED:
            subject = "Confirm you run {}".format(company.name)
            lines = [
                "Lanyard now asks every business to confirm it runs the business it lists.",
                "It takes a minute: we email a code to an address at your website, or we call you.",
                "{} keeps its level until {} while you do.".format(company.name, context.get("until", "then")),
            ]
            button = "Confirm in Lanyard"
            url += "?section=business"
        elif kind == SHOP_EMAIL_TRADE_DROPPED:
            subject = "Your Lanyard is back to Verified business (Level 2)"
            lines = [
                "{} no longer has Verified trade (Level 3).".format(company.name),
                context.get("reason", ""),
                "It comes back on its own once we see an order again. Check Settings, Lanyard, Connections.",
            ]
            button = "Open your Lanyard"
        else:
            subject = "A check on your Lanyard didn't pass"
            lines = [
                "{}: {}".format(CHECK_LABELS.get(context.get("check_key"), "A check"), context.get("reason", "")),
                "Fix it in Settings, Lanyard. If you think we got it wrong, tell us at support@aftermarketscout.com.",
            ]
            button = "Open your Lanyard"
        notifications.send_company_users_email(
            company,
            src_enums.NotificationEmailType.LANYARD_SHOP_UPDATE,
            {"subject": subject, "lines": lines, "button": button, "app_url": url},
            admins_only=True,
        )
    except Exception:
        logger.exception("Lanyard shop email (%s) failed for profile %s", kind, profile_id)
    finally:
        close_old_connections()
