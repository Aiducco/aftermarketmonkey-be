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
import uuid

from cryptography import fernet
from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import IntegrityError, transaction
from django.utils import timezone

from src import models as src_models
from src.integrations.services import google_places, lanyard_storage, smarty

logger = logging.getLogger(__name__)

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_FOUND = "not_found"
ERROR_INVALID_FIELD = "invalid_field"
ERROR_NOT_CONFIGURED = "not_configured"
ERROR_PROVIDER = "provider_error"

PART_BUSINESS = "business"
PART_LOCATION = "location"
PART_PHOTOS = "photos"
PART_CERTIFICATE = "certificate"
PARTS = [PART_BUSINESS, PART_LOCATION, PART_PHOTOS, PART_CERTIFICATE]

PART_TODO = "todo"
PART_PARTIAL = "partial"
PART_DONE = "done"

DOC_RESALE_CERTIFICATE = "resale_certificate"
DOC_SALES_TAX_PERMIT = "sales_tax_permit"
DOC_EIN_LETTER = "ein_letter"
DOC_PHOTO_STOREFRONT = "photo_storefront"
DOC_PHOTO_BAYS = "photo_bays"
DOC_PHOTO_INSIDE = "photo_inside"
PHOTO_TYPES = [DOC_PHOTO_STOREFRONT, DOC_PHOTO_BAYS, DOC_PHOTO_INSIDE]
CERTIFICATE_TYPES = [DOC_RESALE_CERTIFICATE, DOC_SALES_TAX_PERMIT]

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
    registration_state = (location.state if location else None) or company.state_province
    try:
        with transaction.atomic():
            profile = src_models.LanyardProfile.objects.create(
                company_id=company_id,
                main_contact=main_contact,
                registration_state=(registration_state or "").strip().upper()[:8] or None,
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
        "state": document.state,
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


def _check_payload(check: src_models.LanyardCheck) -> dict:
    """What the shop sees of a check: status, when and the note meant for it (never the internal note)."""
    return {
        "status": check.status,
        "checked_at": _iso(check.checked_at) if check.checked_at else None,
        "note": check.note_to_shop,
        "evidence": check.evidence,
    }


def _location_status(location: dict) -> tuple[str, list[str]]:
    """Address and shop type, and for the primary location the three photos (optional elsewhere)."""
    keys = _ADDRESS_REQUIRED + ["location_type"]
    missing = [key for key in keys if not location.get(key)]
    total = len(keys)
    if location["is_primary"]:
        photo_types = {photo["type"] for photo in location["photos"]}
        missing += [photo_type for photo_type in PHOTO_TYPES if photo_type not in photo_types]
        total += len(PHOTO_TYPES)
    return _part_status(total - len(missing), total), missing


def _location_payload(
    location: src_models.CompanyLocation,
    is_primary: bool,
    documents: list[src_models.LanyardDocument],
    checks: list[src_models.LanyardCheck],
) -> dict:
    # Newest photo of each kind wins; older files stay for the record.
    photos = []
    seen_photo_types = set()
    for document in documents:
        if document.location_id == location.id and document.type in PHOTO_TYPES:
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
        "google_place_id": location.google_place_id,
        "google_place": location.google_place,
        "address_type": location.address_type,
        "is_mailbox": location.is_mailbox,
        "address_checked_at": _iso(location.address_checked_at) if location.address_checked_at else None,
        "photos": photos,
        "checks": {check.check_key: _check_payload(check) for check in checks if check.location_id == location.id},
    }
    payload["status"], payload["missing"] = _location_status(payload)
    return payload


def _part_status(filled: int, required: int) -> str:
    if filled >= required:
        return PART_DONE
    return PART_PARTIAL if filled else PART_TODO


def _parts(business: dict, locations: list[dict], certificate: dict | None) -> list[dict]:
    """Business, the primary location (address and shop type), its photos, and the certificate."""
    business_missing = [key for key in _BUSINESS_REQUIRED if not business.get(key)]
    business_filled = [key for key in _BUSINESS_REQUIRED if business.get(key)]

    primary = locations[0] if locations else None
    location_keys = _ADDRESS_REQUIRED + ["location_type"]
    location_missing = [key for key in location_keys if not (primary or {}).get(key)]
    photo_types = {photo["type"] for photo in (primary or {}).get("photos", [])}
    photos_missing = [photo_type for photo_type in PHOTO_TYPES if photo_type not in photo_types]

    certificate_done = bool(certificate and certificate["status"] in ("confirmed", "verified"))
    certificate_status = PART_DONE if certificate_done else (PART_PARTIAL if certificate else PART_TODO)

    return [
        {
            "key": PART_BUSINESS,
            "status": _part_status(len(business_filled), len(_BUSINESS_REQUIRED)),
            "missing": business_missing,
        },
        {
            "key": PART_LOCATION,
            "status": _part_status(len(location_keys) - len(location_missing), len(location_keys)),
            "missing": location_missing,
        },
        {
            "key": PART_PHOTOS,
            "status": _part_status(len(PHOTO_TYPES) - len(photos_missing), len(PHOTO_TYPES)),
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
        _location_payload(location, index == 0, documents, checks)
        for index, location in enumerate(company_locations(profile.company_id))
    ]
    certificate_row = next((document for document in documents if document.type in CERTIFICATE_TYPES), None)
    certificate = _document_payload(certificate_row) if certificate_row else None
    ein_letter_row = next((document for document in documents if document.type == DOC_EIN_LETTER), None)

    business = _business_payload(profile, company)
    parts = _parts(business, locations, certificate)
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
            "state": company.state_province or None,
            "postal_code": company.postal_code or None,
        },
        "certificate": certificate,
        "ein_letter": _document_payload(ein_letter_row) if ein_letter_row else None,
        "parts": parts,
        "parts_done": sum(1 for part in parts if part["status"] == PART_DONE),
        "prefilled": _prefilled(business, locations, company, profile),
        "members": _members(profile.company_id),
        "checks": {check.check_key: _check_payload(check) for check in checks if check.location_id is None},
        "updated_at": _iso(profile.updated_at),
        "submitted_at": _iso(profile.submitted_at) if profile.submitted_at else None,
        "submitted_by_name": (submitted_by.get_full_name() or submitted_by.email) if submitted_by else None,
        "started": profile.events.exclude(action=EVENT_CREATED).exists(),
    }


def get_profile(company_id: int, user: auth_models.User) -> dict:
    profile = get_or_create_profile(company_id, user)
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
        if ein_digits and ein_digits != _decrypt_ein(profile):
            profile.ein_encrypted = _fernet().encrypt(ein_digits.encode()).decode()
            profile.ein_last4 = ein_digits[-4:]
            changed.append("ein")
        profile.save()

        # Listing checks compare names; a new trade or legal name runs them again on the stored listings (no call).
        if {"trade_name", "legal_name"} & set(changed):
            for location in company_locations(company_id):
                if location.google_place:
                    _run_listing_check(profile, location, location.google_place)
        log_event(profile, user, EVENT_BUSINESS_SAVED, fields=changed)
    return profile_payload(profile, user)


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


def _run_listing_check(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation, place: dict
) -> src_models.LanyardCheck:
    """Google listing at that address, open (Level 2), per location: open, the location's address and a name like the
    trade or legal name passes; anything else goes to our review with a note, and never blocks the shop."""
    company = profile.company
    parts = place.get("address_parts") or {}
    is_open = place.get("business_status") == "OPERATIONAL"
    name_ok = _names_match(place.get("name"), company.name, profile.legal_name)
    address_known = bool(location.address1)
    address_ok = (not address_known) or _street_key(location.address1, location.postal_code) == _street_key(
        parts.get("address1"), parts.get("postal_code")
    )
    notes = []
    if not is_open:
        notes.append("Google shows this listing as not open.")
    if not name_ok:
        notes.append("The name on Google is different from your business name. We'll look at this after you submit.")
    if not address_ok:
        notes.append("The address on Google is different from this address. We'll look at this after you submit.")
    status = CHECK_PASSED if (is_open and name_ok and address_ok) else CHECK_NEEDS_REVIEW
    check, _ = src_models.LanyardCheck.objects.update_or_create(
        profile=profile,
        location=location,
        check_key=CHECK_GOOGLE_LISTING,
        defaults={
            "level": 2,
            "status": status,
            "provider": "google_places",
            "value_checked": {
                "place_id": place.get("place_id"),
                "trade_name": company.name,
                "legal_name": profile.legal_name,
                "address1": location.address1,
                "postal_code": location.postal_code,
            },
            "evidence": {
                "name": place.get("name"),
                "address": place.get("address"),
                "business_status": place.get("business_status"),
                "name_matches": name_ok,
                "address_matches": address_ok if address_known else None,
            },
            "checked_at": timezone.now(),
            "note_to_shop": " ".join(notes) or None,
        },
    )
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_GOOGLE_LISTING, location_id=location.id, status=status)
    return check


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
    return profile_payload(profile, user)


def clear_listing(company_id: int, user: auth_models.User, location_id: int) -> dict:
    """Unlinks a location's listing ("Change" or "Not on Google"); its check goes back to not provided."""
    require_editor(user, company_id)
    location = _location_for(company_id, location_id)
    profile = get_or_create_profile(company_id, user)
    with transaction.atomic():
        old_place_id = location.google_place_id
        location.google_place_id = None
        location.google_place = None
        location.save(update_fields=["google_place_id", "google_place", "updated_at"])
        profile.save(update_fields=["updated_at"])
        src_models.LanyardCheck.objects.filter(
            profile=profile, location=location, check_key=CHECK_GOOGLE_LISTING
        ).update(status=CHECK_NOT_PROVIDED, checked_at=timezone.now(), note_to_shop=None, value_checked=None)
        log_event(profile, user, EVENT_LISTING_UNLINKED, location_id=location.id, place_id=old_place_id)
    return profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Location and the address check

_US_STATES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA",
    "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR",
    "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "PR",
}  # fmt: skip
_ADDRESS_FIELDS = ["address1", "address2", "city", "state", "postal_code"]
_NOTE_REVIEW_LATER = "We'll look at this after you submit."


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
        status, note = CHECK_PENDING, _NOTE_REVIEW_LATER
    elif not result.get("found"):
        status, note = CHECK_NEEDS_REVIEW, "We couldn't find this address. " + _NOTE_REVIEW_LATER
    elif result["address_type"] == "commercial" and result["is_mailbox"] is False:
        status, note = CHECK_PASSED, None
    else:
        status, note = CHECK_NEEDS_REVIEW, _NOTE_REVIEW_LATER
    src_models.LanyardCheck.objects.update_or_create(
        profile=profile,
        location=location,
        check_key=CHECK_ADDRESS,
        defaults={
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


def update_location(company_id: int, user: auth_models.User, location_id: int, data: dict) -> dict:
    """Saves one location (shared with Shop Locations): its address, name and shop type. A new address runs the
    address check and, with a linked listing, the listing check again."""
    require_editor(user, company_id)
    location = _location_for(company_id, location_id)
    profile = get_or_create_profile(company_id, user)
    cleaned = _clean_address(data)
    with transaction.atomic():
        address_changed = _apply_address(location, cleaned)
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
        has_check = profile.checks.filter(location=location, check_key=CHECK_ADDRESS).exists()
        if address_changed or not has_check:
            _run_location_checks(profile, location)
    return profile_payload(profile, user)


def create_location(company_id: int, user: auth_models.User, data: dict) -> dict:
    """Adds a location (it shows in Shop Locations too), from a Google listing, an address, or both (typed fields
    win over the listing's). The company's first location becomes its primary one."""
    require_editor(user, company_id)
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
    return profile_payload(profile, user)


# ---------------------------------------------------------------------------------------------------------------------
# Documents

MAX_UPLOAD_BYTES = 15 * 1024 * 1024
_IMAGE_MIMES = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp", "image/heic": "heic"}
_PDF_MIMES = {"application/pdf": "pdf"}
DOCUMENT_TYPES = PHOTO_TYPES + CERTIFICATE_TYPES + [DOC_EIN_LETTER]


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
    company_id: int, user: auth_models.User, document_type: str, upload, location_id: int | None = None
) -> dict:
    """Stores one file privately and records it. The newest file of each type is the one the profile uses (for
    photos: per location); older ones stay for the record. Photos need the location they show."""
    require_editor(user, company_id)
    if document_type not in DOCUMENT_TYPES:
        raise LanyardError("Unknown document type", ERROR_INVALID_FIELD, 400, field="type")
    location = None
    if document_type in PHOTO_TYPES:
        if not location_id:
            raise LanyardError("Which location is this photo of?", ERROR_INVALID_FIELD, 400, field="location_id")
        location = _location_for(company_id, location_id)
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
    with transaction.atomic():
        document = src_models.LanyardDocument.objects.create(
            profile=profile,
            location=location,
            type=document_type,
            file_key=key,
            file_name=(upload.name or "")[:255] or None,
            mime=mime,
            size=len(data),
            sha256=hashlib.sha256(data).hexdigest(),
            uploaded_by=user,
        )
        profile.save(update_fields=["updated_at"])
        log_event(profile, user, EVENT_DOCUMENT_UPLOADED, document_id=document.id, type=document_type)
    return profile_payload(profile, user)


def document_link(company_id: int, user: auth_models.User, document_id: int) -> dict:
    """A fresh short-lived link to one of the company's files (Members may view)."""
    document = src_models.LanyardDocument.objects.filter(id=document_id, profile__company_id=company_id).first()
    if document is None:
        raise LanyardError("File not found", ERROR_NOT_FOUND, 404)
    url = lanyard_storage.link(document.file_key, document.file_name)
    if url is None:
        raise LanyardError("File uploads aren't set up yet", ERROR_NOT_CONFIGURED, 503)
    return {"url": url, "expires_in": lanyard_storage.LINK_TTL_SECONDS}
