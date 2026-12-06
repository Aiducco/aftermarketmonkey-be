"""Lanyard: a shop's verified business profile (build step 1: Settings, Lanyard).

One profile per company, created as a Draft the first time someone opens it. Trade name, phone and website stay on
Company (shared with General Info) and the address on the primary CompanyLocation (shared with Shop Locations); the
profile row holds only what is new. Owners and Admins (UserProfile.is_company_admin) edit and submit; Members read.
"""

import difflib
import logging
import re

from cryptography import fernet
from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import IntegrityError, transaction
from django.utils import timezone

from src import models as src_models
from src.integrations.services import google_places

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

# Check states (build plan, "Check states").
CHECK_PENDING = "pending"
CHECK_PASSED = "passed"
CHECK_NEEDS_REVIEW = "needs_review"
CHECK_VERIFIED = "verified"
CHECK_FAILED = "failed"
CHECK_NOT_PROVIDED = "not_provided"
CHECK_EXPIRED = "expired"

CHECK_GOOGLE_LISTING = "google_listing"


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
        "created_at": document.created_at.isoformat(),
    }


def _business_payload(profile: src_models.LanyardProfile, company: src_models.Company) -> dict:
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
        "google_place_id": profile.google_place_id,
        "google_place": profile.google_place,
    }


def _location_payload(location: src_models.CompanyLocation | None, company: src_models.Company) -> dict:
    if location is None:
        # No Shop Location yet: what sign-up gave us (city, state, ZIP), saved as a location on first save.
        return {
            "id": None,
            "address1": None,
            "address2": None,
            "city": company.city,
            "state": company.state_province,
            "postal_code": company.postal_code,
            "country": company.country or "US",
            "location_type": None,
            "google_place_id": None,
            "address_type": None,
            "is_mailbox": None,
            "address_checked_at": None,
            "source": "signup",
        }
    return {
        "id": location.id,
        "address1": location.address1,
        "address2": location.address2,
        "city": location.city,
        "state": location.state,
        "postal_code": location.postal_code,
        "country": location.country,
        "location_type": location.location_type,
        "google_place_id": location.google_place_id,
        "address_type": location.address_type,
        "is_mailbox": location.is_mailbox,
        "address_checked_at": location.address_checked_at.isoformat() if location.address_checked_at else None,
        "source": "shop_locations",
    }


def _part_status(filled: int, required: int) -> str:
    if filled >= required:
        return PART_DONE
    return PART_PARTIAL if filled else PART_TODO


def _parts(business: dict, location: dict, photos: list[dict], certificate: dict | None) -> list[dict]:
    business_missing = [key for key in _BUSINESS_REQUIRED if not business.get(key)]
    business_filled = [key for key in _BUSINESS_REQUIRED if business.get(key)]

    address_missing = [key for key in _ADDRESS_REQUIRED if not location.get(key)]
    location_keys = _ADDRESS_REQUIRED + ["location_type"]
    location_missing = address_missing + ([] if location.get("location_type") else ["location_type"])
    location_filled = len(location_keys) - len(location_missing)

    photo_types = {photo["type"] for photo in photos}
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
            "status": _part_status(location_filled, len(location_keys)),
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


def _prefilled(business: dict, location: dict, profile: src_models.LanyardProfile) -> list[dict]:
    """What came from elsewhere, and from where (Overview's "Filled in for you")."""
    items = []
    if business.get("trade_name") or business.get("phone") or business.get("website"):
        items.append({"key": "trade_name_phone_website", "source": "general_info"})
    if location.get("address1") or location.get("city"):
        items.append(
            {"key": "address", "source": "shop_locations" if location.get("id") else "signup"},
        )
    if profile.google_place_id:
        items.append({"key": "google_listing", "source": "google"})
    if profile.main_contact_id:
        items.append({"key": "main_contact", "source": "members"})
    return items


def profile_payload(profile: src_models.LanyardProfile, user: auth_models.User) -> dict:
    company = profile.company
    location = primary_location(profile.company_id)
    documents = list(profile.documents.order_by("-created_at", "-id"))
    # Newest of each kind wins; older files stay for the record.
    photos = []
    seen_photo_types = set()
    for document in documents:
        if document.type in PHOTO_TYPES and document.type not in seen_photo_types:
            seen_photo_types.add(document.type)
            photos.append(_document_payload(document))
    certificate_row = next((document for document in documents if document.type in CERTIFICATE_TYPES), None)
    certificate = _document_payload(certificate_row) if certificate_row else None
    ein_letter_row = next((document for document in documents if document.type == DOC_EIN_LETTER), None)

    business = _business_payload(profile, company)
    location_data = _location_payload(location, company)
    parts = _parts(business, location_data, photos, certificate)
    submitted_by = profile.submitted_by
    return {
        "id": profile.id,
        "status": profile.status,
        "level": profile.level,
        "can_edit": can_edit(user, profile.company_id),
        "company_name": company.name,
        "business": business,
        "location": location_data,
        "photos": photos,
        "certificate": certificate,
        "ein_letter": _document_payload(ein_letter_row) if ein_letter_row else None,
        "parts": parts,
        "parts_done": sum(1 for part in parts if part["status"] == PART_DONE),
        "prefilled": _prefilled(business, location_data, profile),
        "members": _members(profile.company_id),
        "checks": _checks_payload(profile),
        "updated_at": profile.updated_at.isoformat(),
        "submitted_at": profile.submitted_at.isoformat() if profile.submitted_at else None,
        "submitted_by_name": (submitted_by.get_full_name() or submitted_by.email) if submitted_by else None,
        "started": profile.events.exclude(action=EVENT_CREATED).exists(),
    }


def get_profile(company_id: int, user: auth_models.User) -> dict:
    profile = get_or_create_profile(company_id, user)
    return profile_payload(profile, user)


def _checks_payload(profile: src_models.LanyardProfile) -> dict:
    """Each check the shop sees, by key: status, when and the note meant for the shop (never the internal note)."""
    return {
        check.check_key: {
            "status": check.status,
            "checked_at": check.checked_at.isoformat() if check.checked_at else None,
            "note": check.note_to_shop,
            "evidence": check.evidence if check.check_key == CHECK_GOOGLE_LISTING else None,
        }
        for check in profile.checks.all()
    }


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

        # The listing check compared names; a new trade or legal name runs it again on the stored listing (no call).
        if profile.google_place and ({"trade_name", "legal_name"} & set(changed)):
            _run_listing_check(profile, profile.google_place)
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


def _run_listing_check(profile: src_models.LanyardProfile, place: dict) -> src_models.LanyardCheck:
    """Google listing at that address, open (Level 2): open, same address and a similar name passes; anything else
    goes to our review with a note, and never blocks the shop."""
    company = profile.company
    location = primary_location(profile.company_id)
    parts = place.get("address_parts") or {}
    is_open = place.get("business_status") == "OPERATIONAL"
    name_ok = _names_match(place.get("name"), company.name, profile.legal_name)
    address_known = bool(location and location.address1)
    address_ok = (not address_known) or _street_key(location.address1, location.postal_code) == _street_key(
        parts.get("address1"), parts.get("postal_code")
    )
    notes = []
    if not is_open:
        notes.append("Google shows this listing as not open.")
    if not name_ok:
        notes.append("The name on Google is different from your business name. We'll look at this after you submit.")
    if not address_ok:
        notes.append("The address on Google is different from your shop address. We'll look at this after you submit.")
    status = CHECK_PASSED if (is_open and name_ok and address_ok) else CHECK_NEEDS_REVIEW
    check, _ = src_models.LanyardCheck.objects.update_or_create(
        profile=profile,
        check_key=CHECK_GOOGLE_LISTING,
        defaults={
            "level": 2,
            "status": status,
            "provider": "google_places",
            "value_checked": {
                "place_id": place.get("place_id"),
                "trade_name": company.name,
                "legal_name": profile.legal_name,
                "address1": location.address1 if location else None,
                "postal_code": location.postal_code if location else None,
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
    log_event(profile, None, EVENT_CHECK, check_key=CHECK_GOOGLE_LISTING, status=status)
    return check


def _fill_location_from_place(company_id: int, place: dict) -> list[str]:
    """A shop with no street address yet takes the listing's; one that has an address keeps it (the check compares
    them instead). The listing id goes on the primary location either way."""
    parts = place.get("address_parts") or {}
    location = primary_location(company_id)
    filled = []
    if location is None and parts.get("address1") and parts.get("city") and parts.get("state"):
        company = src_models.Company.objects.get(id=company_id)
        location = src_models.CompanyLocation(
            company_id=company_id,
            label="Main shop",
            name=company.name,
            is_primary=True,
            address1=parts["address1"],
            address2=parts.get("address2") or None,
            city=parts["city"],
            state=parts["state"],
            postal_code=parts.get("postal_code") or "",
            country=parts.get("country") or "US",
            phone=place.get("phone"),
        )
        filled.append("address")
    elif location is not None and not location.address1 and parts.get("address1"):
        for key in ("address1", "city", "state", "postal_code"):
            setattr(location, key, parts.get(key) or getattr(location, key))
        location.address2 = parts.get("address2") or location.address2
        filled.append("address")
    if location is None:
        return filled
    location.google_place_id = place.get("place_id")
    location.save()
    return filled


def set_listing(company_id: int, user: auth_models.User, place_id: str, session_token: str | None) -> dict:
    """Links the shop's Google listing: stores it, fills website and phone when empty (and the address when there is
    none), and runs the listing check."""
    require_editor(user, company_id)
    if not google_places.is_configured():
        raise LanyardError("Business search isn't available yet", ERROR_NOT_CONFIGURED, 503)
    profile = get_or_create_profile(company_id, user)
    try:
        place = google_places.details(place_id, session_token)
    except google_places.GooglePlacesError as e:
        raise LanyardError(str(e), ERROR_PROVIDER, 502)

    with transaction.atomic():
        company = profile.company
        filled = []
        if not company.website and place.get("website"):
            company.website = place["website"]
            filled.append("website")
        if not company.phone and place.get("phone"):
            company.phone = place["phone"]
            filled.append("phone")
        if filled:
            company.save(update_fields=filled + ["updated_at"])
        filled += _fill_location_from_place(company_id, place)
        profile.google_place_id = place["place_id"]
        profile.google_place = place
        profile.save(update_fields=["google_place_id", "google_place", "updated_at"])
        _run_listing_check(profile, place)
        log_event(profile, user, EVENT_LISTING_LINKED, place_id=place["place_id"], filled=filled)
    return profile_payload(profile, user)


def clear_listing(company_id: int, user: auth_models.User) -> dict:
    """Unlinks the listing ("Change" or "Continue without a listing"); the check goes back to not provided."""
    require_editor(user, company_id)
    profile = get_or_create_profile(company_id, user)
    with transaction.atomic():
        old_place_id = profile.google_place_id
        profile.google_place_id = None
        profile.google_place = None
        profile.save(update_fields=["google_place_id", "google_place", "updated_at"])
        src_models.LanyardCheck.objects.filter(profile=profile, check_key=CHECK_GOOGLE_LISTING).update(
            status=CHECK_NOT_PROVIDED, checked_at=timezone.now(), note_to_shop=None, value_checked=None
        )
        if old_place_id:
            src_models.CompanyLocation.objects.filter(company_id=company_id, google_place_id=old_place_id).update(
                google_place_id=None
            )
        log_event(profile, user, EVENT_LISTING_UNLINKED, place_id=old_place_id)
    return profile_payload(profile, user)
