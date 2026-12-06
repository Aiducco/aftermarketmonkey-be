"""Lanyard: a shop's verified business profile (build step 1: Settings, Lanyard).

One profile per company, created as a Draft the first time someone opens it. Trade name, phone and website stay on
Company (shared with General Info) and the address on the primary CompanyLocation (shared with Shop Locations); the
profile row holds only what is new. Owners and Admins (UserProfile.is_company_admin) edit and submit; Members read.
"""

import logging

from django.contrib.auth import models as auth_models
from django.db import IntegrityError, transaction

from src import models as src_models

logger = logging.getLogger(__name__)

ERROR_ADMIN_REQUIRED = "admin_required"
ERROR_NOT_FOUND = "not_found"
ERROR_INVALID_FIELD = "invalid_field"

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
            "role": _member_label(row),
            "is_owner": (row.role or "") == "owner",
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
        "submitted_at": profile.submitted_at.isoformat() if profile.submitted_at else None,
        "submitted_by_name": (submitted_by.get_full_name() or submitted_by.email) if submitted_by else None,
        "started": profile.events.exclude(action=EVENT_CREATED).exists(),
    }


def get_profile(company_id: int, user: auth_models.User) -> dict:
    profile = get_or_create_profile(company_id, user)
    return profile_payload(profile, user)
