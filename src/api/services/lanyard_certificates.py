"""Lanyard resale certificates: the forms staff manage (this part), and later the certificates shops sign.

Templates: one row per version of a form. A new PDF, field map or list of states is a new version; wording,
validity, e-signature and active can be edited in place. Only one version of a code is active at a time.
"""

import csv
import datetime
import hashlib
import io
import json
import logging
import re
import threading
import zipfile

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.core.files.uploadedfile import UploadedFile
from django.db import close_old_connections, transaction
from django.db.models import Max
from django.utils import timezone

from src import constants as src_constants
from src import enums as src_enums
from src import models as src_models
from src.api.services import integrations as integrations_services
from src.api.services import lanyard
from src.api.services.lanyard import LanyardError
from src.domain import lanyard_certificates as rules
from src.domain import lanyard_lookups
from src.integrations.services import (
    lanyard_certificate_pdf,
    lanyard_storage,
    notifications,
)

logger = logging.getLogger(__name__)

MAX_TEMPLATE_BYTES = 10 * 1024 * 1024
_CODE_RE = re.compile(r"^[A-Z0-9][A-Z0-9-]{1,31}$")
SAMPLE_SELLER = rules.Party("Sample Brand Inc", "100 Supplier Way", "Dyersburg", "TN", "38024")
SAMPLE_BUYER = rules.Party("Sample Auto Repair LLC", "2401 W Broadway Rd", "Tempe", "AZ", "85282")


def _not_found() -> LanyardError:
    return LanyardError("That form doesn't exist", "template_not_found", status=404)


def _get(template_id: int) -> src_models.LanyardCertificateTemplate:
    template = src_models.LanyardCertificateTemplate.objects.filter(id=template_id).first()
    if template is None:
        raise _not_found()
    return template


def _payload(template: src_models.LanyardCertificateTemplate, detail: bool = False) -> dict:
    data = {
        "id": template.id,
        "code": template.code,
        "version": template.version,
        "name": template.name,
        "covers_states": template.covers_states or [],
        "pdf_file_name": template.pdf_file_name,
        "builtin": template.pdf_template_key.startswith(lanyard_certificate_pdf.BUILTIN_PREFIX),
        "statement_text": template.statement_text,
        "validity_rule": template.validity_rule or {},
        "accepts_electronic_signature": template.accepts_electronic_signature,
        "active": template.active,
        "notes": template.notes,
        "mapped_fields": len((template.field_map or {}).get("fields") or {}),
        "created_by": template.created_by.get_full_name() if template.created_by else None,
        "created_at": template.created_at.isoformat(),
        "updated_at": template.updated_at.isoformat(),
    }
    if detail:
        data["field_map"] = template.field_map or {}
        mapping = (template.field_map or {}).get("fields") or {}
        try:
            pdf_fields = lanyard_certificate_pdf.form_fields(
                lanyard_certificate_pdf.template_bytes(template.pdf_template_key)
            )
        except lanyard_certificate_pdf.CertificatePdfError:
            pdf_fields = []
        data["pdf_fields"] = [{**field, "mapped_to": mapping.get(field["name"])} for field in pdf_fields]
    return data


def list_templates() -> dict:
    templates = src_models.LanyardCertificateTemplate.objects.select_related("created_by").order_by("code", "-version")
    return {
        "templates": [_payload(t) for t in templates],
        "value_keys": [{"key": key, "label": label} for key, label in rules.VALUE_KEYS],
        "state_issued": [{"state": s, "name": n} for s, n in rules.STATE_ISSUED_STATES.items()],
    }


def get_template(template_id: int) -> dict:
    return _payload(_get(template_id), detail=True)


# ---------------------------------------------------------------------------------------------------------------------
# Parsing what staff send


def _states(value) -> list[str]:
    if isinstance(value, str):
        value = [s for s in re.split(r"[\s,]+", value) if s]
    if not isinstance(value, list):
        raise LanyardError("List the states as codes, e.g. AZ, TX", "invalid_states", field="covers_states")
    states = list(dict.fromkeys(str(s).strip().upper() for s in value))
    unknown = [s for s in states if s not in lanyard_lookups.STATE_NAMES]
    if unknown:
        raise LanyardError("Unknown state: {}".format(", ".join(unknown)), "invalid_states", field="covers_states")
    if not states:
        raise LanyardError("A form covers at least one state", "invalid_states", field="covers_states")
    return sorted(states)


def _json(value, field: str):
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value) if value.strip() else {}
    except json.JSONDecodeError as e:
        raise LanyardError("That isn't valid JSON ({})".format(e.msg), "invalid_json", field=field) from e


def _validity(value) -> dict:
    value = _json(value, "validity_rule") or {}
    if not isinstance(value, dict):
        raise LanyardError("Validity must be an object", "invalid_validity", field="validity_rule")
    if not value:
        return {}
    if value == {"until": "dec31"}:
        return value
    months = value.get("months")
    if set(value) == {"months"} and isinstance(months, int) and 1 <= months <= 120:
        return value
    raise LanyardError(
        'Use {} (the states\' own limits), {"months": 12} or {"until": "dec31"}',
        "invalid_validity",
        field="validity_rule",
    )


def _field_map(value, pdf: bytes) -> dict:
    value = _json(value, "field_map")
    if not isinstance(value, dict) or not isinstance(value.get("fields", {}), dict):
        raise LanyardError(
            'The field map is {"fields": {...}, "overlays": [...]}', "invalid_field_map", field="field_map"
        )
    known = {f["name"] for f in lanyard_certificate_pdf.form_fields(pdf)}
    unknown = [name for name in value.get("fields", {}) if name not in known]
    if unknown:
        raise LanyardError(
            "These fields aren't in the PDF: {}".format(", ".join(unknown[:5])), "invalid_field_map", field="field_map"
        )
    for item in value.get("overlays") or []:
        if not isinstance(item, dict) or not {"x", "y", "value"} <= set(item):
            raise LanyardError("Each overlay needs x, y and value", "invalid_field_map", field="field_map")
    return value


def _bool(value, default: bool) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    return str(value).lower() in ("1", "true", "yes", "on")


def _read_upload(upload: UploadedFile) -> bytes:
    if upload.size > MAX_TEMPLATE_BYTES:
        raise LanyardError("The PDF is over 10 MB", "file_too_large", field="file")
    data = upload.read()
    if not data.startswith(b"%PDF"):
        raise LanyardError("Upload the form as a PDF", "invalid_file", field="file")
    return data


# ---------------------------------------------------------------------------------------------------------------------
# Changes


def create_version(user: auth_models.User, data: dict, upload: UploadedFile | None) -> dict:
    """A new version of a form (or the first of a new code). Without a PDF, the latest version's PDF is reused; any
    field left out is copied from that version too. The new version is the active one."""
    code = str(data.get("code") or "").strip().upper()
    if not _CODE_RE.match(code):
        raise LanyardError("Use a short code like MTC or AZ-5000A", "invalid_code", field="code")
    previous = src_models.LanyardCertificateTemplate.objects.filter(code=code).order_by("-version").first()
    if upload is not None:
        pdf = _read_upload(upload)
    elif previous is not None:
        pdf = lanyard_certificate_pdf.template_bytes(previous.pdf_template_key)
    else:
        raise LanyardError("Upload the form's PDF", "file_required", field="file")
    try:
        lanyard_certificate_pdf.form_fields(pdf)
    except lanyard_certificate_pdf.CertificatePdfError as e:
        raise LanyardError(str(e), "invalid_file", field="file") from e

    def pick(name: str, fallback):
        value = data.get(name)
        return fallback if value is None else value

    name = str(pick("name", previous.name if previous else "")).strip()
    statement = str(pick("statement_text", previous.statement_text if previous else "")).strip()
    if not name:
        raise LanyardError("Give the form a name", "name_required", field="name")
    if not statement:
        raise LanyardError("Write what the signer agrees to", "statement_required", field="statement_text")
    covers = _states(pick("covers_states", previous.covers_states if previous else []))
    field_map = _field_map(pick("field_map", previous.field_map if previous else {}), pdf)
    validity = _validity(pick("validity_rule", previous.validity_rule if previous else {}))
    esign = _bool(data.get("accepts_electronic_signature"), previous.accepts_electronic_signature if previous else True)
    notes = str(pick("notes", (previous.notes if previous else "") or "")).strip() or None

    with transaction.atomic():
        version = (
            src_models.LanyardCertificateTemplate.objects.select_for_update()
            .filter(code=code)
            .aggregate(v=Max("version"))["v"]
            or 0
        ) + 1
        if upload is not None:
            key = "lanyard/templates/{}-v{}.pdf".format(code, version)
            try:
                lanyard_storage.put(key, pdf, "application/pdf")
            except lanyard_storage.LanyardStorageError as e:
                raise LanyardError(str(e), "storage_failed", status=503) from e
            file_name = upload.name
        else:
            key, file_name = previous.pdf_template_key, previous.pdf_file_name
        src_models.LanyardCertificateTemplate.objects.filter(code=code).update(active=False)
        template = src_models.LanyardCertificateTemplate.objects.create(
            code=code,
            version=version,
            name=name,
            covers_states=covers,
            pdf_template_key=key,
            pdf_file_name=file_name,
            field_map=field_map,
            statement_text=statement,
            validity_rule=validity,
            accepts_electronic_signature=esign,
            active=True,
            notes=notes,
            created_by=user,
        )
    return get_template(template.id)


def update_template(template_id: int, data: dict) -> dict:
    """Edit a version in place: name, wording, validity, e-signature, notes, active. Turning one version on turns the
    code's other versions off."""
    with transaction.atomic():
        template = src_models.LanyardCertificateTemplate.objects.select_for_update().filter(id=template_id).first()
        if template is None:
            raise _not_found()
        if "name" in data:
            template.name = data["name"].strip() or template.name
        if "statement_text" in data:
            if not data["statement_text"].strip():
                raise LanyardError("Write what the signer agrees to", "statement_required", field="statement_text")
            template.statement_text = data["statement_text"].strip()
        if "validity_rule" in data:
            template.validity_rule = _validity(data["validity_rule"])
        if "accepts_electronic_signature" in data:
            template.accepts_electronic_signature = bool(data["accepts_electronic_signature"])
        if "notes" in data:
            template.notes = (data["notes"] or "").strip() or None
        if "active" in data:
            template.active = bool(data["active"])
            if template.active:
                src_models.LanyardCertificateTemplate.objects.filter(code=template.code).exclude(id=template.id).update(
                    active=False
                )
        template.save()
    return get_template(template.id)


# ---------------------------------------------------------------------------------------------------------------------
# PDFs


def template_pdf(template_id: int, sample: bool = False) -> tuple[bytes, str]:
    """The blank form, or (sample) the form filled with made-up details and signed, to check the field map."""
    template = _get(template_id)
    try:
        blank = lanyard_certificate_pdf.template_bytes(template.pdf_template_key)
        if not sample:
            return blank, template.pdf_file_name or "{}-v{}.pdf".format(template.code, template.version)
        states = (template.covers_states or [])[:3]
        today = datetime.date.today()
        values = rules.certificate_values(
            SAMPLE_SELLER,
            SAMPLE_BUYER,
            {state: "SAMPLE-{}-0001".format(state) for state in states},
            rules.DEFAULT_BUSINESS_TYPE,
            rules.DEFAULT_ITEMS_DESCRIPTION,
            *rules.SAMPLE_SIGNER,
            signed_on=today,
            certificate_ref="LC-SAMPLE",
        )
        footer = rules.signature_footer(*rules.SAMPLE_SIGNER, today, "LC-SAMPLE")
        filled = lanyard_certificate_pdf.render(blank, template.field_map or {}, values, footer)
    except lanyard_certificate_pdf.CertificatePdfError as e:
        raise LanyardError(str(e), "pdf_failed", status=500) from e
    return filled, "{}-v{}-sample.pdf".format(template.code, template.version)


# ---------------------------------------------------------------------------------------------------------------------
# Certificates the shop signs for a supplier
# ---------------------------------------------------------------------------------------------------------------------

KIND_FORM = rules.KIND_FORM
KIND_STATE_ISSUED = rules.KIND_STATE_ISSUED

CERT_DRAFT = "draft"
CERT_SIGNED = "signed"
CERT_AWAITING_COPY = "awaiting_signed_copy"
CERT_NEEDS_RESIGN = "needs_resign"
CERT_EXPIRED = "expired"
CERT_REVOKED = "revoked"
CERT_SUPERSEDED = "superseded"
# What the supplier can rely on (shown in Brand Portal): signed, and signed but flagged for re-signing.
CERT_CURRENT = (CERT_SIGNED, CERT_NEEDS_RESIGN)

EVENT_CERTIFICATES_SIGNED = "certificates_signed"
EVENT_SIGNED_COPY_UPLOADED = "certificate_signed_copy_uploaded"

MISSING_MESSAGES = {
    rules.MISSING_NO_PERMIT: "Add your {name} permit in Tax details.",
    rules.MISSING_CHECKING: "We're checking your {name} permit. You can sign once it's verified.",
    rules.MISSING_STATE_COPY: "{name} issues its own certificate. Upload it in Tax details.",
    rules.MISSING_NO_FORM: "We can't fill in {name}'s form yet. We'll let you know when we can.",
}


def certificate_ref(certificate_id: int) -> str:
    return "LC-{:06d}".format(certificate_id)


def _state_name(state: str) -> str:
    return lanyard_lookups.STATE_NAMES.get(state, state)


def _supplier_name(provider: src_models.Providers) -> str:
    return src_constants.PROVIDER_DISPLAY_NAMES.get(provider.kind_name or "") or provider.name or provider.kind_name


def _profile(company_id: int) -> src_models.LanyardProfile:
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile is None:
        raise LanyardError("Set up Lanyard first", "lanyard_not_started", status=409)
    return profile


def _require_member(user: auth_models.User, company_id: int) -> None:
    if lanyard._profile_for(user, company_id) is None:
        raise LanyardError("You're not part of this company", "not_member", status=403)


def _require_signer(user: auth_models.User, company_id: int) -> None:
    if not lanyard.can_edit(user, company_id):
        raise LanyardError("Only an owner or admin can sign resale certificates", "admin_required", status=403)


def _direct_brand_provider(provider_id: int) -> tuple[src_models.Providers, src_models.DirectBrand | None]:
    provider = src_models.Providers.objects.filter(id=provider_id).first()
    if provider is None or not integrations_services.is_direct_brand_provider(provider_id):
        raise LanyardError("That supplier doesn't take certificates through Lanyard yet", "supplier_not_found", 404)
    return provider, src_models.DirectBrand.objects.filter(provider=provider).select_related("brand_company").first()


def _state_permits(profile: src_models.LanyardProfile) -> tuple[dict[str, dict], list[str]]:
    """Per state the shop has a location in: its permit number, rules.PERMIT_* status, and the uploaded state copy.
    A state is validated when a location there has its resale_permit check Passed or Verified; that location's number
    is the one used."""
    locations = lanyard.company_locations(profile.company_id)
    registrations = {
        row.location_id: row
        for row in profile.tax_registrations.select_related("state_issued_document").filter(
            location_id__in=[loc.id for loc in locations]
        )
    }
    checks = {
        check.location_id: check.status
        for check in src_models.LanyardCheck.objects.filter(
            profile=profile, check_key=lanyard.CHECK_RESALE_PERMIT, location_id__in=[loc.id for loc in locations]
        )
    }
    states: dict[str, dict] = {}
    for location in locations:
        state = (location.state or "").strip().upper()
        if not state:
            continue
        entry = states.setdefault(state, {"status": rules.PERMIT_MISSING, "number": None, "copy": None})
        registration = registrations.get(location.id)
        number = registration.permit_number if registration else None
        if registration and registration.state_issued_document_id and entry["copy"] is None:
            entry["copy"] = registration.state_issued_document
        if checks.get(location.id) in lanyard.CHECK_OK and (number or rules.is_state_issued(state)):
            if entry["status"] != rules.PERMIT_VALIDATED:
                entry.update(status=rules.PERMIT_VALIDATED, number=number)
        elif number and entry["status"] == rules.PERMIT_MISSING:
            entry.update(status=rules.PERMIT_CHECKING, number=number)
    return states, list(states)


def _party_for_location(name: str, location: src_models.CompanyLocation | None, company=None) -> rules.Party:
    if location is not None:
        street = ", ".join(p for p in (location.address1, location.address2) if p)
        return rules.Party(name, street, location.city, location.state, location.postal_code, location.country or "USA")
    if company is not None:
        return rules.Party(name, "", company.city or "", company.state_province or "", company.postal_code or "")
    return rules.Party(name)


def _seller(provider: src_models.Providers, direct_brand: src_models.DirectBrand | None) -> rules.Party:
    name = _supplier_name(provider)
    brand_company = direct_brand.brand_company if direct_brand else None
    if brand_company is None:
        return rules.Party(name)
    return _party_for_location(name, lanyard.primary_location(brand_company.id), brand_company)


def _buyer(profile: src_models.LanyardProfile) -> rules.Party:
    company = profile.company
    name = profile.legal_name or company.name
    return _party_for_location(name, lanyard.primary_location(profile.company_id), company)


def _business_type(profile: src_models.LanyardProfile) -> str:
    primary = lanyard.primary_location(profile.company_id)
    return profile.resale_business_type or rules.default_business_type(primary.location_type if primary else None)


def _active_forms() -> dict[str, src_models.LanyardCertificateTemplate]:
    return {t.code: t for t in src_models.LanyardCertificateTemplate.objects.filter(active=True)}


def _missing_payload(missing: list[dict]) -> list[dict]:
    return [
        {
            **item,
            "state_name": _state_name(item["state"]),
            "message": MISSING_MESSAGES[item["reason"]].format(name=_state_name(item["state"])),
        }
        for item in missing
    ]


def _certificate_payload(certificate: src_models.LanyardIssuedCertificate) -> dict:
    template = certificate.template
    return {
        "id": certificate.id,
        "ref": certificate_ref(certificate.id),
        "provider_id": certificate.provider_id,
        "supplier_name": _supplier_name(certificate.provider),
        "kind": certificate.kind,
        "form_code": template.code if template else None,
        "form_name": (
            template.name
            if template
            else rules.STATE_ISSUED_STATES.get(certificate.states[0] if certificate.states else "", "State certificate")
        ),
        "states": certificate.states,
        "status": certificate.status,
        "status_reason": certificate.status_reason,
        "statement_text": certificate.statement_text or (template.statement_text if template else None),
        "accepts_electronic_signature": template.accepts_electronic_signature if template else True,
        "signer_name": certificate.signer_name,
        "signer_title": certificate.signer_title,
        "signed_at": lanyard._iso(certificate.signed_at) if certificate.signed_at else None,
        "valid_from": certificate.valid_from.isoformat() if certificate.valid_from else None,
        "valid_until": certificate.valid_until.isoformat() if certificate.valid_until else None,
        "revoked_at": lanyard._iso(certificate.revoked_at) if certificate.revoked_at else None,
        "pdf_path": "/lanyard/certificates/{}/pdf/".format(certificate.id),
    }


STATE_COPY_STATEMENT = (
    "I authorize AftermarketScout Lanyard to share our state-issued resale certificate with this supplier. It is "
    "current and the business named on it is ours."
)


def preview(company_id: int, user: auth_models.User, provider_id: int) -> dict:
    """What the shop would sign for this supplier: draft certificates (replacing earlier drafts), the states we can't
    cover yet and why, and the ones already signed. Drafts render on the fly; nothing is stored until signing."""
    _require_member(user, company_id)
    profile = _profile(company_id)
    provider, direct_brand = _direct_brand_provider(provider_id)
    permits, shop_states = _state_permits(profile)
    needed = [s.upper() for s in ((direct_brand.needed_states if direct_brand else None) or shop_states)]
    current = list(
        src_models.LanyardIssuedCertificate.objects.select_related("template", "provider").filter(
            profile=profile, provider=provider, status__in=CERT_CURRENT + (CERT_AWAITING_COPY,)
        )
    )
    covered = {state for certificate in current if certificate.status == CERT_SIGNED for state in certificate.states}
    forms = _active_forms()
    # Plan for every state the supplier needs, so a newly verified state makes one fresh set that replaces what's
    # signed (one multistate certificate, not one per state signed at different times). Nothing new: no drafts.
    plan = rules.plan_certificates(
        needed,
        {state: entry["status"] for state, entry in permits.items()},
        [state for state, entry in permits.items() if entry["copy"] is not None],
        [rules.FormOption(code, frozenset(t.covers_states or [])) for code, t in forms.items()],
        accepts_multistate=direct_brand.accepts_multistate if direct_brand else True,
    )
    if all(state in covered for planned in plan.certificates for state in planned.states):
        plan.certificates = []
    with transaction.atomic():
        src_models.LanyardIssuedCertificate.objects.filter(
            profile=profile, provider=provider, status=CERT_DRAFT
        ).delete()
        drafts = []
        for planned in plan.certificates:
            template = forms.get(planned.form) if planned.form else None
            drafts.append(
                src_models.LanyardIssuedCertificate.objects.create(
                    profile=profile,
                    provider=provider,
                    kind=planned.kind,
                    template=template,
                    state_issued_document=permits[planned.states[0]]["copy"]
                    if planned.kind == KIND_STATE_ISSUED
                    else None,
                    states=planned.states,
                    statement_text=template.statement_text if template else STATE_COPY_STATEMENT,
                    status=CERT_DRAFT,
                    created_by=user,
                )
            )
    return {
        "provider_id": provider.id,
        "supplier_name": _supplier_name(provider),
        "buyer_name": _buyer(profile).name,
        "needed_states": needed,
        "certificates": [_certificate_payload(c) for c in drafts],
        "missing": _missing_payload(plan.missing),
        "current": [_certificate_payload(c) for c in current],
        "can_sign": lanyard.can_edit(user, company_id),
        "signer_default_name": user.get_full_name() or "",
    }


def _values(
    certificate: src_models.LanyardIssuedCertificate,
    permits: dict[str, dict],
    signer_name: str = "",
    signer_title: str = "",
    signed_on: datetime.date | None = None,
) -> dict[str, str]:
    profile = certificate.profile
    _, direct_brand = _direct_brand_provider(certificate.provider_id)
    return rules.certificate_values(
        _seller(certificate.provider, direct_brand),
        _buyer(profile),
        {state: permits.get(state, {}).get("number") or "" for state in certificate.states},
        _business_type(profile),
        profile.resale_items_description or rules.DEFAULT_ITEMS_DESCRIPTION,
        signer_name,
        signer_title,
        signed_on=signed_on,
        certificate_ref=certificate_ref(certificate.id),
    )


def _render(certificate: src_models.LanyardIssuedCertificate, values: dict[str, str], footer: str | None) -> bytes:
    template = certificate.template
    try:
        return lanyard_certificate_pdf.render(
            lanyard_certificate_pdf.template_bytes(template.pdf_template_key), template.field_map or {}, values, footer
        )
    except lanyard_certificate_pdf.CertificatePdfError as e:
        raise LanyardError(str(e), "pdf_failed", status=500) from e


def sign(company_id: int, user: auth_models.User, data: dict, ip: str | None, user_agent: str | None) -> dict:
    """Sign draft certificates: re-checks each state's permit, renders and stores the signed PDF (or, when the form
    doesn't take e-signatures, the filled one to sign by hand), and supersedes what they replace."""
    _require_signer(user, company_id)
    if not data.get("accept"):
        raise LanyardError("Tick the box to agree to the statement", "accept_required", field="accept")
    name, title = data["name"].strip(), data["title"].strip()
    profile = _profile(company_id)
    permits, _ = _state_permits(profile)
    signed_on = datetime.date.today()
    now = timezone.now()
    signed = []
    with transaction.atomic():
        certificates = list(
            src_models.LanyardIssuedCertificate.objects.select_for_update(of=("self",))
            .select_related("template", "provider", "state_issued_document", "profile__company")
            .filter(profile=profile, id__in=data["certificate_ids"])
        )
        if len(certificates) != len(set(data["certificate_ids"])):
            raise LanyardError("One of these certificates doesn't exist", "certificate_not_found", status=404)
        for certificate in certificates:
            if certificate.status != CERT_DRAFT:
                raise LanyardError("That certificate was already signed", "already_signed", status=409)
            waiting = [s for s in certificate.states if permits.get(s, {}).get("status") != rules.PERMIT_VALIDATED]
            if waiting:
                names = ", ".join(_state_name(s) for s in waiting)
                raise LanyardError(
                    "We're still checking your {} permit. You can sign once it's verified.".format(names),
                    "permit_not_verified",
                    status=409,
                )
        for certificate in certificates:
            ref = certificate_ref(certificate.id)
            certificate.signer, certificate.signer_name, certificate.signer_title = user, name, title
            certificate.signer_ip, certificate.signer_user_agent = ip, (user_agent or "")[:512] or None
            certificate.signed_at = now
            if certificate.kind == KIND_STATE_ISSUED:
                document = certificate.state_issued_document
                if document is None:
                    raise LanyardError("Upload your state's certificate first", "state_copy_missing", status=409)
                certificate.pdf_file_key, certificate.sha256 = document.file_key, document.sha256
                certificate.status = CERT_SIGNED
                certificate.valid_from = document.issued_on or signed_on
                certificate.valid_until = document.expires_on or rules.valid_until(certificate.states, signed_on)
            else:
                template = certificate.template
                esign = template.accepts_electronic_signature
                values = _values(certificate, permits, name, title, signed_on if esign else None)
                footer = rules.signature_footer(name, title, signed_on, ref) if esign else None
                pdf = _render(certificate, values, footer)
                key = "lanyard/{}/certificates/{}-{}.pdf".format(
                    profile.company_id, ref, "signed" if esign else "filled"
                )
                try:
                    lanyard_storage.put(key, pdf, "application/pdf")
                except lanyard_storage.LanyardStorageError as e:
                    raise LanyardError(str(e), "storage_failed", status=503) from e
                certificate.fields_snapshot = values
                certificate.pdf_file_key, certificate.sha256 = key, hashlib.sha256(pdf).hexdigest()
                certificate.status = CERT_SIGNED if esign else CERT_AWAITING_COPY
                if esign:
                    certificate.valid_from = signed_on
                    certificate.valid_until = rules.valid_until(certificate.states, signed_on, template.validity_rule)
            certificate.save()
            if certificate.status == CERT_SIGNED:
                _supersede(certificate)
            signed.append(certificate)
        lanyard.log_event(
            profile,
            user,
            EVENT_CERTIFICATES_SIGNED,
            certificates=[certificate_ref(c.id) for c in signed],
            provider_id=signed[0].provider_id if signed else None,
            states=sorted({s for c in signed for s in c.states}),
            signer_name=name,
            signer_title=title,
            ip=ip,
        )
    return {"certificates": [_certificate_payload(c) for c in signed]}


def _supersede(certificate: src_models.LanyardIssuedCertificate) -> None:
    """Older current certificates to the same supplier for any of these states are replaced by this one."""
    older = src_models.LanyardIssuedCertificate.objects.filter(
        profile_id=certificate.profile_id,
        provider_id=certificate.provider_id,
        status__in=CERT_CURRENT + (CERT_AWAITING_COPY,),
    ).exclude(id=certificate.id)
    for row in older:
        if set(row.states) & set(certificate.states):
            row.status, row.superseded_by = CERT_SUPERSEDED, certificate
            row.save(update_fields=["status", "superseded_by", "updated_at"])


def list_certificates(company_id: int, user: auth_models.User) -> dict:
    """Every certificate the shop has signed (drafts left out), newest first."""
    _require_member(user, company_id)
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    rows = []
    if profile is not None:
        rows = list(
            src_models.LanyardIssuedCertificate.objects.select_related("template", "provider")
            .filter(profile=profile)
            .exclude(status=CERT_DRAFT)
            .order_by("-signed_at", "-id")
        )
    return {
        "certificates": [_certificate_payload(c) for c in rows],
        "todos": certificate_todos(profile) if profile is not None else [],
        "can_sign": lanyard.can_edit(user, company_id),
    }


def certificate_pdf(company_id: int, user: auth_models.User, certificate_id: int) -> tuple[bytes, str]:
    """The certificate's PDF: a draft rendered now (unsigned), anything else as stored."""
    _require_member(user, company_id)
    certificate = (
        src_models.LanyardIssuedCertificate.objects.select_related("template", "provider", "profile__company")
        .filter(id=certificate_id, profile__company_id=company_id)
        .first()
    )
    if certificate is None:
        raise LanyardError("That certificate doesn't exist", "certificate_not_found", status=404)
    ref = certificate_ref(certificate.id)
    if certificate.status == CERT_DRAFT and certificate.kind == KIND_FORM:
        permits, _ = _state_permits(certificate.profile)
        return _render(certificate, _values(certificate, permits), None), "{}-preview.pdf".format(ref)
    key = certificate.pdf_file_key or (
        certificate.state_issued_document.file_key if certificate.state_issued_document_id else None
    )
    if not key:
        raise LanyardError("There's no file for that certificate yet", "certificate_no_file", status=404)
    try:
        data = lanyard_storage.read(key)
    except Exception as e:  # S3 and the local store raise unrelated types.
        raise LanyardError("We couldn't open that file", "storage_failed", status=503) from e
    return data, "{}.pdf".format(ref)


def upload_signed_copy(company_id: int, user: auth_models.User, certificate_id: int, upload: UploadedFile | None):
    """The hand-signed copy of a form that doesn't take e-signatures: stored, and the certificate becomes signed."""
    _require_signer(user, company_id)
    if upload is None:
        raise LanyardError("Choose the signed PDF", "file_required", field="file")
    pdf = _read_upload(upload)
    with transaction.atomic():
        certificate = (
            src_models.LanyardIssuedCertificate.objects.select_for_update(of=("self",))
            .select_related("template", "provider")
            .filter(id=certificate_id, profile__company_id=company_id)
            .first()
        )
        if certificate is None:
            raise LanyardError("That certificate doesn't exist", "certificate_not_found", status=404)
        if certificate.status != CERT_AWAITING_COPY:
            raise LanyardError("That certificate isn't waiting for a signed copy", "not_awaiting_copy", status=409)
        key = "lanyard/{}/certificates/{}-signed.pdf".format(company_id, certificate_ref(certificate.id))
        try:
            lanyard_storage.put(key, pdf, "application/pdf")
        except lanyard_storage.LanyardStorageError as e:
            raise LanyardError(str(e), "storage_failed", status=503) from e
        signed_on = datetime.date.today()
        certificate.pdf_file_key, certificate.sha256 = key, hashlib.sha256(pdf).hexdigest()
        certificate.status = CERT_SIGNED
        certificate.valid_from = signed_on
        certificate.valid_until = rules.valid_until(
            certificate.states, signed_on, certificate.template.validity_rule if certificate.template else None
        )
        certificate.save()
        _supersede(certificate)
        lanyard.log_event(
            certificate.profile, user, EVENT_SIGNED_COPY_UPLOADED, certificate=certificate_ref(certificate.id)
        )
    return _certificate_payload(certificate)


CERT_STATUS_NONE = "none"
CERT_STATUS_MORE = "more_states"


def certificate_status_by_provider(company_id: int) -> dict[int, str]:
    """For the direct brands list, per supplier with a certificate: "signed"; "more_states" when a state the supplier
    needs has a verified permit but no certificate yet (e.g. a permit verified after signing); "awaiting_signed_copy"
    when one waits for its hand-signed copy. Suppliers without any are left out (none)."""
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile is None:
        return {}
    rows = list(
        src_models.LanyardIssuedCertificate.objects.filter(
            profile=profile, status__in=CERT_CURRENT + (CERT_AWAITING_COPY,)
        ).values_list("provider_id", "status", "states")
    )
    if not rows:
        return {}
    permits, shop_states = _state_permits(profile)
    validated = {state for state, entry in permits.items() if entry["status"] == rules.PERMIT_VALIDATED}
    needed_by_provider = {
        brand.provider_id: [s.upper() for s in (brand.needed_states or shop_states)]
        for brand in src_models.DirectBrand.objects.filter(provider_id__in={row[0] for row in rows})
    }
    covered: dict[int, set[str]] = {}
    result: dict[int, str] = {}
    for provider_id, status, states in rows:
        covered.setdefault(provider_id, set()).update(states or [])
        if status == CERT_NEEDS_RESIGN:
            result[provider_id] = CERT_NEEDS_RESIGN
        elif status in CERT_CURRENT:
            result.setdefault(provider_id, CERT_SIGNED)
            if result[provider_id] == CERT_AWAITING_COPY:
                result[provider_id] = CERT_SIGNED
        else:
            result.setdefault(provider_id, CERT_AWAITING_COPY)
    for provider_id, status in result.items():
        needed = needed_by_provider.get(provider_id, shop_states)
        if status == CERT_SIGNED and any(s in validated and s not in covered[provider_id] for s in needed):
            result[provider_id] = CERT_STATUS_MORE
    return result


# ---------------------------------------------------------------------------------------------------------------------
# Brand side: the certificates shops gave a supplier. The caller is resolved to its provider by the direct brands
# service; every PDF a brand opens or downloads is logged on the shop's profile ("certificate_viewed").

EVENT_CERTIFICATE_VIEWED = "certificate_viewed"
# Drafts and forms still waiting for their hand-signed copy are the shop's, not the supplier's.
BRAND_VISIBLE = CERT_CURRENT + (CERT_EXPIRED, CERT_REVOKED, CERT_SUPERSEDED)
BRAND_FILTERS = {
    "current": CERT_CURRENT,
    "needs_resign": (CERT_NEEDS_RESIGN,),
    "expired": (CERT_EXPIRED,),
    "revoked": (CERT_REVOKED,),
    "replaced": (CERT_SUPERSEDED,),
    "all": BRAND_VISIBLE,
}
MAX_ZIP_CERTIFICATES = 500


def _brand_rows(provider_id: int, status: str = "current"):
    if status not in BRAND_FILTERS:
        raise LanyardError("Unknown status filter", "invalid_field", field="status")
    return (
        src_models.LanyardIssuedCertificate.objects.select_related("template", "profile__company", "superseded_by")
        .filter(provider_id=provider_id, status__in=BRAND_FILTERS[status])
        .order_by("-signed_at", "-id")
    )


def _shop_name(profile: src_models.LanyardProfile) -> str:
    return profile.legal_name or profile.company.name


def _brand_certificate_payload(certificate: src_models.LanyardIssuedCertificate) -> dict:
    template = certificate.template
    profile = certificate.profile
    return {
        "id": certificate.id,
        "ref": certificate_ref(certificate.id),
        "shop": {"company_id": profile.company_id, "name": _shop_name(profile), "dba": profile.company.name},
        "kind": certificate.kind,
        "form_code": template.code if template else None,
        "form_name": (
            template.name
            if template
            else rules.STATE_ISSUED_STATES.get(certificate.states[0] if certificate.states else "", "State certificate")
        ),
        "states": certificate.states,
        "status": certificate.status,
        "signer_name": certificate.signer_name,
        "signer_title": certificate.signer_title,
        "signed_at": lanyard._iso(certificate.signed_at) if certificate.signed_at else None,
        "valid_until": certificate.valid_until.isoformat() if certificate.valid_until else None,
        "revoked_at": lanyard._iso(certificate.revoked_at) if certificate.revoked_at else None,
        "replaced_by": certificate_ref(certificate.superseded_by_id) if certificate.superseded_by_id else None,
        "pdf_path": "/brand-portal/certificates/{}/pdf/".format(certificate.id),
    }


def brand_certificates(provider_id: int, status: str = "current") -> list[dict]:
    """The supplier's certificates with that status filter (BRAND_FILTERS), newest first."""
    return [_brand_certificate_payload(c) for c in _brand_rows(provider_id, status)]


def brand_certificates_by_company(provider_id: int, company_ids: list[int]) -> dict[int, list[dict]]:
    """The current certificates (signed or needing re-signing) per shop company, for the access request list."""
    result: dict[int, list[dict]] = {}
    rows = _brand_rows(provider_id).filter(profile__company_id__in=company_ids)
    for certificate in rows:
        result.setdefault(certificate.profile.company_id, []).append(_brand_certificate_payload(certificate))
    return result


def _certificate_file(certificate: src_models.LanyardIssuedCertificate) -> bytes:
    key = certificate.pdf_file_key or (
        certificate.state_issued_document.file_key if certificate.state_issued_document_id else None
    )
    if not key:
        raise LanyardError("There's no file for that certificate", "certificate_no_file", status=404)
    try:
        return lanyard_storage.read(key)
    except Exception as e:  # S3 and the local store raise unrelated types.
        raise LanyardError("We couldn't open that file", "storage_failed", status=503) from e


def _file_name(certificate: src_models.LanyardIssuedCertificate) -> str:
    shop = re.sub(r"[^A-Za-z0-9]+", "-", _shop_name(certificate.profile)).strip("-")[:40] or "shop"
    extension = "pdf"
    if certificate.kind == KIND_STATE_ISSUED and certificate.state_issued_document_id:
        extension = (certificate.state_issued_document.file_key or "").rsplit(".", 1)[-1].lower() or "pdf"
    return "{}-{}.{}".format(certificate_ref(certificate.id), shop, extension)


def _log_viewed(certificate: src_models.LanyardIssuedCertificate, user: auth_models.User, via: str) -> None:
    lanyard.log_event(
        certificate.profile,
        user,
        EVENT_CERTIFICATE_VIEWED,
        certificate=certificate_ref(certificate.id),
        provider_id=certificate.provider_id,
        via=via,
    )


def brand_certificate_pdf(provider_id: int, user: auth_models.User, certificate_id: int) -> tuple[bytes, str, str]:
    """One certificate made out to this supplier: (bytes, file name, content type). Another supplier's, a draft or one
    waiting for its signed copy is 404."""
    certificate = (
        src_models.LanyardIssuedCertificate.objects.select_related("profile__company", "state_issued_document")
        .filter(id=certificate_id, provider_id=provider_id, status__in=BRAND_VISIBLE)
        .first()
    )
    if certificate is None:
        raise LanyardError("That certificate doesn't exist", "certificate_not_found", status=404)
    data = _certificate_file(certificate)
    _log_viewed(certificate, user, "pdf")
    name = _file_name(certificate)
    content_type = "application/pdf" if name.endswith(".pdf") else "application/octet-stream"
    return data, name, content_type


def brand_certificates_zip(provider_id: int, user: auth_models.User, status: str = "current") -> tuple[bytes, str]:
    """Every certificate in that filter as one ZIP, with index.csv (for an audit). Each one is logged."""
    rows = list(_brand_rows(provider_id, status).select_related("state_issued_document")[: MAX_ZIP_CERTIFICATES + 1])
    if len(rows) > MAX_ZIP_CERTIFICATES:
        raise LanyardError(
            "That's more than {} certificates. Pick a narrower filter.".format(MAX_ZIP_CERTIFICATES), "too_many", 400
        )
    buffer = io.BytesIO()
    index = io.StringIO()
    writer = csv.writer(index)
    writer.writerow(["certificate", "shop", "form", "states", "status", "signed_by", "signed_at", "good_until", "file"])
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for certificate in rows:
            payload = _brand_certificate_payload(certificate)
            try:
                data = _certificate_file(certificate)
                name = _file_name(certificate)
            except LanyardError:
                data, name = None, ""
            if data is not None:
                archive.writestr(name, data)
                _log_viewed(certificate, user, "zip")
            writer.writerow(
                [
                    payload["ref"],
                    payload["shop"]["name"],
                    payload["form_code"] or payload["form_name"],
                    " ".join(payload["states"]),
                    payload["status"],
                    ", ".join(p for p in (payload["signer_name"], payload["signer_title"]) if p),
                    payload["signed_at"] or "",
                    payload["valid_until"] or "until revoked",
                    name or "missing file",
                ]
            )
        archive.writestr("index.csv", index.getvalue())
    return buffer.getvalue(), "resale-certificates-{}-{}.zip".format(status, datetime.date.today().isoformat())


# ---------------------------------------------------------------------------------------------------------------------
# Lifecycle: re-signing, revoking, expiry, "you can now sign" alerts, to-dos. Emails go to the shop's Owners and
# Admins and to the brand's users, after the transaction commits, off the request thread.

EVENT_NEEDS_RESIGN = "certificates_need_resign"
EVENT_REVOKED = "certificate_revoked"
EVENT_EXPIRED = "certificate_expired"
EVENT_EXPIRY_ALERT = "certificate_expiry_alert"
EVENT_READY = "certificates_ready"
EXPIRY_ALERT_DAYS = 30

TODO_SIGN = "sign"
TODO_MORE_STATES = "more_states"
TODO_RESIGN = "resign"
TODO_SIGNED_COPY = "signed_copy"
TODO_EXPIRED = "expired"
TODO_EXPIRING = "expiring"


def _app_url(path: str) -> str:
    return "{}{}".format(settings.FRONTEND_BASE_URL.rstrip("/"), path)


def _send(company_id: int | None, provider_id: int | None, subject: str, lines: list[str], button: str, path: str):
    """One email: to the shop's Owners and Admins (company_id) or to the brand's users (provider_id)."""
    context = {"subject": subject, "lines": lines, "button": button, "app_url": _app_url(path)}
    email_type = src_enums.NotificationEmailType.LANYARD_SHOP_UPDATE
    try:
        if company_id is not None:
            company = src_models.Company.objects.get(id=company_id)
            notifications.send_company_users_email(company, email_type, context, admins_only=True)
        else:
            brand = src_models.DirectBrand.objects.select_related("provider", "brand_company").get(
                provider_id=provider_id
            )
            notifications.send_brand_users_email(brand, email_type, context)
    except Exception:
        logger.exception(
            "Lanyard certificate email %r failed (company %s, provider %s)", subject, company_id, provider_id
        )


# The daily command sends inline: a daemon thread would die with the process before its mail went out.
SEND_IN_THREAD = True


def _send_later(*emails: tuple) -> None:
    """Sends after commit, in a thread (a slow mail call must not hold the request)."""

    def run():
        try:
            for email in emails:
                _send(*email)
        finally:
            close_old_connections()

    if not SEND_IN_THREAD:
        transaction.on_commit(lambda: [_send(*email) for email in emails])
        return
    transaction.on_commit(lambda: threading.Thread(target=run, daemon=True).start())


def _shop_email(profile, subject: str, lines: list[str], button: str = "Open Certificates") -> tuple:
    return (profile.company_id, None, subject, lines, button, "/settings/lanyard?section=certificates")


def _brand_email(provider_id: int, subject: str, lines: list[str]) -> tuple:
    return (None, provider_id, subject, lines, "Open Brand Portal", "/brand-portal")


def flag_resign(
    profile: src_models.LanyardProfile,
    actor: auth_models.User | None,
    reason: str,
    states: list[str] | None = None,
    signer_id: int | None = None,
    brand_reason: str | None = None,
) -> int:
    """Signed certificates whose content no longer holds become needs_resign (they stay valid for the brand until
    the shop signs a new one, which replaces them). ``states``: only those covering one of them; ``signer_id``:
    only those that person signed. ``reason`` is said to the shop ("Your business address changed"),
    ``brand_reason`` to the brand ("their business address changed"; defaults to ``reason``). Returns how many. Call inside the change's transaction.
    """
    rows = src_models.LanyardIssuedCertificate.objects.select_related("provider").filter(
        profile=profile, status=CERT_SIGNED
    )
    if signer_id is not None:
        rows = rows.filter(signer_id=signer_id)
    wanted = {s.upper() for s in states} if states else None
    flagged = [row for row in rows if wanted is None or wanted & set(row.states or [])]
    if not flagged:
        return 0
    for row in flagged:
        row.status, row.status_reason = CERT_NEEDS_RESIGN, reason
        row.save(update_fields=["status", "status_reason", "updated_at"])
    refs = [certificate_ref(row.id) for row in flagged]
    lanyard.log_event(profile, actor, EVENT_NEEDS_RESIGN, certificates=refs, reason=reason)
    suppliers = sorted({_supplier_name(row.provider) for row in flagged})
    emails = [
        _shop_email(
            profile,
            "Re-sign your resale certificates",
            [
                "{}, so your resale certificates for {} need signing again.".format(reason, ", ".join(suppliers)),
                "Your suppliers keep the current ones until you sign the new ones. It takes a minute.",
            ],
            "Re-sign",
        )
    ]
    shop = _buyer(profile).name
    for provider_id in sorted({row.provider_id for row in flagged}):
        mine = [certificate_ref(row.id) for row in flagged if row.provider_id == provider_id]
        emails.append(
            _brand_email(
                provider_id,
                "{} is re-signing its resale certificate".format(shop),
                [
                    "{}'s resale certificate {} needs signing again: {}.".format(
                        shop, ", ".join(mine), brand_reason or reason
                    ),
                    "It stays in your Brand Portal until the new one arrives.",
                ],
            )
        )
    _send_later(*emails)
    return len(flagged)


def signer_lost_authority(company_id: int, user_id: int, actor: auth_models.User | None) -> int:
    """The signer is no longer an Owner or Admin (demoted or removed): what they signed needs re-signing."""
    profile = src_models.LanyardProfile.objects.filter(company_id=company_id).first()
    if profile is None:
        return 0
    signer = auth_models.User.objects.filter(id=user_id).first()
    name = (signer.get_full_name() if signer else "") or "The person who signed"
    return flag_resign(profile, actor, "{} is no longer an owner or admin".format(name), signer_id=user_id)


def revoke(company_id: int, user: auth_models.User, certificate_id: int) -> dict:
    """The shop withdraws a certificate: the brand sees it revoked and is told."""
    _require_signer(user, company_id)
    with transaction.atomic():
        certificate = (
            src_models.LanyardIssuedCertificate.objects.select_for_update(of=("self",))
            .select_related("template", "provider", "profile")
            .filter(id=certificate_id, profile__company_id=company_id)
            .first()
        )
        if certificate is None:
            raise LanyardError("That certificate doesn't exist", "certificate_not_found", status=404)
        if certificate.status not in CERT_CURRENT:
            raise LanyardError("Only a current certificate can be revoked", "not_revocable", status=409)
        name = user.get_full_name() or user.email
        certificate.status, certificate.revoked_at = CERT_REVOKED, timezone.now()
        certificate.status_reason = "Revoked by {}".format(name)
        certificate.save(update_fields=["status", "revoked_at", "status_reason", "updated_at"])
        ref = certificate_ref(certificate.id)
        lanyard.log_event(certificate.profile, user, EVENT_REVOKED, certificate=ref)
        shop = _buyer(certificate.profile).name
        _send_later(
            _brand_email(
                certificate.provider_id,
                "{} revoked its resale certificate".format(shop),
                [
                    "{} revoked resale certificate {} ({}).".format(shop, ref, ", ".join(certificate.states)),
                    "Charge sales tax on their orders unless they give you a new certificate.",
                ],
            )
        )
    return _certificate_payload(certificate)


def _active_brand_requests(company_id: int) -> dict[int, src_models.DirectBrand]:
    """Direct brands the shop has asked for access (pending) or buys from (approved)."""
    provider_ids = src_models.IntegrationRequest.objects.filter(
        company_id=company_id,
        status__in=(src_models.IntegrationRequest.STATUS_PENDING, src_models.IntegrationRequest.STATUS_APPROVED),
    ).values_list("provider_id", flat=True)
    return {
        brand.provider_id: brand
        for brand in src_models.DirectBrand.objects.select_related("provider").filter(provider_id__in=provider_ids)
    }


def certificate_todos(profile: src_models.LanyardProfile, today: datetime.date | None = None) -> list[dict]:
    """What the shop has to do about certificates, one item per supplier: sign, add a newly verified state, re-sign,
    upload a hand-signed copy, replace an expired one, or one that expires within 30 days."""
    today = today or datetime.date.today()
    brands = _active_brand_requests(profile.company_id)
    if not brands:
        return []
    permits, shop_states = _state_permits(profile)
    validated = {state for state, entry in permits.items() if entry["status"] == rules.PERMIT_VALIDATED}
    rows = list(
        src_models.LanyardIssuedCertificate.objects.filter(
            profile=profile,
            provider_id__in=brands,
            status__in=CERT_CURRENT + (CERT_AWAITING_COPY, CERT_EXPIRED),
        )
    )
    todos = []
    for provider_id, brand in brands.items():
        name = _supplier_name(brand.provider)
        mine = [row for row in rows if row.provider_id == provider_id]
        current = [row for row in mine if row.status in CERT_CURRENT]
        covered = {state for row in current if row.status == CERT_SIGNED for state in row.states}
        needed = [state.upper() for state in (brand.needed_states or shop_states)]
        signable = [state for state in needed if state in validated]
        resign = next((row for row in current if row.status == CERT_NEEDS_RESIGN), None)
        expiring = sorted(
            (row for row in current if row.valid_until and row.valid_until <= today + datetime.timedelta(days=30)),
            key=lambda row: row.valid_until,
        )
        item = None
        if resign is not None:
            item = (
                TODO_RESIGN,
                "{}. Re-sign your certificate for {}.".format(resign.status_reason or "It changed", name),
            )
        elif any(row.status == CERT_AWAITING_COPY for row in mine):
            item = (TODO_SIGNED_COPY, "Upload the signed copy of your certificate for {}.".format(name))
        elif not current and signable and any(row.status == CERT_EXPIRED for row in mine):
            item = (TODO_EXPIRED, "Your certificate for {} expired. Sign a new one.".format(name))
        elif not current and signable:
            item = (TODO_SIGN, "Sign a resale certificate for {}.".format(name))
        elif any(state not in covered for state in signable):
            new = [_state_name(state) for state in signable if state not in covered]
            item = (TODO_MORE_STATES, "Add {} to your certificate for {}.".format(", ".join(new), name))
        elif expiring:
            item = (
                TODO_EXPIRING,
                "Your certificate for {} expires on {}. Sign a new one.".format(
                    name, expiring[0].valid_until.strftime("%b %-d, %Y")
                ),
            )
        if item:
            todos.append({"provider_id": provider_id, "supplier_name": name, "kind": item[0], "message": item[1]})
    return todos


def notify_ready(profile: src_models.LanyardProfile, actor: auth_models.User | None = None) -> list[str]:
    """When a state's permit is newly verified and a supplier the shop works with needs it: a to-do (the list above)
    and one email per state, ever. Returns the states emailed about."""
    permits, _ = _state_permits(profile)
    validated = {state for state, entry in permits.items() if entry["status"] == rules.PERMIT_VALIDATED}
    told = {
        state
        for details in profile.events.filter(action=EVENT_READY).values_list("details", flat=True)
        for state in (details or {}).get("states", [])
    }
    fresh = sorted(validated - told)
    if not fresh:
        return []
    waiting = [todo for todo in certificate_todos(profile) if todo["kind"] in (TODO_SIGN, TODO_MORE_STATES)]
    if not waiting:
        return []
    names = ", ".join(_state_name(state) for state in fresh)
    with transaction.atomic():
        lanyard.log_event(profile, actor, EVENT_READY, states=fresh)
        _send_later(
            _shop_email(
                profile,
                "You can now sign resale certificates for {}".format(names),
                [
                    "We verified your {} permit.".format(names),
                    "Sign your resale certificates for {} so you don't pay sales tax on parts you resell.".format(
                        ", ".join(sorted({todo["supplier_name"] for todo in waiting}))
                    ),
                ],
                "Sign now",
            )
        )
    return fresh


def daily(today: datetime.date | None = None, dry_run: bool = False) -> dict:
    """Run once a day: expires certificates past their date (telling the shop and the brand), warns the shop 30 days
    ahead (once per certificate), and sends "you can now sign" for permits verified by the state lookup."""
    today = today or datetime.date.today()
    summary = {"expired": [], "alerted": [], "ready": []}
    current = src_models.LanyardIssuedCertificate.objects.select_related("profile__company", "provider").filter(
        status__in=CERT_CURRENT, valid_until__isnull=False
    )
    for certificate in current.filter(valid_until__lt=today):
        ref = certificate_ref(certificate.id)
        summary["expired"].append(ref)
        if dry_run:
            continue
        with transaction.atomic():
            certificate.status = CERT_EXPIRED
            certificate.status_reason = "Expired on {}".format(certificate.valid_until.isoformat())
            certificate.save(update_fields=["status", "status_reason", "updated_at"])
            lanyard.log_event(certificate.profile, None, EVENT_EXPIRED, certificate=ref)
            name, shop = _supplier_name(certificate.provider), _buyer(certificate.profile).name
            _send_later(
                _shop_email(
                    certificate.profile,
                    "Your resale certificate for {} expired".format(name),
                    ["Certificate {} for {} expired. Sign a new one so you keep buying tax-free.".format(ref, name)],
                    "Sign a new one",
                ),
                _brand_email(
                    certificate.provider_id,
                    "{}'s resale certificate expired".format(shop),
                    ["{}'s resale certificate {} expired. We've asked them to sign a new one.".format(shop, ref)],
                ),
            )
    alerted = {
        (details or {}).get("certificate")
        for details in src_models.LanyardEvent.objects.filter(action=EVENT_EXPIRY_ALERT).values_list(
            "details", flat=True
        )
    }
    soon = current.filter(valid_until__gte=today, valid_until__lte=today + datetime.timedelta(days=EXPIRY_ALERT_DAYS))
    for certificate in soon:
        ref = certificate_ref(certificate.id)
        if ref in alerted:
            continue
        summary["alerted"].append(ref)
        if dry_run:
            continue
        with transaction.atomic():
            lanyard.log_event(certificate.profile, None, EVENT_EXPIRY_ALERT, certificate=ref)
            _send_later(
                _shop_email(
                    certificate.profile,
                    "Your resale certificate for {} expires soon".format(_supplier_name(certificate.provider)),
                    [
                        "Certificate {} expires on {}.".format(ref, certificate.valid_until.strftime("%b %-d, %Y")),
                        "Sign a new one before then so you keep buying tax-free.",
                    ],
                    "Sign a new one",
                )
            )
    for profile in src_models.LanyardProfile.objects.filter(
        checks__check_key=lanyard.CHECK_RESALE_PERMIT, checks__status__in=lanyard.CHECK_OK
    ).distinct():
        if dry_run:
            continue
        states = notify_ready(profile)
        if states:
            summary["ready"].append({"company_id": profile.company_id, "states": states})
    return summary


def admin_certificates(profile: src_models.LanyardProfile) -> list[dict]:
    """The shop's certificates for the case page (drafts left out)."""
    rows = (
        src_models.LanyardIssuedCertificate.objects.select_related("template", "provider")
        .filter(profile=profile)
        .exclude(status=CERT_DRAFT)
        .order_by("-signed_at", "-id")
    )
    return [
        {**_certificate_payload(row), "pdf_path": "/admin/lanyard/certificates/{}/pdf/".format(row.id)} for row in rows
    ]


def admin_certificate_pdf(certificate_id: int) -> tuple[bytes, str]:
    certificate = (
        src_models.LanyardIssuedCertificate.objects.select_related("profile__company", "state_issued_document")
        .filter(id=certificate_id)
        .exclude(status=CERT_DRAFT)
        .first()
    )
    if certificate is None:
        raise LanyardError("That certificate doesn't exist", "certificate_not_found", status=404)
    return _certificate_file(certificate), "{}.pdf".format(certificate_ref(certificate.id))
