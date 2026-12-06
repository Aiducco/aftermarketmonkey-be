"""Lanyard resale certificates: the forms staff manage (this part), and later the certificates shops sign.

Templates: one row per version of a form. A new PDF, field map or list of states is a new version; wording,
validity, e-signature and active can be edited in place. Only one version of a code is active at a time.
"""

import datetime
import json
import re

from django.contrib.auth import models as auth_models
from django.core.files.uploadedfile import UploadedFile
from django.db import transaction
from django.db.models import Max

from src import models as src_models
from src.api.services.lanyard import LanyardError
from src.domain import lanyard_certificates as rules
from src.domain import lanyard_lookups
from src.integrations.services import lanyard_certificate_pdf, lanyard_storage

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
