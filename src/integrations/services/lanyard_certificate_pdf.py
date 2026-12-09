"""Fill a resale certificate form (the official fillable PDF) and stamp the e-signature footer.

A template's field_map says what goes where:
    {"fields": {"<PDF field name>": "<value key>" | "=<fixed value>"},
     "overlays": [{"page": 0, "x": 40, "y": 30, "size": 9, "value": "<value key>"}]}
Value keys are the ones certificate_values() fills (seller.name, buyer.address, permit.AZ, ...). Checkboxes take a
fixed value naming their on-state, e.g. "=/On". Overlays write text where the form has no field (the signature line).
The output is flattened, so the signed certificate can't be edited in a PDF reader.
"""

import dataclasses
import io
import logging
import pathlib

import pypdf
from pypdf import generic as pypdf_generic
from reportlab.pdfgen import canvas

from src.integrations.services import lanyard_storage

logger = logging.getLogger(__name__)

BUILTIN_PREFIX = "builtin/"
_BUILTIN_DIR = pathlib.Path(__file__).resolve().parent / "lanyard_forms"
FOOTER_SIZE = 7
FOOTER_Y = 12


class CertificatePdfError(Exception):
    pass


def template_bytes(key: str) -> bytes:
    """The blank form: bundled with the code (builtin/...) or uploaded to Lanyard storage by staff."""
    if key.startswith(BUILTIN_PREFIX):
        path = (_BUILTIN_DIR / key[len(BUILTIN_PREFIX) :]).resolve()
        if _BUILTIN_DIR not in path.parents or not path.is_file():
            raise CertificatePdfError("Unknown built-in form")
        return path.read_bytes()
    try:
        return lanyard_storage.read(key)
    except Exception as e:  # S3 and the local store raise unrelated types; all mean the file isn't there.
        logger.exception("Lanyard form %s could not be read", key)
        raise CertificatePdfError("The form's PDF couldn't be read") from e


def form_fields(pdf: bytes) -> list[dict]:
    """The fillable fields in a PDF, in page order: name, type (text, checkbox, choice, signature) and the
    checkbox's on-values, so staff can write a field_map."""
    try:
        reader = pypdf.PdfReader(io.BytesIO(pdf))
        fields = reader.get_fields() or {}
    except Exception as e:  # pypdf raises many types for a broken file.
        raise CertificatePdfError("That file isn't a PDF we can read") from e
    # A checkbox group (one name, a widget per option) keeps its options on the widgets, not the field.
    on_states: dict[str, list[str]] = {}
    for page in reader.pages:
        for annot in page.get("/Annots") or []:
            widget = annot.get_object()
            if widget.get("/Subtype") == "/Widget":
                for state in (widget.get("/AP") or {}).get("/N") or {}:
                    if str(state) != "/Off":
                        on_states.setdefault(_field_name(widget), []).append(str(state))
    types = {"/Tx": "text", "/Btn": "checkbox", "/Ch": "choice", "/Sig": "signature"}
    rows = []
    for name, field in fields.items():
        kind = types.get(field.get("/FT"))
        if kind is None:
            continue  # a parent node, not a field you fill
        states = [str(s) for s in field.get("/_States_", []) if str(s) != "/Off"]
        if kind == "checkbox":
            states = list(dict.fromkeys(states + on_states.get(name, [])))
        rows.append({"name": name, "type": kind, "on_values": states})
    return rows


@dataclasses.dataclass
class Mark:
    x: float
    y: float
    size: float
    text: str
    bold: bool = False
    box: tuple[float, float] | None = None


def _value(spec: str, values: dict[str, str]) -> str:
    if spec.startswith("="):
        return spec[1:]
    return values.get(spec) or ""


def _field_name(widget: pypdf_generic.DictionaryObject) -> str:
    """A widget's full field name: its /T joined to its parents' (a radio button's widget has no /T of its own)."""
    parts = []
    node: pypdf_generic.DictionaryObject | None = widget
    while node is not None:
        if "/T" in node:
            parts.append(str(node["/T"]))
        parent = node.get("/Parent")
        node = parent.get_object() if parent is not None else None
    return ".".join(reversed(parts))


def _field_type(widget: pypdf_generic.DictionaryObject) -> str | None:
    node: pypdf_generic.DictionaryObject | None = widget
    while node is not None:
        if "/FT" in node:
            return str(node["/FT"])
        parent = node.get("/Parent")
        node = parent.get_object() if parent is not None else None
    return None


def _checkbox_marks(writer: pypdf.PdfWriter, checks: dict[str, str]) -> dict[int, list[Mark]]:
    """Every checkbox redrawn as a box, with an X in the ones to tick (the widget of that field whose on-state is the
    wanted value). Drawn on the page, so they survive dropping the form; radio groups don't flatten reliably."""
    marks: dict[int, list[Mark]] = {}
    for index, page in enumerate(writer.pages):
        for annot in page.get("/Annots") or []:
            widget = annot.get_object()
            if widget.get("/Subtype") != "/Widget" or _field_type(widget) != "/Btn" or "/Rect" not in widget:
                continue
            x1, y1, x2, y2 = (float(v) for v in widget["/Rect"])
            left, bottom, width, height = min(x1, x2), min(y1, y2), abs(x2 - x1), abs(y2 - y1)
            marks.setdefault(index, []).append(Mark(left, bottom, 0, "", box=(width, height)))
            wanted = checks.get(_field_name(widget))
            on_states = (widget.get("/AP") or {}).get("/N") or {}
            if wanted is not None and wanted in on_states:
                size = max(6.0, min(width, height))
                marks[index].append(Mark(left + width * 0.18, bottom + height * 0.15, size, "X", bold=True))
    return marks


def _overlay(page_size: tuple[float, float], marks: list[Mark]) -> pypdf.PageObject:
    buffer = io.BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=page_size)
    pdf.setLineWidth(0.6)
    for mark in marks:
        if mark.box:
            pdf.rect(mark.x, mark.y, mark.box[0], mark.box[1], stroke=1, fill=0)
            continue
        pdf.setFont("Helvetica-Bold" if mark.bold else "Helvetica", mark.size)
        pdf.drawString(mark.x, mark.y, mark.text)
    pdf.save()
    return pypdf.PdfReader(io.BytesIO(buffer.getvalue())).pages[0]


def render(template_pdf: bytes, field_map: dict, values: dict[str, str], footer: str | None = None) -> bytes:
    """The filled, flattened form. `footer` is printed along the bottom of the first page (the e-signature line), at
    field_map["footer"] {"x", "y", "size"} when the form needs it somewhere else."""
    try:
        writer = pypdf.PdfWriter(clone_from=io.BytesIO(template_pdf))
    except Exception as e:  # pypdf raises many types for a broken file.
        raise CertificatePdfError("The form's PDF couldn't be opened") from e
    field_map = field_map or {}
    filled = {name: _value(str(spec), values) for name, spec in (field_map.get("fields") or {}).items()}
    checks = {name: value for name, value in filled.items() if value.startswith("/")}
    texts = {name: value for name, value in filled.items() if value and name not in checks}
    if texts and writer.get_fields():
        writer.set_need_appearances_writer(True)
        writer.update_page_form_field_values(None, texts, auto_regenerate=False, flatten=True)
    by_page = _checkbox_marks(writer, checks)
    for item in field_map.get("overlays") or []:
        text = _value(str(item.get("value") or ""), values)
        if text:
            by_page.setdefault(int(item.get("page") or 0), []).append(
                Mark(float(item["x"]), float(item["y"]), float(item.get("size") or 9), text)
            )
    if footer:
        spot = field_map.get("footer") or {}
        by_page.setdefault(0, []).append(
            Mark(float(spot.get("x", 36)), float(spot.get("y", FOOTER_Y)), float(spot.get("size", FOOTER_SIZE)), footer)
        )
    for index, marks in by_page.items():
        if index >= len(writer.pages):
            continue
        page = writer.pages[index]
        page.merge_page(_overlay((float(page.mediabox.width), float(page.mediabox.height)), marks))
    # Drop the widgets and the form itself, so nothing on the certificate stays editable.
    for page in writer.pages:
        if "/Annots" in page:
            kept = [a for a in page["/Annots"] if a.get_object().get("/Subtype") != "/Widget"]
            page[pypdf_generic.NameObject("/Annots")] = pypdf_generic.ArrayObject(kept)
    if "/AcroForm" in writer._root_object:
        del writer._root_object["/AcroForm"]
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()
