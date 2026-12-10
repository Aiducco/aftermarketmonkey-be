"""
Column specs and pure parsers for Demon's three files: the price list, the fitment workbooks (one per
product line, Demon and Rugged layouts differ) and the daily stock file.

Everything here takes bytes and returns plain Python values: no Django models, no network, no disk.
Columns are resolved by header name (never by position), because Rugged's fitment SKU column sits in a
different place from Demon's. The stock file (first sample 2026-12-08: ``PDI P/No.``, ``Stock``, ``T1``, ``T7``,
``T8``) is read by its SKU column and its warehouse columns; anything unrecognised raises ``DemonStockFormatError``,
so an unknown layout changes nothing.
"""
import csv
import datetime
import io
import re
import typing
from decimal import Decimal, InvalidOperation

import openpyxl

from src.integrations.clients.demon import exceptions

PRICE_SHEET_KEY = "master"

PRICE_COLUMNS: typing.Dict[str, typing.Tuple[str, ...]] = {
    "sku": ("PDI P/No.",),
    "category": ("Product Category",),
    "upc": ("UPC",),
    "description": ("Description",),
    "brand": ("Brand",),
    "dealer_price": ("Dealer Price",),
    "msrp": ("USD MSRP",),
    "weight_kg": ("Weight (kg)",),
    "length_cm": ("Length (cm)",),
    "width_cm": ("Width (cm)",),
    "height_cm": ("Height (cm)",),
    "bullet_features": ("Bullet Features",),
    "pies_features": ("Features for PIES (240 Characters)",),
    "description2": ("DESCRIPTION2",),
    "image_url": ("Image Link 1",),
    "one_line_fitment": ("One line fitment",),
}
PRICE_REQUIRED = ("sku", "dealer_price", "brand")

FITMENT_COLUMNS: typing.Dict[str, typing.Tuple[str, ...]] = {
    "year": ("Year",),
    "make": ("Make",),
    "model_group": ("Model Group Name",),
    "model": ("Model",),
    "vehicle_type": ("Vehicle Type",),
    "category": ("Product Category",),
    "sku": ("Part Number SKU", "PartNumber SKU"),
    "position": ("Position Name", "PositionName"),
    "note": ("Note",),
    "submodel": ("SubModel",),
    "engine_base_id": ("Enginebaseid",),
}
FITMENT_REQUIRED = ("year", "make", "model", "sku")

STOCK_SKU_COLUMNS = ("sku", "part number", "part_number", "part #", "part no", "pdi p/no.", "item", "item number")
STOCK_QTY_COLUMNS = ("qty", "quantity", "available", "available qty", "quantity available", "on hand", "stock")
STOCK_MAX_HEADER_SCAN_ROWS = 10
# Per-warehouse quantity columns (header -> label shown to shops). When any is present the SKU's total is the sum of
# these columns and the file's own total column is ignored. Demon (sample 2026-12-08): T7 New York, T8 California; T1
# not named yet, so it keeps its code as its label until Demon says what it is.
STOCK_WAREHOUSE_COLUMNS: typing.Dict[str, str] = {"T1": "T1", "T7": "New York", "T8": "California"}

_ALL_YEARS = {"all", "all year", "all years"}
_RANGE_RE = re.compile(r"^(\d{4})\s*[-–—]\s*(\d{4})$")
_MIN_YEAR, _MAX_YEAR = 1900, 2100


def normalize_header(value: typing.Any) -> str:
    """Header cell -> lookup key: stripped, collapsed whitespace, lowercased."""
    return " ".join(str(value or "").split()).lower()


def map_columns(
    header: typing.Sequence[typing.Any], spec: typing.Mapping[str, typing.Sequence[str]]
) -> typing.Dict[str, int]:
    """``{field: column index}`` from a header row; a field whose column is absent is missing from the result."""
    by_name: typing.Dict[str, int] = {}
    for index, cell in enumerate(header):
        key = normalize_header(cell)
        if key and key not in by_name:
            by_name[key] = index
    out: typing.Dict[str, int] = {}
    for field, candidates in spec.items():
        for candidate in candidates:
            index = by_name.get(normalize_header(candidate))
            if index is not None:
                out[field] = index
                break
    return out


def find_column(header: typing.Sequence[typing.Any], candidates: typing.Sequence[str]) -> typing.Optional[int]:
    """Index of the first header cell matching one of ``candidates`` exactly (no substring match: fail closed)."""
    normalized = [(index, normalize_header(cell)) for index, cell in enumerate(header)]
    for candidate in candidates:
        key = normalize_header(candidate)
        for index, cell in normalized:
            if cell == key:
                return index
    return None


# ----------------------------------------------------------------------------------------------
# Cell helpers
# ----------------------------------------------------------------------------------------------
def _text(value: typing.Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _decimal(value: typing.Any) -> typing.Optional[Decimal]:
    """Number cell or numeric text ("$96.00", "1,234") -> Decimal; anything else None."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip().replace("$", "").replace(",", "")
    if not text:
        return None
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _json_safe(value: typing.Any) -> typing.Any:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    return str(value)


def _sheet_rows(data: bytes, sheet_picker: typing.Callable[[typing.List[str]], str]) -> typing.Iterator[tuple]:
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    try:
        ws = wb[sheet_picker(list(wb.sheetnames))]
        for row in ws.iter_rows(values_only=True):
            yield row
    finally:
        wb.close()


def _cell(row: tuple, index: typing.Optional[int]) -> typing.Any:
    if index is None or index >= len(row):
        return None
    return row[index]


# ----------------------------------------------------------------------------------------------
# Price list
# ----------------------------------------------------------------------------------------------
class PriceListResult(typing.NamedTuple):
    rows: typing.List[typing.Dict[str, typing.Any]]
    skipped_price: int
    skipped_line: int
    msrp_text: int
    no_price: int  # rows kept with dealer price 0, blank or non-numeric (stored as 0; the file has 77)


def _pick_price_sheet(names: typing.List[str]) -> str:
    for name in names:
        if PRICE_SHEET_KEY in normalize_header(name):
            return name
    raise exceptions.DemonPriceListFormatError("No sheet named like 'Master...' in the price list: {}".format(names))


def parse_price_list(data: bytes, product_lines: typing.Optional[typing.Mapping[str, str]] = None) -> PriceListResult:
    """
    Parse the price list's master sheet. ``product_lines`` maps line key -> display name (default: the DEMON
    catalog entry's ``product_lines``); the Brand column names the line, case-insensitively.

    A row whose dealer price is 0, blank, non-numeric or negative means "no price": it is kept with ``dealer_price``
    0 and counted in ``no_price`` (the caller treats <= 0 as not offered). A row whose Brand is not a known line is
    skipped and counted in ``skipped_line``. A non-numeric MSRP becomes None and is counted in ``msrp_text``. A row
    with no SKU is skipped (``skipped_price`` counts those that carry other data; blank trailing rows are ignored).
    """
    if product_lines is None:
        from src import constants, enums

        product_lines = constants.catalog_entry_for_kind(enums.BrandProviderKind.DEMON.value)["product_lines"]
    by_brand = {normalize_header(display): (key, display) for key, display in product_lines.items()}

    rows_iter = _sheet_rows(data, _pick_price_sheet)
    header = next(rows_iter, None)
    cols = map_columns(header or (), PRICE_COLUMNS)
    missing = [field for field in PRICE_REQUIRED if field not in cols]
    if missing:
        raise exceptions.DemonPriceListFormatError("Price list is missing required columns: {}".format(missing))
    headers = [str(h).strip() if h is not None else "" for h in header]

    out: typing.List[typing.Dict[str, typing.Any]] = []
    skipped_price = skipped_line = msrp_text = no_price = 0
    seen: typing.Set[str] = set()
    for row in rows_iter:
        sku = _text(_cell(row, cols["sku"]))
        if not sku:
            if any(_text(cell) for cell in row):
                skipped_price += 1
            continue
        line = by_brand.get(normalize_header(_cell(row, cols["brand"])))
        if line is None:
            skipped_line += 1
            continue
        dealer_price = _decimal(_cell(row, cols["dealer_price"]))
        if dealer_price is None or dealer_price <= 0:
            dealer_price = Decimal("0")
            no_price += 1
        raw_msrp = _cell(row, cols.get("msrp"))
        msrp = _decimal(raw_msrp)
        if msrp is None and _text(raw_msrp):
            msrp_text += 1
        if msrp is not None and msrp <= 0:
            msrp = None
        if sku in seen:  # a duplicated SKU keeps its first row
            continue
        seen.add(sku)

        def num(field: str) -> typing.Optional[Decimal]:
            return _decimal(_cell(row, cols.get(field)))

        out.append(
            {
                "sku": sku,
                "line_key": line[0],
                "line": line[1],
                "category": _text(_cell(row, cols.get("category"))),
                "upc": _text(_cell(row, cols.get("upc"))),
                "description": _text(_cell(row, cols.get("description"))),
                "dealer_price": dealer_price,
                "msrp": msrp,
                "weight_kg": num("weight_kg"),
                "length_cm": num("length_cm"),
                "width_cm": num("width_cm"),
                "height_cm": num("height_cm"),
                "image_url": _text(_cell(row, cols.get("image_url"))),
                "bullet_features": _text(_cell(row, cols.get("bullet_features"))),
                "pies_features": _text(_cell(row, cols.get("pies_features"))),
                "long_description": _text(_cell(row, cols.get("description2"))),
                "one_line_fitment": _text(_cell(row, cols.get("one_line_fitment"))),
                "raw_data": {
                    headers[i]: _json_safe(v)
                    for i, v in enumerate(row)
                    if i < len(headers) and headers[i] and v is not None
                },
            }
        )
    return PriceListResult(out, skipped_price, skipped_line, msrp_text, no_price)


# ----------------------------------------------------------------------------------------------
# Fitment
# ----------------------------------------------------------------------------------------------
class FitmentResult(typing.NamedTuple):
    rows: typing.List[typing.Dict[str, typing.Any]]
    skipped_year: int
    skipped_sku: int


def parse_year(value: typing.Any) -> typing.Optional[typing.Tuple[typing.Optional[int], typing.Optional[int], bool]]:
    """
    Year cell -> ``(year_start, year_end, all_years)`` or None when unreadable. An integer year gives
    ``(y, y, False)``; ``2016-2024`` gives ``(2016, 2024, False)``; ``All`` / ``All Year`` gives
    ``(None, None, True)``.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, int):
        return (value, value, False) if _MIN_YEAR <= value <= _MAX_YEAR else None
    text = " ".join(str(value).split())
    if text.lower() in _ALL_YEARS:
        return None, None, True
    if text.isdigit():
        return parse_year(int(text))
    match = _RANGE_RE.match(text)
    if match:
        start, end = int(match.group(1)), int(match.group(2))
        if _MIN_YEAR <= start <= end <= _MAX_YEAR:
            return start, end, False
    return None


def _pick_first_sheet(names: typing.List[str]) -> str:
    if not names:
        raise exceptions.DemonFitmentFormatError("Fitment workbook has no sheets")
    return names[0]


def parse_fitment(data: bytes) -> FitmentResult:
    """
    Parse a fitment workbook (Demon or Rugged layout; columns found by header). Each row keeps
    ``sku, make, model_group, model, vehicle_type, category, position, note, submodel, engine_base_id`` plus
    ``year`` (int or None), ``year_start`` / ``year_end`` (set for a range only) and ``all_years``.

    Rows with an unreadable year count in ``skipped_year``; rows with no SKU in ``skipped_sku``.
    Fully blank rows are ignored.
    """
    rows_iter = _sheet_rows(data, _pick_first_sheet)
    header = next(rows_iter, None)
    cols = map_columns(header or (), FITMENT_COLUMNS)
    missing = [field for field in FITMENT_REQUIRED if field not in cols]
    if missing:
        raise exceptions.DemonFitmentFormatError("Fitment file is missing required columns: {}".format(missing))

    out: typing.List[typing.Dict[str, typing.Any]] = []
    skipped_year = skipped_sku = 0
    for row in rows_iter:
        if not any(v is not None and str(v).strip() for v in row):
            continue
        sku = _text(_cell(row, cols["sku"]))
        if not sku:
            skipped_sku += 1
            continue
        parsed = parse_year(_cell(row, cols["year"]))
        if parsed is None:
            skipped_year += 1
            continue
        start, end, all_years = parsed
        is_range = start is not None and start != end
        out.append(
            {
                "sku": sku,
                "year": start if (start is not None and not is_range) else None,
                "year_start": start if is_range else None,
                "year_end": end if is_range else None,
                "all_years": all_years,
                "make": _text(_cell(row, cols["make"])),
                "model_group": _text(_cell(row, cols.get("model_group"))),
                "model": _text(_cell(row, cols["model"])),
                "vehicle_type": _text(_cell(row, cols.get("vehicle_type"))),
                "category": _text(_cell(row, cols.get("category"))),
                "position": _text(_cell(row, cols.get("position"))),
                "note": _text(_cell(row, cols.get("note"))),
                "submodel": _text(_cell(row, cols.get("submodel"))),
                "engine_base_id": _text(_cell(row, cols.get("engine_base_id"))),
            }
        )
    return FitmentResult(out, skipped_year, skipped_sku)


# ----------------------------------------------------------------------------------------------
# Stock
# ----------------------------------------------------------------------------------------------
class StockResult(typing.NamedTuple):
    rows: typing.List[typing.Tuple[str, int]]
    skipped_qty: int
    # {sku: {warehouse label: qty}} when the file has warehouse columns (STOCK_WAREHOUSE_COLUMNS), else empty.
    warehouses: typing.Dict[str, typing.Dict[str, int]] = {}


def _stock_raw_rows(data: bytes, filename: str) -> typing.List[tuple]:
    if data[:4] == b"PK\x03\x04" or filename.lower().endswith((".xlsx", ".xlsm")):
        try:
            return list(_sheet_rows(data, _pick_first_sheet))
        except exceptions.DemonException:
            raise
        except Exception as e:
            raise exceptions.DemonStockFormatError("Stock workbook unreadable: {}".format(e))
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            text = data.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise exceptions.DemonStockFormatError("Stock file is not text or xlsx")
    if "\x00" in text:
        raise exceptions.DemonStockFormatError("Stock file is not text or xlsx")
    sample = text[:4096]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
    except csv.Error:
        dialect = csv.excel
    return [tuple(r) for r in csv.reader(io.StringIO(text), dialect)]


def parse_stock(data: bytes, filename: str = "") -> StockResult:
    """
    Stock file (xlsx or csv) -> ``[(sku, qty)]`` plus, when present, per-warehouse quantities. A header row with a
    SKU alias (``STOCK_SKU_COLUMNS``, exact match) and either warehouse columns (``STOCK_WAREHOUSE_COLUMNS``) or a
    quantity alias (``STOCK_QTY_COLUMNS``) must appear in the first rows; otherwise ``DemonStockFormatError``. With
    warehouse columns a SKU's total is the sum of its warehouses. Quantities are whole numbers (negative -> 0; a blank
    warehouse cell is 0); a row with an unreadable quantity is skipped and counted. A SKU named on several rows gets
    the sum.
    """
    raw = _stock_raw_rows(data, filename)
    header_at = sku_col = qty_col = None
    warehouse_cols: typing.List[typing.Tuple[int, str]] = []
    for i, row in enumerate(raw[:STOCK_MAX_HEADER_SCAN_ROWS]):
        sku_idx = find_column(row, STOCK_SKU_COLUMNS)
        if sku_idx is None:
            continue
        found = [(find_column(row, (code,)), label) for code, label in STOCK_WAREHOUSE_COLUMNS.items()]
        found = [(idx, label) for idx, label in found if idx is not None and idx != sku_idx]
        qty_idx = find_column(row, STOCK_QTY_COLUMNS)
        if found or (qty_idx is not None and qty_idx != sku_idx):
            header_at, sku_col, qty_col, warehouse_cols = i, sku_idx, qty_idx, found
            break
    if header_at is None:
        raise exceptions.DemonStockFormatError(
            "Stock file header not recognised (need a SKU column {} and warehouse columns {} or a quantity column {})".format(
                STOCK_SKU_COLUMNS, tuple(STOCK_WAREHOUSE_COLUMNS), STOCK_QTY_COLUMNS
            )
        )

    totals: typing.Dict[str, int] = {}
    warehouses: typing.Dict[str, typing.Dict[str, int]] = {}
    skipped_qty = 0
    for row in raw[header_at + 1 :]:
        sku = _text(_cell(row, sku_col))
        if not sku:
            continue
        if warehouse_cols:
            per: typing.Dict[str, int] = {}
            for idx, label in warehouse_cols:
                cell = _cell(row, idx)
                qty = Decimal(0) if cell is None or _text(cell) == "" else _decimal(cell)
                if qty is None or qty != qty.to_integral_value():
                    per = {}
                    break
                per[label] = max(int(qty), 0)
            if not per:
                skipped_qty += 1
                continue
            into = warehouses.setdefault(sku, {})
            for label, qty in per.items():
                into[label] = into.get(label, 0) + qty
            totals[sku] = totals.get(sku, 0) + sum(per.values())
            continue
        qty = _decimal(_cell(row, qty_col))
        if qty is None or qty != qty.to_integral_value():
            skipped_qty += 1
            continue
        totals[sku] = totals.get(sku, 0) + max(int(qty), 0)
    return StockResult(list(totals.items()), skipped_qty, warehouses)


# The three product lines of Demon's own "Shop Product" menu (demonpowersports.com): the Xtreme (XHD) range, the
# rest of the Demon range (heavy duty axles, lift kits, brake pads, ...) and the Rugged sub-brand. Used as the top
# level of the Demon filters on parts search. Some XHD parts have no Product Category in the price file, so the SKU
# is checked too.
LINE_DEMON_XTREME = "Demon Xtreme"
LINE_DEMON_HEAVY_DUTY = "Demon Heavy Duty"
LINE_RUGGED = "Rugged"


def demon_line(line: str, category: str, sku: str) -> str:
    """Demon's website product line for one price-list row (``line`` is the file's Brand column, title-cased)."""
    if (line or "").strip().lower() == "rugged":
        return LINE_RUGGED
    category_lower = (category or "").lower()
    if "xtreme" in category_lower or "xhd" in category_lower or "XHD" in (sku or "").upper():
        return LINE_DEMON_XTREME
    return LINE_DEMON_HEAVY_DUTY
