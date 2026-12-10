"""
Demon (direct brand) files: finds the newest file per kind in the file store, parses it, and ingests it into the
raw tables (``DirectBrandPart``, ``DirectBrandFitment``). Nothing here touches MasterPart / ProviderPart / pricing:
the propagation into those (``sync_derived_from_demon``) is a separate step that runs after ``fetch_and_save_demon``.
"""
import datetime
import json
import logging
import typing
from decimal import Decimal

from django.db import connection, transaction
from django.db.models import Count, Q
from django.utils import timezone

from src import constants, enums
from src import models as src_models
from src.integrations import credentials as credentials_helper
from src.integrations.clients.demon import exceptions, feed_spec
from src.integrations.clients.demon.file_store import (
    FileStore,
    StoredFile,
    get_file_store,
)

logger = logging.getLogger(__name__)

STORE_SLUG = "demon"
_LOG_PREFIX = "[DEMON]"

# Holds (OQ-11 and the stock guard): a file past one of these waits for a human (``--apply-held-*``).
PRICE_CHANGE_HOLD_PCT = 10.0  # more than this share of current SKUs changing dealer price
SKU_DROP_HOLD_PCT = 5.0  # more than this share of current SKUs missing from the new list
STOCK_COVERAGE_HOLD_PCT = 50.0  # a stock file naming fewer than this share of active SKUs
NO_PRICE_SUMMARY_SKUS = 10  # part numbers shown in the run summary line (the staff notice lists all)
UPSERT_BATCH = 500
FITMENT_BATCH = 2000
NOT_IN_PRICE_LIST_LISTED_MAX = 500
DROPPED_SKUS_RECORDED_MAX = 2000


def _catalog() -> typing.Dict[str, typing.Any]:
    return constants.catalog_entry_for_kind(enums.BrandProviderKind.DEMON.value)


def file_patterns() -> typing.Dict[str, typing.Optional[str]]:
    """``{"price_list": pattern, "fitment:DEMON": pattern, "fitment:RUGGED": pattern, "stock": pattern or None}``."""
    entry = _catalog()
    patterns: typing.Dict[str, typing.Optional[str]] = {"price_list": entry.get("price_list_file_pattern")}
    for line_key, pattern in (entry.get("fitment_file_patterns") or {}).items():
        patterns["fitment:{}".format(line_key)] = pattern
    patterns["stock"] = entry.get("stock_file_pattern")
    return patterns


def newest_files(store: typing.Optional[FileStore] = None) -> typing.Dict[str, typing.Optional[StoredFile]]:
    """Newest stored file per kind (see ``file_patterns``); None where nothing matches or no pattern exists."""
    store = store or get_file_store(STORE_SLUG)
    return store.newest_per_pattern(file_patterns())


def parse_price_list(data: bytes) -> feed_spec.PriceListResult:
    return feed_spec.parse_price_list(data, _catalog()["product_lines"])


def parse_fitment(data: bytes) -> feed_spec.FitmentResult:
    return feed_spec.parse_fitment(data)


def parse_stock(data: bytes, filename: str = "") -> feed_spec.StockResult:
    return feed_spec.parse_stock(data, filename)


# ----------------------------------------------------------------------------------------------
# Ingest into the raw tables
# ----------------------------------------------------------------------------------------------
class DemonBrandResolutionError(exceptions.DemonException):
    """The Demon provider does not have exactly one BrandProviders link; the run stops before writing anything."""


class DemonIngestResult(typing.NamedTuple):
    lines: typing.List[str]  # human-readable summary, one line per fact (the command prints them)
    errors: typing.List[str]  # per-kind failures that did not stop the run (the caller exits non-zero)
    parts_upserted: int
    fitment_rows: int
    stock: str


def _pct(part: int, whole: int) -> float:
    return (part * 100.0 / whole) if whole else 0.0


def _fmt_pct(value: float) -> str:
    return "{:.1f}%".format(value)


def _staff_notice(subject: str, lines: typing.List[str]) -> None:
    from src.integrations.services import notifications

    try:
        notifications.send_staff_notice(subject, lines)
    except Exception:  # a failed notice must not abort or repeat the ingest
        logger.exception("{} staff notice failed: {}".format(_LOG_PREFIX, subject))


def _provider() -> src_models.Providers:
    provider = src_models.Providers.objects.filter(kind=enums.BrandProviderKind.DEMON.value).order_by("id").first()
    if provider is None:
        raise exceptions.DemonException("No Demon provider row (kind={}).".format(enums.BrandProviderKind.DEMON.value))
    return provider


def resolve_brand_id(provider: src_models.Providers) -> int:
    """The Demon provider's single BrandProviders brand. Zero or several: staff notice, then raise (nothing written)."""
    brand_ids = sorted(
        src_models.BrandProviders.objects.filter(provider=provider).values_list("brand_id", flat=True).distinct()
    )
    if len(brand_ids) != 1:
        message = "Demon provider {} has {} brand links ({}); expected exactly one.".format(
            provider.id, len(brand_ids), brand_ids
        )
        _staff_notice("Demon ingest stopped: brand not resolved", [message, "Nothing was written."])
        raise DemonBrandResolutionError(message)
    return brand_ids[0]


def _stored_file(store: FileStore, name: str) -> StoredFile:
    for stored in store.list_files():
        if stored.name == name:
            return stored
    raise exceptions.DemonFileStoreError("File {!r} is not in the Demon file store.".format(name))


class _Run:
    """One ingest pass: the provider's DirectBrand row (state), the store and the output."""

    def __init__(self, direct_brand: src_models.DirectBrand, store: FileStore, force: bool):
        self.direct_brand = direct_brand
        self.provider = direct_brand.provider
        self.store = store
        self.force = force
        self.state: typing.Dict[str, typing.Any] = dict(direct_brand.ingest_state or {})
        self.lines: typing.List[str] = []
        self.errors: typing.List[str] = []

    def say(self, line: str) -> None:
        self.lines.append(line)
        logger.info("{} {}".format(_LOG_PREFIX, line))

    def kind_state(self, kind: str) -> typing.Dict[str, typing.Any]:
        return dict(self.state.get(kind) or {})

    def save_state(self) -> None:
        self.direct_brand.ingest_state = self.state
        self.direct_brand.save(update_fields=["ingest_state", "updated_at"])


def _part_defaults(row: typing.Dict[str, typing.Any], filename: str) -> typing.Dict[str, typing.Any]:
    return {
        "line": row["line"],
        "upc": row["upc"] or None,
        "category": row["category"] or None,
        "description": row["description"] or None,
        "dealer_price": row["dealer_price"].quantize(Decimal("0.01")),
        "msrp": row["msrp"].quantize(Decimal("0.01")) if row["msrp"] is not None else None,
        "weight": row["weight_kg"],
        "length": row["length_cm"],
        "width": row["width_cm"],
        "height": row["height_cm"],
        "image_url": row["image_url"] or None,
        "bullet_features": row["bullet_features"] or None,
        "long_description": row["long_description"] or None,
        "one_line_fitment": row["one_line_fitment"] or None,
        "raw_data": row["raw_data"],
        "active": True,
        "source_filename": filename[:255],
    }


_PART_UPDATE_FIELDS = [
    "line",
    "upc",
    "category",
    "description",
    "dealer_price",
    "msrp",
    "weight",
    "length",
    "width",
    "height",
    "image_url",
    "bullet_features",
    "long_description",
    "one_line_fitment",
    "raw_data",
    "active",
    "source_filename",
    "updated_at",
]


def _record_format_error(run: _Run, kind: str, stored: StoredFile, sha: str, error: Exception, subject: str) -> None:
    """Unreadable file: change nothing, tell staff once per file content (the same bytes do not re-notify)."""
    kind_state = run.kind_state(kind)
    kind_state["format_error"] = {"file": stored.name, "sha256": sha, "error": str(error)[:500]}
    run.state[kind] = kind_state
    run.save_state()
    _staff_notice(subject, ["File: {}".format(stored.name), "Error: {}".format(error), "Nothing was changed."])


def _ingest_price_list(
    run: _Run, files: typing.Dict[str, typing.Optional[StoredFile]], apply_held: bool
) -> typing.Tuple[int, typing.Optional[typing.Set[str]]]:
    """Returns ``(parts_upserted, SKUs in the applied list or None when nothing was applied)``."""
    state = run.kind_state("price_list")
    held = state.get("held")
    use_held = bool(apply_held and held)
    if use_held:
        stored = _stored_file(run.store, held["file"])
    else:
        stored = files.get("price_list")
        if stored is None:
            run.say("price list: no file")
            return 0, None
    data, sha = run.store.read_with_sha256(stored.name)
    if use_held and sha != held["sha256"]:
        run.errors.append("held price list changed on disk; not applied")
        run.say("held price list {} changed since it was held; not applied".format(stored.name))
        return 0, None
    if not use_held and not run.force:
        if sha == state.get("sha256"):
            run.say("price list {}: unchanged, skipped".format(stored.name))
            return 0, None
        if held and held.get("sha256") == sha:
            run.say("price list {}: held, skipped (--apply-held-price-list applies it)".format(stored.name))
            return 0, None
        if (state.get("format_error") or {}).get("sha256") == sha:
            run.say("price list {}: format error already reported, skipped".format(stored.name))
            return 0, None

    parse_error: typing.Optional[Exception] = None
    try:
        result = parse_price_list(data)
    except exceptions.DemonException as e:
        parse_error = e
    if parse_error is not None:  # handled outside the except block so a notice failure is not chained to it
        run.errors.append("price list {}: {}".format(stored.name, parse_error))
        run.say("price list {} not readable: {}".format(stored.name, parse_error))
        _record_format_error(run, "price_list", stored, sha, parse_error, "Demon price list not readable")
        return 0, None
    no_price_skus = sorted(row["sku"] for row in result.rows if row["dealer_price"] <= 0)
    run.say(
        "price list {}: rows={} skipped_price={} skipped_line={} msrp_text={} no_price={}".format(
            stored.name,
            len(result.rows),
            result.skipped_price,
            result.skipped_line,
            result.msrp_text,
            len(no_price_skus),
        )
    )
    if no_price_skus:
        run.say(
            "no_price={} (dealer price 0, blank or not a number; not offered): {}{}".format(
                len(no_price_skus),
                ", ".join(no_price_skus[:NO_PRICE_SUMMARY_SKUS]),
                " ..." if len(no_price_skus) > NO_PRICE_SUMMARY_SKUS else "",
            )
        )

    new_by_sku = {row["sku"]: row for row in result.rows}
    current = dict(
        src_models.DirectBrandPart.objects.filter(provider=run.provider, active=True).values_list("sku", "dealer_price")
    )
    changed = sum(
        1
        for sku, price in current.items()
        if sku in new_by_sku and new_by_sku[sku]["dealer_price"].quantize(Decimal("0.01")) != price
    )
    dropped = [sku for sku in current if sku not in new_by_sku]
    changed_pct, dropped_pct = _pct(changed, len(current)), _pct(len(dropped), len(current))

    if current and not use_held and (changed_pct > PRICE_CHANGE_HOLD_PCT or dropped_pct > SKU_DROP_HOLD_PCT):
        state["held"] = {
            "file": stored.name,
            "sha256": sha,
            "changed_pct": round(changed_pct, 2),
            "dropped_pct": round(dropped_pct, 2),
        }
        state.pop("format_error", None)
        run.state["price_list"] = state
        run.save_state()
        run.say("price list held: changed={} dropped={}".format(_fmt_pct(changed_pct), _fmt_pct(dropped_pct)))
        run.say(
            "held: {} (limits: more than {:g}% changed, more than {:g}% dropped); "
            "sync_demon --apply-held-price-list applies it".format(
                stored.name, PRICE_CHANGE_HOLD_PCT, SKU_DROP_HOLD_PCT
            )
        )
        _staff_notice(
            "Demon price list held for review",
            [
                "File: {}".format(stored.name),
                "Dealer price changed on {} of {} current SKUs ({}).".format(
                    changed, len(current), _fmt_pct(changed_pct)
                ),
                "{} current SKUs are missing from it ({}).".format(len(dropped), _fmt_pct(dropped_pct)),
                "Nothing was applied. After checking the file run: sync_demon --apply-held-price-list",
            ],
        )
        return 0, None

    inactive_back = set(
        src_models.DirectBrandPart.objects.filter(provider=run.provider, active=False).values_list("sku", flat=True)
    ) & set(new_by_sku)
    with transaction.atomic():
        for start in range(0, len(result.rows), UPSERT_BATCH):
            batch = [
                src_models.DirectBrandPart(provider=run.provider, sku=row["sku"], **_part_defaults(row, stored.name))
                for row in result.rows[start : start + UPSERT_BATCH]
            ]
            src_models.DirectBrandPart.objects.bulk_create(
                batch,
                update_conflicts=True,
                unique_fields=["provider", "sku"],
                update_fields=_PART_UPDATE_FIELDS,
            )
        for start in range(0, len(dropped), UPSERT_BATCH):
            src_models.DirectBrandPart.objects.filter(
                provider=run.provider, sku__in=dropped[start : start + UPSERT_BATCH]
            ).update(active=False, updated_at=timezone.now())

    previous_no_price = set(state.get("no_price_skus") or [])
    run.state["price_list"] = {
        "file": stored.name,
        "sha256": sha,
        "applied_at": timezone.now().isoformat(),
        "applied_held": use_held,
        "rows": len(result.rows),
        "skipped_price": result.skipped_price,
        "skipped_line": result.skipped_line,
        "msrp_text": result.msrp_text,
        "no_price": len(no_price_skus),
        "no_price_skus": no_price_skus,
        "changed": changed,
        "dropped": len(dropped),
        "reactivated": len(inactive_back),
    }
    run.save_state()
    if use_held:
        run.say("applied held price list")
    run.say(
        "price list applied: changed={} dropped={} reactivated={} no_price={}".format(
            changed, len(dropped), len(inactive_back), len(no_price_skus)
        )
    )
    if set(no_price_skus) != previous_no_price:  # unchanged runs stay quiet
        gone = sorted(previous_no_price - set(no_price_skus))
        _staff_notice(
            "Demon price list: {} SKUs without a dealer price".format(len(no_price_skus)),
            [
                "File: {}".format(stored.name),
                "{} SKUs have a dealer price of 0, blank or not a number. They are not offered: no Demon price, "
                "search entry, part detail row or cart.".format(len(no_price_skus)),
                "No price: {}".format(", ".join(no_price_skus) or "none"),
                "Priced now (were without a price): {}".format(", ".join(gone) or "none"),
            ],
        )
    return len(result.rows), set(new_by_sku)


def _fitment_key(row: typing.Dict[str, typing.Any]) -> typing.Tuple:
    return (
        row["sku"],
        row["year_start"],
        row["year_end"],
        row["all_years"],
        row["make"],
        row["model"],
        row["submodel"],
        row["position"],
    )


def _fitment_model_row(provider: src_models.Providers, source_file: str, row: typing.Dict[str, typing.Any]):
    return src_models.DirectBrandFitment(
        provider=provider,
        source_file=source_file,
        sku=row["sku"],
        year_start=row["year_start"],
        year_end=row["year_end"],
        all_years=row["all_years"],
        make=row["make"],
        model_group=row["model_group"],
        model=row["model"],
        submodel=row["submodel"],
        vehicle_type=row["vehicle_type"],
        position=row["position"],
        note=row["note"],
        engine_base_id=row["engine_base_id"],
    )


def _ingest_fitment(run: _Run, files: typing.Dict[str, typing.Optional[StoredFile]]) -> None:
    fitment_state = run.kind_state("fitment")
    by_source = dict(fitment_state.get("files") or {})
    part_skus: typing.Optional[typing.Set[str]] = None
    for key in sorted(k for k in files if k.startswith("fitment:")):
        source_file = key.split(":", 1)[1]
        stored = files[key]
        if stored is None:
            run.say("fitment {}: no file".format(source_file))
            continue
        data, sha = run.store.read_with_sha256(stored.name)
        recorded = by_source.get(source_file) or {}
        if not run.force:
            if sha == recorded.get("sha256"):
                run.say("fitment {}: unchanged, skipped".format(stored.name))
                continue
            if (recorded.get("format_error") or {}).get("sha256") == sha:
                run.say("fitment {}: format error already reported, skipped".format(stored.name))
                continue
        parse_error: typing.Optional[Exception] = None
        try:
            result = parse_fitment(data)
        except exceptions.DemonException as e:
            parse_error = e
        if parse_error is not None:
            run.errors.append("fitment {}: {}".format(stored.name, parse_error))
            run.say("fitment {} not readable: {}".format(stored.name, parse_error))
            by_source[source_file] = dict(
                recorded, format_error={"file": stored.name, "sha256": sha, "error": str(parse_error)[:500]}
            )
            fitment_state["files"] = by_source
            run.state["fitment"] = fitment_state
            run.save_state()
            _staff_notice(
                "Demon fitment file not readable",
                ["File: {}".format(stored.name), "Error: {}".format(parse_error), "Nothing was changed."],
            )
            continue

        if part_skus is None:
            part_skus = set(
                src_models.DirectBrandPart.objects.filter(provider=run.provider).values_list("sku", flat=True)
            )
        old_keys = {
            _fitment_key(
                dict(
                    sku=r[0],
                    year_start=r[1],
                    year_end=r[2],
                    all_years=r[3],
                    make=r[4],
                    model=r[5],
                    submodel=r[6],
                    position=r[7],
                )
            )
            for r in src_models.DirectBrandFitment.objects.filter(
                provider=run.provider, source_file=source_file
            ).values_list("sku", "year_start", "year_end", "all_years", "make", "model", "submodel", "position")
        }
        rows = []
        for r in result.rows:
            year = r["year"]
            r = dict(
                r,
                year_start=year if year is not None else r["year_start"],
                year_end=year if year is not None else r["year_end"],
            )
            rows.append(r)
        new_keys = {_fitment_key(r) for r in rows}
        dropped_keys = old_keys - new_keys
        dropped_skus = sorted({k[0] for k in dropped_keys})
        with transaction.atomic():
            src_models.DirectBrandFitment.objects.filter(provider=run.provider, source_file=source_file).delete()
            for start in range(0, len(rows), FITMENT_BATCH):
                src_models.DirectBrandFitment.objects.bulk_create(
                    [_fitment_model_row(run.provider, source_file, r) for r in rows[start : start + FITMENT_BATCH]]
                )
        all_years_rows = sum(1 for r in rows if r["all_years"])
        not_in_price = sorted({r["sku"] for r in rows} - part_skus)
        by_source[source_file] = {
            "file": stored.name,
            "sha256": sha,
            "applied_at": timezone.now().isoformat(),
            "rows": len(rows),
            "all_years": all_years_rows,  # stored raw, never propagated to MasterPartFitment (OQ-10)
            "skipped_year": result.skipped_year,
            "skipped_sku": result.skipped_sku,
            "skus_not_in_price_list": len(not_in_price),
            "skus_not_in_price_list_listed": not_in_price[:NOT_IN_PRICE_LIST_LISTED_MAX],
            # Rows the previous file of this source had and this one no longer has: BE-7's reconcile removes the
            # matching MasterPartFitment rows (it recomputes from the table; this is the audit record).
            "dropped_rows": len(dropped_keys),
            "dropped_skus": dropped_skus[:DROPPED_SKUS_RECORDED_MAX],
        }
        fitment_state["files"] = by_source
        run.state["fitment"] = fitment_state
        run.save_state()
        run.say(
            "fitment {}: rows={} all_years={} skipped_year={} skipped_sku={} skus_not_in_price_list={} dropped_rows={}".format(
                stored.name,
                len(rows),
                all_years_rows,
                result.skipped_year,
                result.skipped_sku,
                len(not_in_price),
                len(dropped_keys),
            )
        )


def _ingest_stock(
    run: _Run, files: typing.Dict[str, typing.Optional[StoredFile]], apply_held: bool, stock_file: typing.Optional[str]
) -> str:
    """Returns the stock status for the summary line."""
    state = run.kind_state("stock")
    held = state.get("held")
    use_held = bool(apply_held and held)
    if use_held:
        stored = _stored_file(run.store, held["file"])
    elif stock_file:
        stored = _stored_file(run.store, stock_file)
    else:
        stored = files.get("stock")
        if stored is None:
            return "no file"
    data, sha = run.store.read_with_sha256(stored.name)
    if use_held and sha != held["sha256"]:
        run.errors.append("held stock file changed on disk; not applied")
        run.say("held stock file {} changed since it was held; not applied".format(stored.name))
        return "held file changed"
    if not use_held and not run.force:
        if sha == state.get("sha256"):
            run.say("stock {}: unchanged, skipped".format(stored.name))
            return "unchanged, skipped"
        if held and held.get("sha256") == sha:
            run.say("stock {}: held, skipped (--apply-held-stock applies it)".format(stored.name))
            return "held"
        if (state.get("format_error") or {}).get("sha256") == sha:
            run.say("stock {}: format error already reported, skipped".format(stored.name))
            return "format not recognised"

    parse_error: typing.Optional[Exception] = None
    try:
        result = parse_stock(data, stored.name)
    except exceptions.DemonStockFormatError as e:
        parse_error = e
    if parse_error is not None:
        run.say("stock format not recognised; stock unchanged")
        _record_format_error(run, "stock", stored, sha, parse_error, "Demon stock file not recognised")
        return "format not recognised"

    active = dict(
        src_models.DirectBrandPart.objects.filter(provider=run.provider, active=True).values_list("sku", "id")
    )
    named = {sku: qty for sku, qty in result.rows if sku in active}
    by_warehouse = result.warehouses or {}
    unknown = len(result.rows) - len(named)
    coverage = _pct(len(named), len(active))
    if not use_held and coverage < STOCK_COVERAGE_HOLD_PCT:
        state["held"] = {
            "file": stored.name,
            "sha256": sha,
            "coverage_pct": round(coverage, 2),
            "named": len(named),
            "active": len(active),
        }
        state.pop("format_error", None)
        run.state["stock"] = state
        run.save_state()
        run.say("stock held: coverage={}".format(_fmt_pct(coverage)))
        run.say(
            "held: {} names {} of {} active SKUs (limit: under {:g}%); sync_demon --apply-held-stock applies it".format(
                stored.name, len(named), len(active), STOCK_COVERAGE_HOLD_PCT
            )
        )
        _staff_notice(
            "Demon stock file held for review",
            [
                "File: {}".format(stored.name),
                "It names {} of {} active SKUs ({}).".format(len(named), len(active), _fmt_pct(coverage)),
                "Stock was not changed. After checking the file run: sync_demon --apply-held-stock",
            ],
        )
        return "held"

    synced_at = datetime.datetime.fromtimestamp(stored.mtime, tz=datetime.timezone.utc)
    parts = list(src_models.DirectBrandPart.objects.filter(provider=run.provider, active=True))
    for part in parts:
        part.stock_qty = named.get(part.sku, 0)
        part.stock_by_warehouse = by_warehouse.get(part.sku, {}) if part.sku in named else {}
        part.stock_synced_at = synced_at
        part.stock_source_filename = stored.name[:255]
    with transaction.atomic():
        src_models.DirectBrandPart.objects.bulk_update(
            parts,
            ["stock_qty", "stock_by_warehouse", "stock_synced_at", "stock_source_filename"],
            batch_size=UPSERT_BATCH,
        )
    zeroed = len(parts) - len(named)
    run.state["stock"] = {
        "file": stored.name,
        "sha256": sha,
        "applied_at": timezone.now().isoformat(),
        "applied_held": use_held,
        "named": len(named),
        "zeroed": zeroed,
        "unknown_skus": unknown,
        "skipped_qty": result.skipped_qty,
    }
    run.save_state()
    run.say("stock applied: named={} zeroed={}".format(len(named), zeroed))
    if unknown or result.skipped_qty:
        run.say("stock: unknown_skus={} skipped_qty={}".format(unknown, result.skipped_qty))
    return "applied"


def fetch_and_save_demon(
    force: bool = False,
    apply_held_price_list: bool = False,
    apply_held_stock: bool = False,
    stock_file: typing.Optional[str] = None,
) -> DemonIngestResult:
    """
    Ingest the newest Demon files into the raw tables: price list -> ``DirectBrandPart``, fitment workbooks ->
    ``DirectBrandFitment``, stock -> ``DirectBrandPart.stock_*``. Each kind is skipped when its newest file's sha256
    equals the one recorded in ``DirectBrand.ingest_state`` (unless ``force``).

    Held (nothing applied, staff notified once, recorded in ``ingest_state[...]["held"]``): a price list that
    changes the dealer price of more than 10% of current SKUs or drops more than 5% (never the first list); a stock
    file naming under 50% of active SKUs. ``apply_held_*`` applies the held file. An unrecognised stock file leaves
    stock unchanged and notifies staff (AC-20).

    ``stock_file`` names a file already in the store to use as the stock file instead of the newest one matching the
    catalog's ``stock_file_pattern`` (staff and verification use it). With neither, stock stays untouched
    (``stock_qty`` NULL = "not reported yet").

    Raises ``DemonBrandResolutionError`` (nothing written) when the provider has not exactly one brand link.
    Per-kind failures that leave the other kinds running are returned in ``errors``.
    """
    provider = _provider()
    brand_id = resolve_brand_id(provider)
    direct_brand = src_models.DirectBrand.objects.select_related("provider").filter(provider=provider).first()
    if direct_brand is None:
        raise exceptions.DemonException("Demon provider {} has no DirectBrand row.".format(provider.id))
    house_cp = src_models.CompanyProviders.objects.filter(
        company_id=direct_brand.house_company_id, provider=provider
    ).first()
    store = get_file_store(STORE_SLUG, credentials_helper.get_feed_credentials(house_cp) if house_cp else None)
    run = _Run(direct_brand, store, force)
    run.state["brand_id"] = brand_id
    files = newest_files(store)

    parts_upserted, _ = _ingest_price_list(run, files, apply_held_price_list)
    _ingest_fitment(run, files)
    stock_status = _ingest_stock(run, files, apply_held_stock, stock_file)
    fitment_rows = src_models.DirectBrandFitment.objects.filter(provider=provider).count()
    run.say("parts_upserted={} fitment_rows={} stock={}".format(parts_upserted, fitment_rows, stock_status))
    run.state["last_run"] = {
        "at": timezone.now().isoformat(),
        "parts_upserted": parts_upserted,
        "fitment_rows": fitment_rows,
        "stock": stock_status,
        "errors": run.errors,
    }
    run.save_state()
    return DemonIngestResult(run.lines, run.errors, parts_upserted, fitment_rows, stock_status)


# ----------------------------------------------------------------------------------------------
# Propagation into MasterPart / ProviderPart / inventory / house price / fitment
#
# Ownership on a MasterPart Meyer (or another distributor) also carries: Demon never changes brand, part_number,
# sku or aaia_code of an existing row and only fills blank description / image_url / gtin / category; it writes only
# its own ProviderPart, inventory and house price rows; and its fitment is authoritative for the masters it owns.
# ----------------------------------------------------------------------------------------------
PROPAGATE_BATCH = 500
HOUSE_PRICE_BATCH = 1000
FITMENT_UPSERT_BATCH = 2000
MASTER_FITMENT_TEXT_MAX = 128  # MasterPartFitment.make / model

# Command that re-adds each source's fitment after a purge, by Providers.kind (BrandProviderKind value).
FITMENT_RESTORE_COMMANDS: typing.Dict[int, str] = {
    enums.BrandProviderKind.TURN_14.value: "sync_turn14_fitment_sweep / sync_master_part_fitments_from_turn14_vcdb "
    "/ sync_master_part_fitments_from_pace_catalog_vcdb",
    enums.BrandProviderKind.THOROUGHBRED_DIESEL.value: "sync_master_part_fitments_from_thoroughbred",
    enums.BrandProviderKind.RANDYS_WORLDWIDE.value: "sync_master_part_fitments_from_randys",
    enums.BrandProviderKind.XDP.value: "sync_master_part_fitments_from_xdp",
    enums.BrandProviderKind.ASAP_NETWORK.value: "sync_asap_network",
    enums.BrandProviderKind.SB.value: "the S&B step of ingest_all_providers",
    enums.BrandProviderKind.ROUGH_COUNTRY.value: "the Rough Country step of ingest_all_providers",
}
FITMENT_RESTORE_FALLBACK = (
    "sync_turn14_fitment_sweep, sync_master_part_fitments_from_turn14_vcdb, "
    "sync_master_part_fitments_from_pace_catalog_vcdb, sync_master_part_fitments_from_thoroughbred, "
    "sync_master_part_fitments_from_randys, sync_master_part_fitments_from_xdp, "
    "sync_master_part_fitments_from_summit, sync_asap_network, or the S&B / Rough Country step of ingest_all_providers"
)


def _decimal_text(value: typing.Optional[Decimal]) -> typing.Optional[str]:
    return "{:g}".format(value) if value is not None else None


def _product_details(part: src_models.DirectBrandPart) -> typing.List[typing.Dict[str, typing.Any]]:
    dims = [part.length, part.width, part.height]
    dimensions = " x ".join(_decimal_text(d) for d in dims) if all(d is not None for d in dims) else None
    return [
        {"key": "sku", "label": "SKU", "value": part.sku},
        {"key": "upc", "label": "UPC", "value": part.upc or None},
        {"key": "line", "label": "Line", "value": part.line},
        {"key": "weight", "label": "Weight (kg)", "value": _decimal_text(part.weight)},
        {"key": "dimensions", "label": "Dimensions L x W x H (cm)", "value": dimensions},
        {"key": "fitment", "label": "Fitment", "value": part.one_line_fitment or None},
        {"key": "features", "label": "Features", "value": part.bullet_features or None},
    ]


def _fill_master_blanks(rows: typing.List[typing.Tuple[typing.Any, ...]]) -> None:
    """``rows``: (master_part_id, description, image_url, gtin, category). Fills only fields that are NULL or ''."""
    if not rows:
        return
    placeholders = ", ".join(["(%s::bigint, %s::text, %s::text, %s::text, %s::text)"] * len(rows))
    params = [x for row in rows for x in row]
    sql = """
        UPDATE master_parts mp SET
            description = CASE WHEN COALESCE(mp.description, '') = '' AND COALESCE(v.description, '') <> ''
                               THEN v.description ELSE mp.description END,
            image_url = CASE WHEN COALESCE(mp.image_url, '') = '' AND COALESCE(v.image_url, '') <> ''
                             THEN v.image_url ELSE mp.image_url END,
            gtin = CASE WHEN COALESCE(mp.gtin, '') = '' AND COALESCE(v.gtin, '') <> ''
                        THEN v.gtin ELSE mp.gtin END,
            category = CASE WHEN COALESCE(mp.category, '') = '' AND COALESCE(v.category, '') <> ''
                            THEN v.category ELSE mp.category END,
            updated_at = NOW()
        FROM (VALUES {}) AS v(id, description, image_url, gtin, category)
        WHERE mp.id = v.id AND (
            (COALESCE(mp.description, '') = '' AND COALESCE(v.description, '') <> '')
            OR (COALESCE(mp.image_url, '') = '' AND COALESCE(v.image_url, '') <> '')
            OR (COALESCE(mp.gtin, '') = '' AND COALESCE(v.gtin, '') <> '')
            OR (COALESCE(mp.category, '') = '' AND COALESCE(v.category, '') <> '')
        )
    """.format(
        placeholders
    )
    with connection.cursor() as cursor:
        cursor.execute(sql, params)


def _fill_master_data_blanks(rows: typing.List[typing.Tuple[typing.Any, ...]]) -> None:
    """
    ``rows``: (master_part_id, long description, images as JSON text, overwrite description). Fills only blank fields of
    an existing row; the description is also replaced when ``overwrite`` is true (a master Demon created) or the stored
    text still carries a ``[vehicle]``/``[name]`` placeholder (earlier ingests stored the templated column).
    """
    if not rows:
        return
    placeholders = ", ".join(["(%s::bigint, %s::text, %s::jsonb, %s::boolean)"] * len(rows))
    params = [x for row in rows for x in row]
    sql = """
        UPDATE master_part_data d SET
            description = CASE WHEN COALESCE(v.description, '') <> '' AND (
                                   COALESCE(d.description, '') = '' OR v.overwrite
                                   OR d.description LIKE '%%[vehicle]%%' OR d.description LIKE '%%[name]%%')
                               THEN v.description ELSE d.description END,
            images = CASE WHEN (d.images IS NULL OR d.images = '[]'::jsonb OR d.images = 'null'::jsonb)
                               AND v.images IS NOT NULL THEN v.images ELSE d.images END,
            updated_at = NOW()
        FROM (VALUES {}) AS v(master_part_id, description, images, overwrite)
        WHERE d.master_part_id = v.master_part_id AND (
            (COALESCE(v.description, '') <> '' AND d.description IS DISTINCT FROM v.description AND (
                COALESCE(d.description, '') = '' OR v.overwrite
                OR d.description LIKE '%%[vehicle]%%' OR d.description LIKE '%%[name]%%'))
            OR ((d.images IS NULL OR d.images = '[]'::jsonb OR d.images = 'null'::jsonb) AND v.images IS NOT NULL)
        )
    """.format(
        placeholders
    )
    with connection.cursor() as cursor:
        cursor.execute(sql, params)


def _unoffered_part_qs(provider: src_models.Providers):
    """Raw rows Demon does not offer: dropped from the latest list, or listed with a dealer price of 0 (no price)."""
    return src_models.DirectBrandPart.objects.filter(Q(active=False) | Q(dealer_price__lte=0), provider=provider)


def _propagate_parts(
    provider: src_models.Providers, brand_id: int, summary: typing.Dict[str, typing.Any]
) -> typing.Set[str]:
    """
    Active ``DirectBrandPart`` rows -> MasterPart (exact, normalized/sku/barcode ladder, else create), blank-only
    fills, MasterPartData, the Demon ProviderPart and its inventory. Returns the SKUs that got a ProviderPart.
    """
    import pgbulk

    from src.integrations.services import master_parts
    from src.integrations.utils import master_part_matching as mp_matching

    category_by_source = master_parts._load_category_mapping_by_source()
    aaia_code = src_models.Brands.objects.filter(id=brand_id).values_list("aaia_code", flat=True).first()
    exact = ladder = created = collisions = inventory_rows = 0
    claimed: typing.Dict[int, str] = {}
    placed_skus: typing.Set[str] = set()
    last_id = 0
    while True:
        batch = list(
            src_models.DirectBrandPart.objects.filter(
                provider=provider, active=True, dealer_price__gt=0, id__gt=last_id
            ).order_by("id")[:PROPAGATE_BATCH]
        )
        if not batch:
            break
        last_id = batch[-1].id
        by_sku = {part.sku: part for part in batch}
        pairs = [(brand_id, sku) for sku in by_sku]
        existing_by_key: typing.Dict[typing.Tuple[int, str], typing.Optional[int]] = {
            (brand_id, part_number): master_id
            for part_number, master_id in src_models.MasterPart.objects.filter(
                brand_id=brand_id, part_number__in=list(by_sku)
            ).values_list("part_number", "id")
        }
        exact_keys = set(existing_by_key)
        exact += len(exact_keys)
        ladder += mp_matching.extend_with_normalized_matches(
            existing_by_key,
            pairs,
            {(brand_id, sku): part.upc for sku, part in by_sku.items()},
            provider_id=provider.id,
            provider_kind=enums.BrandProviderKind.DEMON.value,
            sku_by_key={(brand_id, sku): sku for sku in by_sku},
            external_id_by_key={(brand_id, sku): sku for sku in by_sku},
        )
        # One master carries one Demon ProviderPart. A master already taken by another SKU (this run, or an earlier
        # run under a different external id) is not shared: a ladder match then becomes a new master, an exact
        # match (the part number is taken) is skipped and counted.
        taken_in_db = dict(
            src_models.ProviderPart.objects.filter(
                provider=provider, master_part_id__in=[m for m in existing_by_key.values() if m]
            ).values_list("master_part_id", "provider_external_id")
        )
        for key in pairs:
            master_id = existing_by_key.get(key)
            if master_id is None:
                continue
            owner_sku = claimed.get(master_id) or taken_in_db.get(master_id)
            if owner_sku not in (None, key[1]):
                logger.warning(
                    "{} master {} is already Demon SKU {}; SKU {} not attached".format(
                        _LOG_PREFIX, master_id, owner_sku, key[1]
                    )
                )
                existing_by_key[key] = None
                if key in exact_keys:
                    collisions += 1
                    exact -= 1
                    existing_by_key[key] = -1  # exact part number is taken: skip, do not create
                else:
                    ladder -= 1
            else:
                claimed[master_id] = key[1]

        provider_parts_by_sku: typing.Dict[str, src_models.ProviderPart] = {}
        master_by_sku: typing.Dict[str, int] = {}
        category_by_sku: typing.Dict[str, typing.Tuple[typing.Optional[str], typing.Optional[str]]] = {}
        new_masters = []
        for sku, part in by_sku.items():
            master_id = existing_by_key.get((brand_id, sku))
            if master_id == -1:
                continue
            category, overview = master_parts._lookup_categories_from_mapping(part.category, category_by_source)
            if category is None:
                category = (part.category or "").strip() or None
            category_by_sku[sku] = (category, overview)
            if master_id is not None:
                master_by_sku[sku] = master_id
            else:
                new_masters.append(
                    src_models.MasterPart(
                        brand_id=brand_id,
                        part_number=sku,
                        sku=sku,
                        gtin=part.upc or None,
                        description=part.description or None,
                        image_url=part.image_url or None,
                        category=category,
                        aaia_code=aaia_code,
                    )
                )

        if new_masters:
            pgbulk.upsert(src_models.MasterPart, new_masters, unique_fields=["brand", "part_number"], update_fields=[])
            created_ids = dict(
                src_models.MasterPart.objects.filter(
                    brand_id=brand_id, part_number__in=[mp.part_number for mp in new_masters]
                ).values_list("part_number", "id")
            )
            for sku, master_id in created_ids.items():
                master_by_sku[sku] = master_id
            created += len(created_ids)
            to_mark = []
            for sku, master_id in created_ids.items():
                by_sku[sku].created_master_part_id = master_id
                to_mark.append(by_sku[sku])
            src_models.DirectBrandPart.objects.bulk_update(to_mark, ["created_master_part_id"])

        # Blank-only fills on masters that already existed (a created master already carries these values).
        new_skus = {mp.part_number for mp in new_masters}
        _fill_master_blanks(
            [
                (
                    master_by_sku[sku],
                    by_sku[sku].description,
                    by_sku[sku].image_url,
                    by_sku[sku].upc,
                    category_by_sku[sku][0],
                )
                for sku in master_by_sku
                if sku not in new_skus
            ]
        )

        data_rows = []
        for sku, master_id in master_by_sku.items():
            part = by_sku[sku]
            data_rows.append(
                src_models.MasterPartData(
                    master_part_id=master_id,
                    description=part.long_description or None,
                    images=[part.image_url] if part.image_url else None,
                    source_provider=provider,
                    source_external_id=sku,
                )
            )
        if data_rows:
            pgbulk.upsert(src_models.MasterPartData, data_rows, unique_fields=["master_part"], update_fields=[])
            _fill_master_data_blanks(
                [
                    (
                        row.master_part_id,
                        row.description,
                        json.dumps(row.images) if row.images else None,
                        by_sku[row.source_external_id].created_master_part_id == row.master_part_id,
                    )
                    for row in data_rows
                ]
            )

        for sku, master_id in master_by_sku.items():
            part = by_sku[sku]
            category, overview = category_by_sku[sku]
            provider_parts_by_sku[sku] = src_models.ProviderPart(
                master_part=src_models.MasterPart(id=master_id),
                provider=provider,
                provider_external_id=sku,
                distributor_refreshed_at=part.updated_at,
                category=category,
                overview_category=overview,
                product_details=_product_details(part),
                is_discontinued=False,
            )
        if provider_parts_by_sku:
            pgbulk.upsert(
                src_models.ProviderPart,
                list(provider_parts_by_sku.values()),
                unique_fields=["master_part", "provider"],
                update_fields=[
                    "provider_external_id",
                    "distributor_refreshed_at",
                    "category",
                    "overview_category",
                    "product_details",
                    "is_discontinued",
                ],
            )
            placed_skus.update(provider_parts_by_sku)

            # Inventory: only for SKUs a stock file has named (no row, not a zero row, before the first file).
            stocked = {sku: by_sku[sku] for sku in provider_parts_by_sku if by_sku[sku].stock_qty is not None}
            if stocked:
                pp_ids = dict(
                    src_models.ProviderPart.objects.filter(
                        provider=provider, provider_external_id__in=list(stocked)
                    ).values_list("provider_external_id", "id")
                )
                now = timezone.now()
                inventory = [
                    src_models.ProviderPartInventory(
                        provider_part=src_models.ProviderPart(id=pp_ids[sku]),
                        warehouse_total_qty=part.stock_qty,
                        manufacturer_inventory=None,
                        manufacturer_esd=None,
                        warehouse_availability=part.stock_by_warehouse or None,
                        last_synced_at=part.stock_synced_at or now,
                        updated_at=now,
                    )
                    for sku, part in stocked.items()
                    if sku in pp_ids
                ]
                pgbulk.upsert(
                    src_models.ProviderPartInventory,
                    inventory,
                    unique_fields=["provider_part"],
                    update_fields=["warehouse_total_qty", "warehouse_availability", "last_synced_at", "updated_at"],
                )
                inventory_rows += len(inventory)

    # Dropped and unpriced SKUs: only Demon's own ProviderPart is flagged (a master is never discontinued).
    inactive = list(_unoffered_part_qs(provider).values_list("sku", flat=True))
    discontinued = 0
    for start in range(0, len(inactive), PROPAGATE_BATCH):
        discontinued += src_models.ProviderPart.objects.filter(
            provider=provider, provider_external_id__in=inactive[start : start + PROPAGATE_BATCH]
        ).update(is_discontinued=True, updated_at=timezone.now())
    summary.update(
        exact=exact,
        ladder=ladder,
        created=created,
        collisions=collisions,
        discontinued=discontinued,
        inventory_rows=inventory_rows,
    )
    return placed_skus


def sync_demon_house_pricing() -> typing.Dict[str, int]:
    """
    The one stored dealer price: company 58's (the house company's) ``ProviderPartCompanyPricing`` row per active Demon
    ``ProviderPart`` with a dealer price above 0 (cost = dealer price, msrp), house rows of dropped and unpriced SKUs
    deleted, then the house connection marked ``initial_sync_completed`` / CONNECTED. Idempotent; never touches another
    company's rows.
    """
    import pgbulk

    provider = _provider()
    direct_brand = src_models.DirectBrand.objects.filter(provider=provider).first()
    if direct_brand is None:
        raise exceptions.DemonException("Demon provider {} has no DirectBrand row.".format(provider.id))
    house_id = direct_brand.house_company_id
    pp_by_sku = dict(
        src_models.ProviderPart.objects.filter(provider=provider).values_list("provider_external_id", "id")
    )
    now = timezone.now()
    written = 0
    last_id = 0
    while True:
        parts = list(
            src_models.DirectBrandPart.objects.filter(
                provider=provider, active=True, dealer_price__gt=0, id__gt=last_id
            ).order_by("id")[:HOUSE_PRICE_BATCH]
        )
        if not parts:
            break
        last_id = parts[-1].id
        rows = [
            src_models.ProviderPartCompanyPricing(
                provider_part=src_models.ProviderPart(id=pp_by_sku[part.sku]),
                company_id=house_id,
                cost=part.dealer_price,
                msrp=part.msrp,
                last_synced_at=now,
            )
            for part in parts
            if part.sku in pp_by_sku
        ]
        if rows:
            pgbulk.upsert(
                src_models.ProviderPartCompanyPricing,
                rows,
                unique_fields=["provider_part", "company"],
                update_fields=["cost", "msrp", "last_synced_at", "updated_at"],
            )
            written += len(rows)
    inactive = list(_unoffered_part_qs(provider).values_list("sku", flat=True))
    deleted = 0
    for start in range(0, len(inactive), HOUSE_PRICE_BATCH):
        deleted += src_models.ProviderPartCompanyPricing.objects.filter(
            company_id=house_id,
            provider_part__provider=provider,
            provider_part__provider_external_id__in=inactive[start : start + HOUSE_PRICE_BATCH],
        )._raw_delete(src_models.ProviderPartCompanyPricing.objects.db)
    src_models.CompanyProviders.objects.filter(company_id=house_id, provider=provider).update(
        initial_sync_completed=True,
        status=enums.CompanyProviderConnectionStatus.CONNECTED.value,
        status_name=enums.CompanyProviderConnectionStatus.CONNECTED.name,
        status_checked_at=now,
    )
    no_price = src_models.DirectBrandPart.objects.filter(provider=provider, active=True, dealer_price__lte=0).count()
    return {"house_price_rows": written, "no_price": no_price, "house_price_deleted": deleted}


def _lock_fitment_exclusive() -> None:
    from src.integrations.utils import fitment_writes

    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", [fitment_writes.DIRECT_BRAND_FITMENT_LOCK])


def reconcile_demon_fitment(provider: src_models.Providers) -> typing.Dict[str, typing.Any]:
    """
    Make every owned master's MasterPartFitment rows exactly Demon's file (the fitment authority). A master is owned when
    its Demon ProviderPart has at least one non-"All" Demon fitment row and its SKU has a dealer price (an unpriced part
    is not offered by Demon, so other sources keep their fitment there). Model column -> ``model``; submodel, engine and
    drive type stay empty (OQ-6); Year "All" rows create nothing (OQ-10). One transaction under the exclusive advisory
    lock the shared fitment writer takes in shared mode.

    The upsert here is Django's ``bulk_create(update_conflicts=True)`` rather than the guarded writer: the guard would
    drop exactly the rows this reconcile owns.
    """
    no_price_skus = list(
        src_models.DirectBrandPart.objects.filter(provider=provider, dealer_price__lte=0).values_list("sku", flat=True)
    )
    pp_master = dict(
        src_models.ProviderPart.objects.filter(provider=provider)
        .exclude(provider_external_id__in=no_price_skus)
        .values_list("provider_external_id", "master_part_id")
    )
    keys: typing.Set[typing.Tuple] = set()
    all_years = skipped_blank = 0
    no_part: typing.Set[str] = set()
    raw = src_models.DirectBrandFitment.objects.filter(provider=provider).values_list(
        "sku", "year_start", "year_end", "all_years", "make", "model"
    )
    for sku, year_start, year_end, is_all, make, model in raw.iterator():
        if is_all:
            all_years += 1
            continue
        master_id = pp_master.get(sku)
        if master_id is None:
            no_part.add(sku)
            continue
        make = (make or "").strip()[:MASTER_FITMENT_TEXT_MAX]
        model = (model or "").strip()[:MASTER_FITMENT_TEXT_MAX]
        if year_start is None or year_end is None or not make or not model:
            skipped_blank += 1
            continue
        keys.add((master_id, year_start, year_end, make, model))
    owned = {key[0] for key in keys}
    sorted_keys = sorted(keys)

    replaced: typing.Dict[int, int] = {}
    with transaction.atomic():
        _lock_fitment_exclusive()
        previous_owners = set(
            src_models.DirectBrandFitmentOwner.objects.filter(provider=provider).values_list(
                "master_part_id", flat=True
            )
        )
        src_models.DirectBrandFitmentOwner.objects.filter(provider=provider).exclude(master_part_id__in=owned).delete()
        src_models.DirectBrandFitmentOwner.objects.bulk_create(
            [
                src_models.DirectBrandFitmentOwner(master_part_id=master_id, provider=provider)
                for master_id in sorted(owned - previous_owners)
            ],
            ignore_conflicts=True,
        )
        # Rows first (identical rows left by another source are taken over, keeping their ids), then every other
        # source's remaining row on an owned master goes.
        for start in range(0, len(sorted_keys), FITMENT_UPSERT_BATCH):
            src_models.MasterPartFitment.objects.bulk_create(
                [
                    src_models.MasterPartFitment(
                        master_part_id=master_id,
                        year_start=year_start,
                        year_end=year_end,
                        make=make,
                        model=model,
                        submodel="",
                        engine="",
                        drive_type="",
                        source_provider=provider,
                    )
                    for master_id, year_start, year_end, make, model in sorted_keys[
                        start : start + FITMENT_UPSERT_BATCH
                    ]
                ],
                update_conflicts=True,
                unique_fields=[
                    "master_part",
                    "year_start",
                    "year_end",
                    "make",
                    "model",
                    "submodel",
                    "engine",
                    "drive_type",
                ],
                update_fields=["source_provider", "updated_at"],
            )
        others = src_models.MasterPartFitment.objects.filter(master_part_id__in=owned).exclude(source_provider=provider)
        for row in others.values("source_provider_id").annotate(n=Count("id")):
            replaced[row["source_provider_id"] or 0] = row["n"]
        others.delete()
        # Demon rows the file no longer has (or that left the owner set).
        stale_ids = [
            row_id
            for row_id, master_id, year_start, year_end, make, model, submodel, engine, drive_type in (
                src_models.MasterPartFitment.objects.filter(
                    master_part_id__in=owned, source_provider=provider
                ).values_list(
                    "id",
                    "master_part_id",
                    "year_start",
                    "year_end",
                    "make",
                    "model",
                    "submodel",
                    "engine",
                    "drive_type",
                )
            )
            if (master_id, year_start, year_end, make, model) not in keys or submodel or engine or drive_type
        ]
        removed_stale = len(stale_ids)
        for start in range(0, len(stale_ids), FITMENT_UPSERT_BATCH):
            src_models.MasterPartFitment.objects.filter(id__in=stale_ids[start : start + FITMENT_UPSERT_BATCH]).delete()
        removed_unowned, _ = (
            src_models.MasterPartFitment.objects.filter(source_provider=provider)
            .exclude(master_part_id__in=owned)
            .delete()
        )
    names = dict(src_models.Providers.objects.filter(id__in=[i for i in replaced if i]).values_list("id", "name"))
    return {
        "rows": len(keys),
        "owned": len(owned),
        "all_years": all_years,
        "skus_without_part": len(no_part),
        "skipped_blank": skipped_blank,
        "removed_stale": removed_stale,
        "removed_unowned": removed_unowned,
        "replaced": {
            str(pid): {"name": names.get(pid, "none") if pid else "none", "rows": n} for pid, n in replaced.items()
        },
    }


def _save_propagation_state(summary: typing.Dict[str, typing.Any], fitment: typing.Dict[str, typing.Any]) -> None:
    direct_brand = src_models.DirectBrand.objects.get(provider=_provider())
    state = dict(direct_brand.ingest_state or {})
    fitment_state = dict(state.get("fitment") or {})
    cumulative = {k: dict(v) for k, v in (fitment_state.get("replaced_by_source") or {}).items()}
    for pid, info in fitment["replaced"].items():
        entry = cumulative.setdefault(pid, {"name": info["name"], "rows": 0})
        entry["rows"] += info["rows"]
    fitment_state["replaced_by_source"] = cumulative  # every source ever replaced: what a purge must restore
    state["fitment"] = fitment_state
    state["propagation"] = dict(
        summary, at=timezone.now().isoformat(), fitment={k: v for k, v in fitment.items() if k != "replaced"}
    )
    direct_brand.ingest_state = state
    direct_brand.save(update_fields=["ingest_state", "updated_at"])


def propagate_demon() -> typing.List[str]:
    """
    Raw Demon tables -> MasterPart / ProviderPart / inventory / house price / fitment. Returns summary lines.
    Raises ``DemonBrandResolutionError`` (nothing written) unless the provider has exactly one brand link.
    """
    provider = _provider()
    brand_id = resolve_brand_id(provider)
    summary: typing.Dict[str, typing.Any] = {"brand_id": brand_id}
    _propagate_parts(provider, brand_id, summary)
    # The house price follows the ProviderPart upsert in the same call: approval shows prices at once.
    summary.update(sync_demon_house_pricing())
    fitment = reconcile_demon_fitment(provider)
    summary["provider_parts"] = src_models.ProviderPart.objects.filter(provider=provider).count()
    _save_propagation_state(summary, fitment)
    owners = src_models.DirectBrandFitmentOwner.objects.filter(provider=provider).count()
    return [
        "propagated: parts={} exact={} ladder={} created={} collisions={} discontinued={}".format(
            summary["provider_parts"],
            summary["exact"],
            summary["ladder"],
            summary["created"],
            summary["collisions"],
            summary["discontinued"],
        ),
        "inventory_rows={} house_price_rows={} no_price={}".format(
            summary["inventory_rows"], summary["house_price_rows"], summary["no_price"]
        ),
        "fitment: rows={} owned={} not_owned_demon_parts={} all_years_not_propagated={} skus_without_part={} "
        "skipped_blank={} replaced_by_source={}".format(
            fitment["rows"],
            owners,
            summary["provider_parts"] - owners,
            fitment["all_years"],
            fitment["skus_without_part"],
            fitment["skipped_blank"],
            {v["name"]: v["rows"] for v in fitment["replaced"].values()} or "none",
        ),
    ]


def purge_demon(dry_run: bool = True) -> typing.List[str]:
    """
    Rollback aid: undo the propagation. Deletes Demon ``ProviderPart``s without PO lines (the rest are discontinued and
    zeroed), Demon's house price rows, its MasterPartFitment rows and owner rows (the reverse of the reconcile), and a
    ``MasterPart`` only when Demon created it and nothing else references it. Fields Demon filled on shared masters stay.
    The raw ``DirectBrand*`` tables are not touched. Prints what restores the other sources' fitment.
    """
    provider = _provider()
    demon_pps = list(src_models.ProviderPart.objects.filter(provider=provider).values_list("id", "master_part_id"))
    pp_ids = [pp_id for pp_id, _ in demon_pps]
    with_po: typing.Set[int] = set()
    for start in range(0, len(pp_ids), PROPAGATE_BATCH):
        chunk = pp_ids[start : start + PROPAGATE_BATCH]
        with_po.update(
            src_models.PurchaseOrderLineItem.objects.filter(provider_part_id__in=chunk).values_list(
                "provider_part_id", flat=True
            )
        )
        with_po.update(
            src_models.PurchaseOrderLineItem.objects.filter(kit_source_provider_part_id__in=chunk)
            .exclude(kit_source_provider_part_id=None)
            .values_list("kit_source_provider_part_id", flat=True)
        )
    deletable_pp = {pp_id: master_id for pp_id, master_id in demon_pps if pp_id not in with_po}
    kept_pp = [pp_id for pp_id in pp_ids if pp_id in with_po]
    touched_masters = set(deletable_pp.values())
    created_marks = set(
        src_models.DirectBrandPart.objects.filter(provider=provider, created_master_part_id__isnull=False).values_list(
            "created_master_part_id", flat=True
        )
    )
    candidates = sorted(touched_masters & created_marks)
    deletable_masters: typing.List[int] = []
    for start in range(0, len(candidates), PROPAGATE_BATCH):
        chunk = candidates[start : start + PROPAGATE_BATCH]
        other_rows = set(
            src_models.ProviderPart.objects.filter(master_part_id__in=chunk)
            .exclude(id__in=list(deletable_pp))
            .values_list("master_part_id", flat=True)
        )
        sm_rows = set(
            src_models.ShopMonkeySyncPart.objects.filter(master_part_id__in=chunk).values_list(
                "master_part_id", flat=True
            )
        )
        deletable_masters.extend(m for m in chunk if m not in other_rows and m not in sm_rows)
    shared_masters = touched_masters - set(deletable_masters)
    fitment_qs = src_models.MasterPartFitment.objects.filter(source_provider=provider)
    fitment_rows = fitment_qs.count()
    owner_rows = src_models.DirectBrandFitmentOwner.objects.filter(provider=provider).count()

    direct_brand = src_models.DirectBrand.objects.get(provider=provider)
    replaced = (direct_brand.ingest_state or {}).get("fitment", {}).get("replaced_by_source") or {}
    restore: typing.List[str] = []
    for pid, info in sorted(replaced.items()):
        kind = (
            src_models.Providers.objects.filter(id=int(pid)).values_list("kind", flat=True).first()
            if int(pid)
            else None
        )
        restore.append(
            "{} ({} rows): {}".format(
                info["name"], info["rows"], FITMENT_RESTORE_COMMANDS.get(kind, FITMENT_RESTORE_FALLBACK)
            )
        )
    restore_text = "; ".join(restore) if restore else FITMENT_RESTORE_FALLBACK

    lines = [
        "{} {} provider parts, {} masters (Demon-created, unreferenced), keep {} shared masters, "
        "delete {} Demon fitment rows and {} owners; restore with: {}".format(
            "would delete" if dry_run else "deleted",
            len(deletable_pp),
            len(deletable_masters),
            len(shared_masters),
            fitment_rows,
            owner_rows,
            restore_text,
        )
    ]
    if kept_pp:
        lines.append(
            "{} {} provider parts referenced by purchase orders (discontinued, stock zeroed)".format(
                "would keep" if dry_run else "kept", len(kept_pp)
            )
        )
    if dry_run:
        return lines

    house_id = direct_brand.house_company_id
    with transaction.atomic():
        _lock_fitment_exclusive()
        fitment_qs.delete()
        src_models.DirectBrandFitmentOwner.objects.filter(provider=provider).delete()
        src_models.ProviderPartCompanyPricing.objects.filter(provider_part__provider=provider).delete()
        if kept_pp:
            src_models.ProviderPart.objects.filter(id__in=kept_pp).update(
                is_discontinued=True, updated_at=timezone.now()
            )
            src_models.ProviderPartInventory.objects.filter(provider_part_id__in=kept_pp).update(warehouse_total_qty=0)
        ids = list(deletable_pp)
        for start in range(0, len(ids), PROPAGATE_BATCH):
            src_models.ProviderPart.objects.filter(id__in=ids[start : start + PROPAGATE_BATCH]).delete()
        for start in range(0, len(deletable_masters), PROPAGATE_BATCH):
            chunk = deletable_masters[start : start + PROPAGATE_BATCH]
            src_models.MasterPart.objects.filter(id__in=chunk).delete()
            src_models.DirectBrandPart.objects.filter(provider=provider, created_master_part_id__in=chunk).update(
                created_master_part_id=None
            )
        state = dict(direct_brand.ingest_state or {})
        state["propagation"] = {"purged_at": timezone.now().isoformat(), "house_company_id": house_id}
        direct_brand.ingest_state = state
        direct_brand.save(update_fields=["ingest_state", "updated_at"])
    return lines
