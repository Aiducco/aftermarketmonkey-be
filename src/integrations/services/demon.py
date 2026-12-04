"""
Demon (direct brand) files: finds the newest file per kind in the file store, parses it, and ingests it into the
raw tables (``DirectBrandPart``, ``DirectBrandFitment``). Nothing here touches MasterPart / ProviderPart / pricing:
the propagation into those (``sync_derived_from_demon``) is a separate step that runs after ``fetch_and_save_demon``.
"""
import datetime
import logging
import typing
from decimal import Decimal

from django.db import transaction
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
    run.say(
        "price list {}: rows={} skipped_price={} skipped_line={} msrp_text={} zero_price={}".format(
            stored.name,
            len(result.rows),
            result.skipped_price,
            result.skipped_line,
            result.msrp_text,
            result.zero_price,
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

    run.state["price_list"] = {
        "file": stored.name,
        "sha256": sha,
        "applied_at": timezone.now().isoformat(),
        "applied_held": use_held,
        "rows": len(result.rows),
        "skipped_price": result.skipped_price,
        "skipped_line": result.skipped_line,
        "msrp_text": result.msrp_text,
        "zero_price": result.zero_price,
        "changed": changed,
        "dropped": len(dropped),
        "reactivated": len(inactive_back),
    }
    run.save_state()
    if use_held:
        run.say("applied held price list")
    run.say(
        "price list applied: changed={} dropped={} reactivated={} zero_price={}".format(
            changed, len(dropped), len(inactive_back), result.zero_price
        )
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
        part.stock_synced_at = synced_at
        part.stock_source_filename = stored.name[:255]
    with transaction.atomic():
        src_models.DirectBrandPart.objects.bulk_update(
            parts, ["stock_qty", "stock_synced_at", "stock_source_filename"], batch_size=UPSERT_BATCH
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

    ``stock_file`` names a file already in the store to use as the stock file (the catalog has no stock pattern yet,
    OQ-1; this is how staff and verification feed one). Without a pattern or this, stock stays untouched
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
