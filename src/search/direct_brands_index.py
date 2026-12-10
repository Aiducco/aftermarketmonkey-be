"""
Meilisearch index of direct-brand parts (Demon today): ``direct_brand_parts``.

Holds only the master parts behind an active direct-brand ProviderPart (~1,300 docs), in the same document shape
as the ``parts`` index plus the brand's own filter fields (``db_*``): product line, the brand's category, the
makes / make|model pairs / positions from its fitment file, an MSRP band and an in-stock flag. Parts search on the
frontend switches to this index when the selected brand has documents here, which gives that brand its own filter
bar without making new fields filterable on the 4.7M-document ``parts`` index (on Meilisearch 1.11 that setting
change reprocesses every document). ``reindex()`` rebuilds it in seconds and runs after every Demon import.
"""
import logging
import typing

from django.conf import settings

from src import constants as src_constants
from src.integrations.clients.demon import feed_spec as demon_feed_spec
from src.search import meilisearch_client

logger = logging.getLogger(__name__)

INDEX_NAME = getattr(settings, "MEILISEARCH_INDEX_DIRECT_BRAND_PARTS", "direct_brand_parts")

DB_FIELDS = [
    "db_line",
    "db_category",
    "db_makes",
    "db_make_models",
    "db_positions",
    "db_price_band",
    "db_in_stock",
]
FILTERABLE_ATTRIBUTES = ["brand_name", "fitment_keys", "distributor_names"] + DB_FIELDS
# make|model pairs: ~2,000+ distinct across Demon today; Meilisearch silently truncates a facet past this.
MAX_VALUES_PER_FACET = 10000
MAX_TOTAL_HITS = 5000
BATCH_SIZE = 500

PRICE_BAND_UNDER_250 = "Under $250"
PRICE_BAND_250_500 = "$250 - $500"
PRICE_BAND_ABOVE_500 = "Above $500"


def is_configured() -> bool:
    return meilisearch_client.is_configured()


def setup_index() -> bool:
    """Create / configure the index. Instant: the index is small. Idempotent."""
    if not is_configured():
        logger.warning("Meilisearch not configured (MEILISEARCH_HOST empty). Skipping direct-brand index setup.")
        return False
    client = meilisearch_client._get_client()
    try:
        client.get_index(INDEX_NAME)
    except Exception:
        client.wait_for_task(client.create_index(INDEX_NAME, {"primaryKey": "id"}).task_uid)
    index = client.index(INDEX_NAME)
    task = index.update_settings(
        {
            "searchableAttributes": meilisearch_client.SEARCHABLE_ATTRIBUTES,
            "filterableAttributes": FILTERABLE_ATTRIBUTES,
            "sortableAttributes": meilisearch_client.SORTABLE_ATTRIBUTES,
            "faceting": {"maxValuesPerFacet": MAX_VALUES_PER_FACET},
            "pagination": {"maxTotalHits": MAX_TOTAL_HITS},
            "typoTolerance": {"disableOnAttributes": meilisearch_client.TYPO_DISABLED_ATTRIBUTES},
        }
    )
    status = client.wait_for_task(task.task_uid, timeout_in_ms=120000)
    ok = getattr(status, "status", None) == "succeeded"
    logger.info("Meilisearch index '%s' configured: ok=%s filterable=%s", INDEX_NAME, ok, FILTERABLE_ATTRIBUTES)
    return ok


def _price_band(msrp) -> typing.Optional[str]:
    if msrp is None:
        return None
    if msrp < 250:
        return PRICE_BAND_UNDER_250
    if msrp <= 500:
        return PRICE_BAND_250_500
    return PRICE_BAND_ABOVE_500


def _split_positions(value: str) -> typing.List[str]:
    return [p.strip() for p in (value or "").split("|") if p.strip()]


def direct_brand_fields_for_master_ids() -> typing.Dict[int, typing.Dict[str, typing.Any]]:
    """
    {master_part_id: {db_* ...}} for every master behind an active (not discontinued) direct-brand ProviderPart.
    One query per table: ProviderPart -> DirectBrandPart by (provider, sku) -> DirectBrandFitment (dated rows only;
    the "All" year rows are an axle-to-component map, not vehicles).
    """
    from src.models import DirectBrandFitment, DirectBrandPart, ProviderPart

    links = list(
        ProviderPart.objects.filter(
            provider__kind__in=src_constants.direct_brand_kind_values(),
            is_discontinued=False,
            master_part_id__isnull=False,
        )
        .order_by("id")
        .values_list("master_part_id", "provider_id", "provider_external_id")
    )
    master_by_key: typing.Dict[typing.Tuple[int, str], int] = {}
    for master_id, provider_id, sku in links:
        master_by_key.setdefault((provider_id, sku), master_id)
    provider_ids = {key[0] for key in master_by_key}
    if not provider_ids:
        return {}

    fields: typing.Dict[int, typing.Dict[str, typing.Any]] = {}
    for provider_id, sku, line, category, msrp, stock_qty in DirectBrandPart.objects.filter(
        provider_id__in=provider_ids
    ).values_list("provider_id", "sku", "line", "category", "msrp", "stock_qty"):
        master_id = master_by_key.get((provider_id, sku))
        if master_id is None or master_id in fields:
            continue
        category = (category or "").strip()
        doc = {
            "db_line": demon_feed_spec.demon_line(line, category, sku),
            "db_category": category,
            "db_makes": set(),
            "db_make_models": set(),
            "db_positions": set(),
            "db_in_stock": bool(stock_qty and stock_qty > 0),
        }
        band = _price_band(msrp)
        if band:
            doc["db_price_band"] = band
        fields[master_id] = doc

    for provider_id, sku, make, model, position in DirectBrandFitment.objects.filter(
        provider_id__in=provider_ids, all_years=False
    ).values_list("provider_id", "sku", "make", "model", "position"):
        master_id = master_by_key.get((provider_id, (sku or "").strip()))
        doc = fields.get(master_id) if master_id is not None else None
        if doc is None:
            continue
        make, model = (make or "").strip(), (model or "").strip()
        if make:
            doc["db_makes"].add(make)
            if model:
                doc["db_make_models"].add("{}|{}".format(make, model))
        doc["db_positions"].update(_split_positions(position))

    for doc in fields.values():
        for key in ("db_makes", "db_make_models", "db_positions"):
            doc[key] = sorted(doc[key])
    return fields


def build_documents() -> typing.List[typing.Dict[str, typing.Any]]:
    """Documents for the index: the ``parts`` document of each master + its db_* fields."""
    from src.models import MasterPart

    db_fields = direct_brand_fields_for_master_ids()
    ids = sorted(db_fields)
    docs: typing.List[typing.Dict[str, typing.Any]] = []
    for start in range(0, len(ids), BATCH_SIZE):
        chunk = ids[start : start + BATCH_SIZE]
        batch = list(MasterPart.objects.filter(id__in=chunk).select_related("brand").order_by("id"))
        batch_ids = [p.id for p in batch]
        built = meilisearch_client._build_docs_for_batch(
            batch,
            meilisearch_client._bulk_category_map_for_ids(batch_ids),
            meilisearch_client._bulk_fitment_keys_map_for_ids(batch_ids),
            meilisearch_client._bulk_distributors_map_for_ids(batch_ids),
            meilisearch_client._bulk_image_fallback_map_for_ids(batch_ids),
        )
        for doc in built:
            doc.update(db_fields[doc["id"]])
        docs.extend(built)
    return docs


def reindex() -> typing.Tuple[int, int]:
    """
    Rebuild the index in place: set up settings, upload every current document, then delete documents of parts
    that are no longer direct-brand parts. Returns (uploaded, deleted). Raises on an upload failure.
    """
    if not setup_index():
        raise RuntimeError("Direct-brand index setup failed")
    docs = build_documents()
    if not meilisearch_client._upload_raw_docs(docs, index_name=INDEX_NAME, wait_for_completion=True):
        raise RuntimeError("Direct-brand index upload failed")
    keep = {doc["id"] for doc in docs}
    client = meilisearch_client._get_client()
    index = client.index(INDEX_NAME)
    existing: typing.List[int] = []
    offset = 0
    while True:
        page = index.get_documents({"fields": ["id"], "limit": 1000, "offset": offset})
        rows = getattr(page, "results", []) or []
        existing.extend(int(getattr(row, "id", None) or dict(row).get("id")) for row in rows)
        if len(rows) < 1000:
            break
        offset += 1000
    stale = [doc_id for doc_id in existing if doc_id not in keep]
    if stale:
        client.wait_for_task(index.delete_documents(stale).task_uid, timeout_in_ms=120000)
    logger.info("Direct-brand index '%s' rebuilt: uploaded=%s deleted=%s", INDEX_NAME, len(docs), len(stale))
    return len(docs), len(stale)
