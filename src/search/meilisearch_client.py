"""
Meilisearch client for parts search index.
Backend uses master key for indexing; frontend will use a public read-only key.
"""
import hashlib
import json
import logging
import time
import typing
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from django.conf import settings
from django.db import connection

logger = logging.getLogger(__name__)

INDEX_NAME = getattr(settings, "MEILISEARCH_INDEX_PARTS", "parts")
INDEX_NAME_VEHICLES = getattr(settings, "MEILISEARCH_INDEX_VEHICLES", "vehicles")

# Full reindex: tune via MEILISEARCH_REINDEX_BATCH_SIZE and MEILISEARCH_REINDEX_UPLOAD_WORKERS.
# Larger batches + multiple parallel upload threads are faster; retries still cover transient HTTP errors.
REINDEX_DEFAULT_BATCH_SIZE = getattr(settings, "MEILISEARCH_REINDEX_BATCH_SIZE", 20000)
REINDEX_DEFAULT_UPLOAD_WORKERS = getattr(settings, "MEILISEARCH_REINDEX_UPLOAD_WORKERS", 8)

# Some MasterParts (bearing kits, oil, axle hardware -- anything genuinely near-universal-fit)
# have hundreds to thousands of MasterPartFitment rows, which expand into a fitment_keys array
# that alone can run 100s of KB per document (confirmed live: one part with 2685 raw fitment
# rows produced a 13,036-entry, 459KB fitment_keys array). A flat row-count batch size doesn't
# account for this -- a batch that happens to land on an id range dense with these parts can
# balloon to tens of MB in one HTTP request, which reliably times out regardless of how long the
# client-side timeout is (confirmed live: the same two batches failed every night for 5+ days
# even at a 30-minute timeout). Splitting oversized batches by estimated payload bytes (not just
# doc count) keeps every individual request to a sane size without changing what's indexed.
_MAX_UPLOAD_BATCH_BYTES = 4_000_000

_REINDEX_ADD_RETRIES = 4
_REINDEX_TRANSIENT_SUBSTRINGS = (
    "connection reset",
    "connection aborted",
    "remote end closed",
    "timed out",
    "timeout",
    "temporarily unavailable",
    "bad gateway",
    "gateway time-out",
    "eof occurred",
)


def _transient_meilisearch_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return any(s in msg for s in _REINDEX_TRANSIENT_SUBSTRINGS)


# Searchable: what the user types to find results (brand_name is on the document for filtering only)
# Order is relevance order in Meilisearch: a match in an earlier attribute outranks a later one,
# which is why part_aliases sits directly behind part_number -- an alias hit is still a
# part-number hit, and must beat a coincidental match in the description prose.
SEARCHABLE_ATTRIBUTES = ["part_number", "part_aliases", "sku", "description", "aaia_code", "gtin"]

# Attributes where a one-character difference means a DIFFERENT product, not a near miss.
# Meilisearch allows 1 typo at >=5 chars and 2 at >=9 by default, so without this 'C16444D4'
# matches 'C16444D5' and every part-number search becomes approximate. The same reasoning
# already applies in tires_index.py and wheels_index.py, which disable it on their own
# identifier attributes.
#
# This has to be applied in BOTH setup_index() and the zero-downtime staging path: the staging
# index is created fresh on every nightly swap and configured by hand there, so a setting added
# only to setup_index() is silently reset the next time the swap runs (exactly what happened to
# maxValuesPerFacet and maxTotalHits -- see the comments in that path).
TYPO_DISABLED_ATTRIBUTES = ["part_number", "part_aliases", "sku", "aaia_code", "gtin"]

# Filterable: for sidebar / API filters; categories come from first ProviderPart with non-empty category
# fitment_keys: one entry per (year, make, model) the part fits, plus a more specific
# (year, make, model, submodel, drive_type, engine) entry when that data exists - see
# _bulk_fitment_keys_map_for_ids().
# distributor_names: every distinct distributor with a ProviderPart for this MasterPart - see
# _bulk_distributors_map_for_ids(). Small (max 9 of 36 possible today), unlike fitment_keys.
FILTERABLE_ATTRIBUTES = ["brand_name", "category", "overview_category", "fitment_keys", "distributor_names"]

# Sortable: brand_name/created_at need no extra data (already on every doc). distributor_count
# (len(distributor_ids)) is a proxy for "easiest to source" -- carried by more distributors.
SORTABLE_ATTRIBUTES = ["brand_name", "created_at", "distributor_count"]

# vehicles index: one doc per distinct (year, make, model, submodel, drive_type, engine) combo
# from MasterPartFitment (expanded per-year). No searchable attributes - the FE drives this
# purely through facet distribution + filters (cascading Year -> Make -> Model, then an optional
# Submodel/Drivetrain/Engine refinement) to power the fitment_keys filter above.
VEHICLES_FILTERABLE_ATTRIBUTES = ["year", "make", "model", "submodel", "drive_type", "engine"]

# Meilisearch's default maxValuesPerFacet (100) silently truncates facetDistribution once a
# facet has more than 100 distinct values, keeping only the first 100 in sort order - for
# "year" (118 distinct values spanning 1909-2026, sorted alphabetically/ascending) that cut off
# every year from 2009 onward, making the newest and most commonly filtered-on model years
# disappear from the FE's year dropdown even though the underlying data was always there.
VEHICLES_MAX_VALUES_PER_FACET = 150

# Same truncation risk as VEHICLES_MAX_VALUES_PER_FACET above, but for brand_name: ~3,400 distinct
# brands have parts today, well past Meilisearch's default-100 cutoff -- setup_index() below never
# raised this for the parts index (only setup_vehicles_index() did), so a brand_name facet query
# would silently drop the vast majority of brands. Sized with headroom above the current count.
PARTS_MAX_VALUES_PER_FACET = 4000

# Meilisearch's default pagination.maxTotalHits (1000) caps offset+limit for EVERY search query,
# not just full-catalog browsing -- confirmed live: offset=998/limit=5 on a distinct=brand_name
# query only returned 2 hits, silently making every brand alphabetically past ~"D" unreachable
# via pagination (~4,200 distinct brands exist). Raised with headroom the same way as
# PARTS_MAX_VALUES_PER_FACET above. This is what lets a paginated "all brands" listing use the
# regular /search endpoint directly (distinct=brand_name + sort=["brand_name:asc"] +
# limit/offset) instead of needing a separate endpoint.
PARTS_MAX_TOTAL_HITS = 5000


def _get_client():
    """Lazy import to avoid import errors when meilisearch is not installed."""
    import meilisearch

    host = getattr(settings, "MEILISEARCH_HOST", "http://localhost:7700")
    api_key = getattr(settings, "MEILISEARCH_MASTER_KEY", None) or ""
    timeout = getattr(settings, "MEILISEARCH_HTTP_TIMEOUT", 600)
    return meilisearch.Client(host, api_key, timeout=timeout)


def is_configured() -> bool:
    """Return True if Meilisearch is configured (host set)."""
    host = getattr(settings, "MEILISEARCH_HOST", "").strip()
    return bool(host)


def setup_index() -> bool:
    """
    Create index and configure searchable/filterable attributes.
    Idempotent: safe to run multiple times.
    Returns True on success.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured (MEILISEARCH_HOST empty). Skipping setup.")
        return False

    try:
        client = _get_client()
        index = client.index(INDEX_NAME)

        index.update_searchable_attributes(SEARCHABLE_ATTRIBUTES)
        index.update_filterable_attributes(FILTERABLE_ATTRIBUTES)
        index.update_sortable_attributes(SORTABLE_ATTRIBUTES)
        index.update_faceting_settings({"maxValuesPerFacet": PARTS_MAX_VALUES_PER_FACET})
        index.update_pagination_settings({"maxTotalHits": PARTS_MAX_TOTAL_HITS})
        index.update_typo_tolerance({"disableOnAttributes": TYPO_DISABLED_ATTRIBUTES})

        logger.info(
            "Meilisearch index '%s' configured: searchable=%s, filterable=%s, sortable=%s, maxValuesPerFacet=%s, maxTotalHits=%s, typoDisabled=%s",
            INDEX_NAME,
            SEARCHABLE_ATTRIBUTES,
            FILTERABLE_ATTRIBUTES,
            SORTABLE_ATTRIBUTES,
            PARTS_MAX_VALUES_PER_FACET,
            PARTS_MAX_TOTAL_HITS,
            TYPO_DISABLED_ATTRIBUTES,
        )
        return True
    except Exception as e:
        logger.exception("Meilisearch setup failed: %s", str(e))
        return False


def setup_vehicles_index() -> bool:
    """
    Create/configure the small ``vehicles`` reference index (filterable attributes only, no
    searchable attributes - see VEHICLES_FILTERABLE_ATTRIBUTES). Idempotent.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured (MEILISEARCH_HOST empty). Skipping vehicles setup.")
        return False

    try:
        client = _get_client()
        index = client.index(INDEX_NAME_VEHICLES)
        index.update_filterable_attributes(VEHICLES_FILTERABLE_ATTRIBUTES)
        index.update_faceting_settings({"maxValuesPerFacet": VEHICLES_MAX_VALUES_PER_FACET})
        logger.info(
            "Meilisearch index '%s' configured: filterable=%s, maxValuesPerFacet=%s",
            INDEX_NAME_VEHICLES,
            VEHICLES_FILTERABLE_ATTRIBUTES,
            VEHICLES_MAX_VALUES_PER_FACET,
        )
        return True
    except Exception as e:
        logger.exception("Meilisearch vehicles setup failed: %s", str(e))
        return False


def _get_brand_name(part) -> str:
    """Get brand name from MasterPart (part.brand -> Brands.name)."""
    if not part.brand_id:
        return ""
    try:
        brand = part.brand
        return (brand.name or "").strip() if brand else ""
    except Exception:
        return ""


def _index_categories_for_master_part(part) -> typing.Tuple[str, str]:
    """
    Map / index fields: first ProviderPart (by id) with non-empty ``category`` ->
    (category, overview_category). Empty strings when none.
    Used for single-part indexing (e.g. post-save signals).
    For bulk reindex use _bulk_category_map_for_ids() instead.
    """
    if not part or not getattr(part, "id", None):
        return "", ""
    cache = getattr(part, "_prefetched_objects_cache", None)
    from src import constants as src_constants

    hidden_kinds = src_constants.direct_brand_kind_values()
    if cache and "provider_parts" in cache:
        for pp in part.provider_parts.all():
            if pp.is_discontinued and pp.provider.kind in hidden_kinds:
                continue
            c = (pp.category or "").strip()
            if c:
                return c, (pp.overview_category or "").strip()
    from src.models import ProviderPart

    for pp in (
        ProviderPart.objects.filter(master_part_id=part.id)
        .exclude(is_discontinued=True, provider__kind__in=hidden_kinds)
        .order_by("id")
    ):
        c = (pp.category or "").strip()
        if c:
            return c, (pp.overview_category or "").strip()
    return "", ""


def _bulk_category_map_for_ids(
    master_part_ids: typing.List[int],
) -> typing.Dict[int, typing.Tuple[str, str]]:
    """
    Single query: returns {master_part_id: (category, overview_category)} for the first
    ProviderPart (lowest id) with a non-empty category for each id in the list.
    Replaces the per-part N+1 lookup during bulk reindex.
    """
    from src import constants as src_constants
    from src.models import ProviderPart

    result: typing.Dict[int, typing.Tuple[str, str]] = {}
    if not master_part_ids:
        return result
    seen: typing.Set[int] = set()
    qs = (
        ProviderPart.objects.filter(master_part_id__in=master_part_ids)
        .exclude(is_discontinued=True, provider__kind__in=src_constants.direct_brand_kind_values())
        .exclude(category__isnull=True)
        .exclude(category="")
        .order_by("master_part_id", "id")
        .values("master_part_id", "category", "overview_category")
    )
    for row in qs:
        mpid = row["master_part_id"]
        if mpid not in seen:
            result[mpid] = (row["category"] or "", row["overview_category"] or "")
            seen.add(mpid)
    return result


def _bulk_distributors_map_for_ids(
    master_part_ids: typing.List[int],
) -> typing.Dict[int, typing.Tuple[typing.List[int], typing.List[str]]]:
    """
    Single query: returns {master_part_id: ([provider_id, ...], [provider_name, ...])} -- every
    distinct distributor with at least one ProviderPart for that master part. Same one-query,
    grouped-in-Python shape as _bulk_category_map_for_ids -- no per-part N+1.

    A direct brand's discontinued row (dropped or unpriced SKU) does not count: it is not offered.

    Small by construction: a MasterPart can only be carried by as many distinct distributors as
    exist in the system (36 today), and in practice the real distribution is tiny -- confirmed
    live against production: 74% of parts have exactly 1 distributor, average 1.43, and the
    single most-carried part in the whole ~3.2M-row catalog has only 9. Nothing like
    fitment_keys' up-to-13,036-entry arrays, so this doesn't need the same size-aware upload
    batching consideration that field required.
    """
    from src import constants as src_constants
    from src.models import ProviderPart

    result: typing.Dict[int, typing.Tuple[typing.List[int], typing.List[str]]] = {}
    if not master_part_ids:
        return result
    seen: typing.Dict[int, typing.Set[int]] = {}
    qs = (
        ProviderPart.objects.filter(master_part_id__in=master_part_ids)
        .exclude(is_discontinued=True, provider__kind__in=src_constants.direct_brand_kind_values())
        .order_by("master_part_id")
        .values("master_part_id", "provider_id", "provider__name")
        .distinct()
    )
    for row in qs:
        mpid = row["master_part_id"]
        pid = row["provider_id"]
        provider_ids_seen = seen.setdefault(mpid, set())
        if pid in provider_ids_seen:
            continue
        provider_ids_seen.add(pid)
        ids, names = result.setdefault(mpid, ([], []))
        ids.append(pid)
        names.append(row["provider__name"] or "")
    return result


def _bulk_image_fallback_map_for_ids(master_part_ids: typing.List[int]) -> typing.Dict[int, str]:
    """
    {master_part_id: first_image_url} for parts whose MasterPartData has at least one image --
    used as a fallback when MasterPart.image_url itself is blank (e.g. a part whose originating
    distributor feed never supplied a primary image, but ASAP Network or another enrichment
    source later filled MasterPartData.images). One query, grouped in Python, no per-part N+1 --
    same shape as the other bulk maps above.
    """
    from src.models import MasterPartData

    result: typing.Dict[int, str] = {}
    if not master_part_ids:
        return result
    qs = MasterPartData.objects.filter(master_part_id__in=master_part_ids, images__isnull=False).values(
        "master_part_id", "images"
    )
    for row in qs:
        images = row["images"]
        if isinstance(images, list) and images:
            result[row["master_part_id"]] = images[0]
    return result


def _fitment_keys_for_row(
    year_start: int,
    year_end: int,
    make: str,
    model: str,
    submodel: str,
    drive_type: str,
    engine: str,
) -> typing.List[str]:
    """
    Expand one MasterPartFitment row's year range into per-year keys. Always emits the coarse
    "year|make|model" key; additionally emits the detailed key (with submodel/drive_type/engine)
    when at least one of those three is non-blank, so the common all-blank case doesn't double
    every entry for no reason. See the module-level design note in the fitment plan for why
    per-year expansion (vs. storing the range) is needed to avoid cross-contamination in
    Meilisearch's array filtering.
    """
    has_detail = bool((submodel or "").strip() or (drive_type or "").strip() or (engine or "").strip())
    keys = []
    for year in range(year_start, year_end + 1):
        keys.append("{}|{}|{}".format(year, make, model))
        if has_detail:
            keys.append("{}|{}|{}|{}|{}|{}".format(year, make, model, submodel, drive_type, engine))
    return keys


def _bulk_fitment_keys_map_for_ids(
    master_part_ids: typing.List[int],
) -> typing.Dict[int, typing.List[str]]:
    """
    Single query: returns {master_part_id: [fitment_key, ...]} for all MasterPartFitment rows
    belonging to the given ids, expanded per-year and deduped. Mirrors
    _bulk_category_map_for_ids() — one query, grouped in Python, no per-part N+1.
    """
    from src.models import MasterPartFitment

    result: typing.Dict[int, typing.Set[str]] = {}
    if not master_part_ids:
        return {}
    qs = MasterPartFitment.objects.filter(master_part_id__in=master_part_ids).values(
        "master_part_id",
        "year_start",
        "year_end",
        "make",
        "model",
        "submodel",
        "drive_type",
        "engine",
    )
    for row in qs:
        mpid = row["master_part_id"]
        keys = _fitment_keys_for_row(
            row["year_start"],
            row["year_end"],
            row["make"],
            row["model"],
            row["submodel"],
            row["drive_type"],
            row["engine"],
        )
        result.setdefault(mpid, set()).update(keys)
    return {mpid: sorted(keys) for mpid, keys in result.items()}


def _build_docs_for_batch(
    parts: typing.List,
    cat_map: typing.Dict[int, typing.Tuple[str, str]],
    fitment_map: typing.Optional[typing.Dict[int, typing.List[str]]] = None,
    distributors_map: typing.Optional[typing.Dict[int, typing.Tuple[typing.List[int], typing.List[str]]]] = None,
    image_fallback_map: typing.Optional[typing.Dict[int, str]] = None,
) -> typing.List[typing.Dict]:
    """
    Build Meilisearch document dicts for a batch of MasterPart instances.
    ``cat_map`` comes from _bulk_category_map_for_ids(), ``fitment_map`` from
    _bulk_fitment_keys_map_for_ids(), ``distributors_map`` from
    _bulk_distributors_map_for_ids(), ``image_fallback_map`` from
    _bulk_image_fallback_map_for_ids() — all four pre-computed in the main thread so worker
    threads only do the HTTP upload, not DB queries.
    """
    fitment_map = fitment_map or {}
    distributors_map = distributors_map or {}
    image_fallback_map = image_fallback_map or {}
    docs = []
    for part in parts:
        brand_name = _get_brand_name(part)
        category, overview_category = cat_map.get(part.id, ("", ""))
        distributor_ids, distributor_names = distributors_map.get(part.id, ([], []))
        docs.append(
            {
                "id": part.id,
                "brand_id": part.brand_id,
                "brand_name": brand_name or "",
                "part_number": part.part_number or "",
                "part_aliases": part.part_aliases or [],
                "sku": part.sku or "",
                "description": (part.description or "")[:10000],
                "aaia_code": part.aaia_code or "",
                "image_url": part.image_url or image_fallback_map.get(part.id) or "",
                "gtin": part.gtin or "",
                "category": category,
                "overview_category": overview_category,
                "fitment_keys": fitment_map.get(part.id, []),
                "distributor_ids": distributor_ids,
                "distributor_names": distributor_names,
                "distributor_count": len(distributor_ids),
                "created_at": part.created_at.isoformat() if part.created_at else None,
                "updated_at": part.updated_at.isoformat() if part.updated_at else None,
            }
        )
    return docs


def _estimate_docs_bytes(docs: typing.List[typing.Dict]) -> int:
    """Rough UTF-8 payload size of ``docs`` if sent as a JSON array. Every field in a Meilisearch
    parts doc is already a JSON-native type (see _build_docs_for_batch) so plain json.dumps is
    safe here -- this is only a threshold check, not the actual wire payload (the meilisearch SDK
    does its own serialization), so exactness doesn't matter, just staying in the right ballpark."""
    if not docs:
        return 0
    return len(json.dumps(docs).encode("utf-8"))


def _split_docs_by_bytes(
    docs: typing.List[typing.Dict],
    max_bytes: int = _MAX_UPLOAD_BATCH_BYTES,
) -> typing.List[typing.List[typing.Dict]]:
    """
    Greedily group ``docs`` into chunks whose estimated JSON size stays under ``max_bytes``.
    A single document larger than max_bytes on its own still gets its own one-doc chunk rather
    than looping forever or silently dropping it -- Meilisearch's own document size limit is far
    above anything one MasterPart doc could realistically produce, so a lone oversized chunk is
    still fine to upload, just not batched with anything else.
    """
    if not docs:
        return []
    chunks: typing.List[typing.List[typing.Dict]] = []
    current: typing.List[typing.Dict] = []
    current_bytes = 2  # account for the enclosing "[" "]"
    for doc in docs:
        doc_bytes = _estimate_docs_bytes([doc])
        if current and current_bytes + doc_bytes > max_bytes:
            chunks.append(current)
            current = []
            current_bytes = 2
        current.append(doc)
        current_bytes += doc_bytes
    if current:
        chunks.append(current)
    return chunks


def _upload_one_chunk_raw(
    docs: typing.List[typing.Dict],
    index_name: str,
    wait_for_completion: bool,
) -> bool:
    """Single add_documents call with retries -- one already-size-checked chunk. See
    _upload_raw_docs for the size-splitting wrapper that calls this."""
    if not docs:
        return True
    last_err: typing.Optional[BaseException] = None
    for attempt in range(_REINDEX_ADD_RETRIES):
        try:
            client = _get_client()
            index = client.index(index_name)
            task = index.add_documents(docs, primary_key="id")
            if wait_for_completion:
                result = client.wait_for_task(task.task_uid, timeout_in_ms=300_000)
                if result.status != "succeeded":
                    logger.error(
                        "Meilisearch _upload_raw_docs: task did not succeed | index=%s len=%s "
                        "task_uid=%s status=%s error=%s",
                        index_name,
                        len(docs),
                        task.task_uid,
                        result.status,
                        getattr(result, "error", None),
                    )
                    return False
            return True
        except Exception as e:
            last_err = e
            if attempt < _REINDEX_ADD_RETRIES - 1 and _transient_meilisearch_error(e):
                wait_s = min(30.0, 2.0**attempt)
                logger.warning(
                    "Meilisearch _upload_raw_docs: transient error (retry) | index=%s len=%s attempt=%s/%s "
                    "wait_s=%.1f err_type=%s err=%s",
                    index_name,
                    len(docs),
                    attempt + 1,
                    _REINDEX_ADD_RETRIES,
                    wait_s,
                    type(e).__name__,
                    e,
                )
                time.sleep(wait_s)
                continue
            logger.exception(
                "Meilisearch _upload_raw_docs: failed | index=%s len=%s attempt=%s err_type=%s",
                index_name,
                len(docs),
                attempt + 1,
                type(e).__name__,
            )
            return False
    if last_err:
        logger.exception("Meilisearch _upload_raw_docs: exhausted retries | index=%s err=%s", index_name, last_err)
    return False


def _upload_raw_docs(
    docs: typing.List[typing.Dict],
    index_name: str = INDEX_NAME,
    wait_for_completion: bool = False,
) -> bool:
    """
    Upload pre-built document dicts to Meilisearch with retries.
    Returns True on success. Workers and single-threaded paths both use this.
    Pass ``index_name`` to target a staging index during zero-downtime reindex.

    Meilisearch's add_documents() only enqueues an async task - a successful call here does
    NOT mean the documents were actually accepted (e.g. an invalid document id fails
    asynchronously, after this call already returned). Pass ``wait_for_completion=True`` to
    poll the task and treat a non-"succeeded" status as a real failure instead of a false
    positive. Off by default for the large parts-index bulk reindex (waiting per-batch would
    meaningfully slow down a ~2.9M-row run, and its document ids are always plain MasterPart
    integers so this specific failure mode can't occur there); the small vehicles index turns
    it on since correctness matters more than throughput at that scale.

    Splits into byte-sized sub-chunks first (see _split_docs_by_bytes) -- a handful of
    near-universal-fit parts with huge fitment_keys arrays can otherwise inflate one "batch" of
    otherwise-ordinary documents into a multi-MB request that reliably times out regardless of
    how long the client-side timeout is.
    """
    if not docs:
        return True
    chunks = _split_docs_by_bytes(docs)
    if len(chunks) > 1:
        logger.info(
            "Meilisearch _upload_raw_docs: split oversized batch | index=%s total_docs=%s " "total_bytes=%s chunks=%s",
            index_name,
            len(docs),
            _estimate_docs_bytes(docs),
            len(chunks),
        )
    return all(_upload_one_chunk_raw(chunk, index_name, wait_for_completion) for chunk in chunks)


def _part_to_document(part) -> typing.Dict:
    """Convert MasterPart instance to Meilisearch document."""
    return master_part_to_index_shape(part)


def master_part_to_index_shape(part) -> typing.Dict:
    """
    Public shape of a MasterPart as stored in the Meilisearch parts index.
    Use for API responses that should match indexed search hits (e.g. audit/history tables).

    ``category`` and ``overview_category`` are filter-only in Meilisearch; values come from the
    first ``ProviderPart`` (by id) with a non-empty ``category`` for that master part.
    """
    brand_name = _get_brand_name(part)
    category, overview_category = _index_categories_for_master_part(part)
    part_id = getattr(part, "id", None)
    fitment_keys = _bulk_fitment_keys_map_for_ids([part_id]).get(part_id, []) if part_id else []
    distributor_ids, distributor_names = (
        _bulk_distributors_map_for_ids([part_id]).get(part_id, ([], [])) if part_id else ([], [])
    )
    image_fallback = _bulk_image_fallback_map_for_ids([part_id]).get(part_id) if part_id else None
    return {
        "id": part.id,
        "brand_id": part.brand_id,
        "brand_name": brand_name or "",  # Never None for Meilisearch
        "part_number": part.part_number or "",
        "part_aliases": part.part_aliases or [],
        "sku": part.sku or "",
        "description": (part.description or "")[:10000],  # Meilisearch has limits
        "aaia_code": part.aaia_code or "",
        "image_url": part.image_url or image_fallback or "",
        "gtin": part.gtin or "",
        "category": category or "",
        "overview_category": overview_category or "",
        "fitment_keys": fitment_keys,
        "distributor_ids": distributor_ids,
        "distributor_names": distributor_names,
        "distributor_count": len(distributor_ids),
        "created_at": part.created_at.isoformat() if part.created_at else None,
        "updated_at": part.updated_at.isoformat() if part.updated_at else None,
    }


def add_documents(parts: typing.List) -> bool:
    """
    Index a list of MasterPart instances.
    Returns True on success.
    Retries on transient network / proxy errors (connection reset, timeouts).
    """
    if not is_configured() or not parts:
        return bool(not parts)

    docs = [_part_to_document(p) for p in parts]
    last_err: typing.Optional[BaseException] = None
    for attempt in range(_REINDEX_ADD_RETRIES):
        try:
            client = _get_client()
            index = client.index(INDEX_NAME)
            index.add_documents(docs, primary_key="id")
            if attempt > 0:
                logger.info(
                    "Meilisearch add_documents: success after retries | len=%s attempts=%s",
                    len(docs),
                    attempt + 1,
                )
            else:
                logger.debug("Meilisearch add_documents: ok | len=%s", len(docs))
            return True
        except Exception as e:
            last_err = e
            if attempt < _REINDEX_ADD_RETRIES - 1 and _transient_meilisearch_error(e):
                wait_s = min(30.0, 2.0**attempt)
                logger.warning(
                    "Meilisearch add_documents: transient error (will retry) | len=%s attempt=%s/%s "
                    "wait_s=%.1f err_type=%s err=%s",
                    len(docs),
                    attempt + 1,
                    _REINDEX_ADD_RETRIES,
                    wait_s,
                    type(e).__name__,
                    e,
                )
                time.sleep(wait_s)
                continue
            logger.exception(
                "Meilisearch add_documents: non-retry or final failure | len=%s attempt=%s err_type=%s",
                len(docs),
                attempt + 1,
                type(e).__name__,
            )
            return False
    if last_err:
        logger.exception("Meilisearch add_documents exhausted retries: %s", str(last_err))
    return False


def _batches(queryset, batch_size: int, ids: typing.Optional[typing.List[int]] = None):
    """
    Yields lists of model instances in batches of ``batch_size``. Default: cursor-based
    pagination by id (``queryset.filter(id__gt=last_id)``) — fine for a plain indexed range
    scan. Pass ``ids`` (a pre-materialized, already-deduped list of every id the caller wants)
    to instead chunk that list directly and fetch each chunk via ``queryset.filter(id__in=chunk)``.

    Use ``ids`` whenever ``queryset`` involves a JOIN+DISTINCT (or anything else expensive to
    re-derive) that doesn't compose with keyset pagination: DISTINCT can't "resume where it
    left off" the way a plain indexed range scan can, so re-running it on every single page
    gets more expensive as the underlying tables grow. See reindex_master_parts_with_fitment
    for the motivating case and the EXPLAIN numbers behind this.
    """
    if ids is not None:
        for i in range(0, len(ids), batch_size):
            chunk = ids[i : i + batch_size]
            batch = list(queryset.filter(id__in=chunk).order_by("id"))
            if batch:
                yield batch
        return
    last_id = 0
    while True:
        batch = list(queryset.filter(id__gt=last_id).order_by("id")[:batch_size])
        if not batch:
            return
        last_id = batch[-1].id
        yield batch


def add_documents_in_batches(
    queryset,
    batch_size: int = 10000,
    max_upload_workers: int = 1,
    target_index_name: str = INDEX_NAME,
    ids: typing.Optional[typing.List[int]] = None,
) -> typing.Tuple[int, int]:
    """
    Index all parts from a MasterPart queryset in batches (cursor-based by id by default — see
    ``ids`` to batch over a pre-materialized id list instead).

    When ``max_upload_workers`` > 1:
    - with ``ids=None`` (cursor pagination), only the *upload* is parallelized — each page's
      starting point depends on the previous page's max id, so pages must be fetched in order
      on a single thread; workers just serialize and POST.
    - with ``ids`` given, each worker runs the entire per-batch pipeline (fetch, category/
      fitment lookups, build, upload) independently on its own DB connection — see
      _add_documents_parallel_by_ids. A pre-materialized id list has no ordering dependency
      between chunks, so the DB work (usually the actual bottleneck, not the upload) overlaps
      across workers too instead of serializing on one thread.

    Pass ``target_index_name`` to write into a staging index (used by zero-downtime reindex).
    Returns (total_indexed, total_failed).
    """
    if not is_configured():
        return 0, 0

    # Ensure brand is loaded (MasterPart.brand -> Brands).
    # Category data is fetched per-batch via _bulk_category_map_for_ids — no prefetch_related needed.
    from src.models import MasterPart

    if queryset.model == MasterPart:
        queryset = queryset.select_related("brand")

    if max_upload_workers <= 1:
        total_ok = 0
        total_fail = 0
        batch_num = 0
        loop_t0 = time.monotonic()
        last_progress_t = loop_t0

        logger.info(
            "Meilisearch bulk index: started | index=%s batch_size=%s workers=1",
            target_index_name,
            batch_size,
        )

        for batch in _batches(queryset, batch_size, ids=ids):
            batch_num += 1
            id_first, id_last = batch[0].id, batch[-1].id
            batch_t0 = time.monotonic()
            cat_map = _bulk_category_map_for_ids([p.id for p in batch])
            fitment_map = _bulk_fitment_keys_map_for_ids([p.id for p in batch])
            distributors_map = _bulk_distributors_map_for_ids([p.id for p in batch])
            image_fallback_map = _bulk_image_fallback_map_for_ids([p.id for p in batch])
            docs = _build_docs_for_batch(batch, cat_map, fitment_map, distributors_map, image_fallback_map)
            ok = _upload_raw_docs(docs, index_name=target_index_name)
            batch_dt = time.monotonic() - batch_t0
            if ok:
                total_ok += len(batch)
            else:
                total_fail += len(batch)
            dps = len(batch) / batch_dt if batch_dt > 0 else 0.0
            logger.info(
                "Meilisearch bulk index: batch | num=%s id_range=%s..%s size=%s ok=%s "
                "batch_s=%.3f dps=%.0f total_ok=%s total_fail=%s",
                batch_num,
                id_first,
                id_last,
                len(batch),
                ok,
                batch_dt,
                dps,
                total_ok,
                total_fail,
            )
            now = time.monotonic()
            if now - last_progress_t >= 60.0:
                elapsed = now - loop_t0
                rate = total_ok / elapsed if elapsed > 0 else 0.0
                logger.info(
                    "Meilisearch bulk index: heartbeat | elapsed_s=%.0f total_ok=%s total_fail=%s " "overall_dps=%.0f",
                    elapsed,
                    total_ok,
                    total_fail,
                    rate,
                )
                last_progress_t = now

        elapsed = time.monotonic() - loop_t0
        rate = total_ok / elapsed if elapsed > 0 else 0.0
        logger.info(
            "Meilisearch bulk index: finished | batches=%s total_ok=%s total_fail=%s elapsed_s=%.1f "
            "overall_dps=%.0f",
            batch_num,
            total_ok,
            total_fail,
            elapsed,
            rate,
        )
        return total_ok, total_fail

    if ids is not None:
        return _add_documents_parallel_by_ids(queryset, ids, batch_size, max_upload_workers, target_index_name)

    total_ok = 0
    total_fail = 0
    max_in_flight = max(2, max_upload_workers * 2)
    in_flight = []
    batch_index = 0
    par_t0 = time.monotonic()
    last_par_heartbeat = par_t0

    logger.info(
        "Meilisearch bulk index: started (parallel) | index=%s batch_size=%s max_upload_workers=%s " "max_in_flight=%s",
        target_index_name,
        batch_size,
        max_upload_workers,
        max_in_flight,
    )

    with ThreadPoolExecutor(max_workers=max_upload_workers) as executor:
        for batch in _batches(queryset, batch_size, ids=ids):
            batch_index += 1
            id_first, id_last = batch[0].id, batch[-1].id
            # Build docs in the main thread (DB queries) so workers only handle HTTP.
            cat_map = _bulk_category_map_for_ids([p.id for p in batch])
            fitment_map = _bulk_fitment_keys_map_for_ids([p.id for p in batch])
            distributors_map = _bulk_distributors_map_for_ids([p.id for p in batch])
            image_fallback_map = _bulk_image_fallback_map_for_ids([p.id for p in batch])
            docs = _build_docs_for_batch(batch, cat_map, fitment_map, distributors_map, image_fallback_map)
            in_flight.append(
                executor.submit(_upload_docs_with_retries, docs, target_index_name, batch_index, id_first, id_last)
            )
            while len(in_flight) >= max_in_flight:
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    in_flight.remove(fut)
                    ok, fail = fut.result()
                    total_ok += ok
                    total_fail += fail
                    now = time.monotonic()
                    if now - last_par_heartbeat >= 60.0:
                        elapsed = now - par_t0
                        rate = total_ok / elapsed if elapsed > 0 else 0.0
                        logger.info(
                            "Meilisearch bulk index: heartbeat (parallel) | elapsed_s=%.0f total_ok=%s "
                            "total_fail=%s overall_dps=%.0f in_flight=%s",
                            elapsed,
                            total_ok,
                            total_fail,
                            rate,
                            len(in_flight),
                        )
                        last_par_heartbeat = now

        for fut in in_flight:
            ok, fail = fut.result()
            total_ok += ok
            total_fail += fail

    par_elapsed = time.monotonic() - par_t0
    par_rate = total_ok / par_elapsed if par_elapsed > 0 else 0.0
    logger.info(
        "Meilisearch bulk index: finished (parallel) | batches_submitted=%s total_ok=%s total_fail=%s "
        "elapsed_s=%.1f overall_dps=%.0f",
        batch_index,
        total_ok,
        total_fail,
        par_elapsed,
        par_rate,
    )
    return total_ok, total_fail


def _upload_one_chunk_with_retries(
    docs: typing.List[typing.Dict],
    target_index_name: str,
    batch_label: str,
    id_first: int,
    id_last: int,
) -> typing.Tuple[int, int]:
    """Single add_documents call with retries -- one already-size-checked chunk. See
    _upload_docs_with_retries for the size-splitting wrapper that calls this."""
    if not docs:
        return 0, 0
    last_err: typing.Optional[BaseException] = None
    upload_t0 = time.monotonic()
    for attempt in range(_REINDEX_ADD_RETRIES):
        try:
            client = _get_client()
            index = client.index(target_index_name)
            index.add_documents(docs, primary_key="id")
            upload_dt = time.monotonic() - upload_t0
            dps = len(docs) / upload_dt if upload_dt > 0 else 0.0
            if attempt > 0:
                logger.info(
                    "Meilisearch parallel batch: success after retries | batch=%s id_range=%s..%s "
                    "size=%s attempts=%s batch_s=%.3f dps=%.0f",
                    batch_label,
                    id_first,
                    id_last,
                    len(docs),
                    attempt + 1,
                    upload_dt,
                    dps,
                )
            else:
                logger.info(
                    "Meilisearch parallel batch: ok | batch=%s id_range=%s..%s size=%s batch_s=%.3f dps=%.0f",
                    batch_label,
                    id_first,
                    id_last,
                    len(docs),
                    upload_dt,
                    dps,
                )
            return len(docs), 0
        except Exception as e:
            last_err = e
            if attempt < _REINDEX_ADD_RETRIES - 1 and _transient_meilisearch_error(e):
                wait_s = min(30.0, 2.0**attempt)
                logger.warning(
                    "Meilisearch parallel batch: transient (will retry) | batch=%s id_range=%s..%s "
                    "size=%s attempt=%s/%s wait_s=%.1f err_type=%s err=%s",
                    batch_label,
                    id_first,
                    id_last,
                    len(docs),
                    attempt + 1,
                    _REINDEX_ADD_RETRIES,
                    wait_s,
                    type(e).__name__,
                    e,
                )
                time.sleep(wait_s)
                continue
            logger.exception(
                "Meilisearch parallel batch: failed | batch=%s id_range=%s..%s size=%s err_type=%s",
                batch_label,
                id_first,
                id_last,
                len(docs),
                type(e).__name__,
            )
            return 0, len(docs)
    if last_err:
        logger.exception(
            "Meilisearch parallel batch: exhausted retries | batch=%s id_range=%s..%s err=%s",
            batch_label,
            id_first,
            id_last,
            last_err,
        )
    return 0, len(docs)


def _upload_docs_with_retries(
    docs: typing.List[typing.Dict],
    target_index_name: str,
    batch_index: int,
    id_first: int,
    id_last: int,
) -> typing.Tuple[int, int]:
    """Upload pre-built doc dicts to Meilisearch, retrying transient errors. Standalone (not a
    closure) so both the cursor-based parallel path (upload-only workers) and the id-list
    parallel path (fetch+build+upload workers, see _add_documents_parallel_by_ids) can share it.

    Splits into byte-sized sub-chunks first (see _split_docs_by_bytes) -- a handful of
    near-universal-fit parts with huge fitment_keys arrays can otherwise inflate one "batch" of
    otherwise-ordinary documents into a multi-MB request that reliably times out regardless of
    how long the client-side timeout is (confirmed live: the same id range failed every night for
    5+ days even at a 30-minute timeout).
    """
    if not docs:
        return 0, 0
    chunks = _split_docs_by_bytes(docs)
    if len(chunks) == 1:
        return _upload_one_chunk_with_retries(docs, target_index_name, str(batch_index), id_first, id_last)

    logger.info(
        "Meilisearch parallel batch: split oversized batch | batch=%s id_range=%s..%s total_docs=%s "
        "total_bytes=%s chunks=%s",
        batch_index,
        id_first,
        id_last,
        len(docs),
        _estimate_docs_bytes(docs),
        len(chunks),
    )
    total_ok = 0
    total_fail = 0
    for i, chunk in enumerate(chunks, start=1):
        chunk_label = "{}.{}/{}".format(batch_index, i, len(chunks))
        ok, fail = _upload_one_chunk_with_retries(
            chunk,
            target_index_name,
            chunk_label,
            chunk[0]["id"],
            chunk[-1]["id"],
        )
        total_ok += ok
        total_fail += fail
    return total_ok, total_fail


def _add_documents_parallel_by_ids(
    queryset,
    ids: typing.List[int],
    batch_size: int,
    max_upload_workers: int,
    target_index_name: str,
) -> typing.Tuple[int, int]:
    """
    Like the cursor-based parallel path in add_documents_in_batches, but each worker runs the
    FULL per-batch pipeline (fetch MasterParts for this chunk's ids, fetch category/fitment
    maps, build docs, upload) on its own DB connection - not just the upload.

    The cursor-based path only parallelizes the upload because each page's starting point
    depends on the previous page's max id, so pages can't be fetched out of order. A
    pre-materialized id list has no such dependency - any chunk can be fetched independently -
    so here the DB work (the actual bottleneck: the fitment lookup pulls from a table that can
    have well over a hundred rows per part) overlaps across workers too, instead of every
    batch's fetch serializing on a single thread while workers mostly wait for input.

    Each worker must close its own DB connection when done: Django hands each thread its own
    connection automatically, and an unclosed one leaks for the life of the thread pool.
    """

    def _process_chunk(chunk: typing.List[int], batch_index: int) -> typing.Tuple[int, int]:
        try:
            batch = list(queryset.filter(id__in=chunk).order_by("id"))
            if not batch:
                return 0, 0
            id_first, id_last = batch[0].id, batch[-1].id
            cat_map = _bulk_category_map_for_ids([p.id for p in batch])
            fitment_map = _bulk_fitment_keys_map_for_ids([p.id for p in batch])
            distributors_map = _bulk_distributors_map_for_ids([p.id for p in batch])
            image_fallback_map = _bulk_image_fallback_map_for_ids([p.id for p in batch])
            docs = _build_docs_for_batch(batch, cat_map, fitment_map, distributors_map, image_fallback_map)
        finally:
            connection.close()
        return _upload_docs_with_retries(docs, target_index_name, batch_index, id_first, id_last)

    total_ok = 0
    total_fail = 0
    max_in_flight = max(2, max_upload_workers * 2)
    in_flight = []
    batch_index = 0
    par_t0 = time.monotonic()
    last_par_heartbeat = par_t0
    chunks = [ids[i : i + batch_size] for i in range(0, len(ids), batch_size)]

    logger.info(
        "Meilisearch bulk index: started (parallel, db-side) | index=%s batch_size=%s "
        "max_upload_workers=%s max_in_flight=%s total_ids=%s chunks=%s",
        target_index_name,
        batch_size,
        max_upload_workers,
        max_in_flight,
        len(ids),
        len(chunks),
    )

    with ThreadPoolExecutor(max_workers=max_upload_workers) as executor:
        for chunk in chunks:
            batch_index += 1
            in_flight.append(executor.submit(_process_chunk, chunk, batch_index))
            while len(in_flight) >= max_in_flight:
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    in_flight.remove(fut)
                    ok, fail = fut.result()
                    total_ok += ok
                    total_fail += fail
                    now = time.monotonic()
                    if now - last_par_heartbeat >= 60.0:
                        elapsed = now - par_t0
                        rate = total_ok / elapsed if elapsed > 0 else 0.0
                        logger.info(
                            "Meilisearch bulk index: heartbeat (parallel, db-side) | elapsed_s=%.0f "
                            "total_ok=%s total_fail=%s overall_dps=%.0f in_flight=%s",
                            elapsed,
                            total_ok,
                            total_fail,
                            rate,
                            len(in_flight),
                        )
                        last_par_heartbeat = now

        for fut in in_flight:
            ok, fail = fut.result()
            total_ok += ok
            total_fail += fail

    par_elapsed = time.monotonic() - par_t0
    par_rate = total_ok / par_elapsed if par_elapsed > 0 else 0.0
    logger.info(
        "Meilisearch bulk index: finished (parallel, db-side) | batches_submitted=%s total_ok=%s "
        "total_fail=%s elapsed_s=%.1f overall_dps=%.0f",
        batch_index,
        total_ok,
        total_fail,
        par_elapsed,
        par_rate,
    )
    return total_ok, total_fail


def reindex_master_parts_with_fitment(
    batch_size: int = REINDEX_DEFAULT_BATCH_SIZE,
    max_upload_workers: int = REINDEX_DEFAULT_UPLOAD_WORKERS,
) -> typing.Tuple[int, int]:
    """
    Re-index only the MasterPart rows that have at least one MasterPartFitment row, instead of
    the whole ~2.9M-row catalog. Useful right after adding fitment_keys to the index (only a
    small fraction of parts have any fitment data) or after a fitment sync (ASAP/Rough Country)
    when you want updated fitment_keys live before the nightly full index_parts_meilisearch cron
    runs. Writes directly into the live index (add_documents replaces existing docs by id) -
    no delete_all_documents, no staging swap, since every other document is untouched.

    The distinct MasterPart ids with fitment data are computed once, from the fitment table's
    own (much cheaper, index-only) side, rather than via the equivalent
    ``MasterPart.objects.filter(fitments__isnull=False).distinct()`` re-run on every batch:
    DISTINCT across an 18M+-row JOIN doesn't compose with keyset (id__gt) pagination the way a
    plain indexed range scan does, so that version got more expensive on every single page as
    the fitment table grew — confirmed via EXPLAIN: ~2.7M cost per page for the JOIN+DISTINCT
    version (paid ~once per batch) vs. ~300K paid once, total, for this.

    Returns (total_indexed, total_failed). No-op (0, 0) if Meilisearch is not configured.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured; skipping fitment-only reindex.")
        return 0, 0

    from src.models import MasterPart, MasterPartFitment

    fitment_part_ids = list(MasterPartFitment.objects.order_by().values_list("master_part_id", flat=True).distinct())
    logger.info(
        "Meilisearch fitment-only reindex: %s MasterPart(s) with fitment data (of the full catalog).",
        len(fitment_part_ids),
    )
    if not fitment_part_ids:
        return 0, 0

    queryset = MasterPart.objects.select_related("brand")
    return add_documents_in_batches(
        queryset, batch_size=batch_size, max_upload_workers=max_upload_workers, ids=fitment_part_ids
    )


def reindex_vehicles_index(batch_size: int = 5000) -> typing.Tuple[int, int]:
    """
    Rebuild the small ``vehicles`` reference index from MasterPartFitment: query distinct
    (year_start, year_end, make, model, submodel, drive_type, engine) combos, expand each range
    into individual years, dedupe, and replace the index wholesale (delete + upload). Cheap
    enough (tens of thousands of docs at most, vs. millions in the parts index) that a brief
    empty window during rebuild isn't worth zero-downtime staging/swap complexity.
    Returns (total_indexed, total_failed). No-op (0, 0) if Meilisearch is not configured.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured; skipping vehicles reindex.")
        return 0, 0

    from src.models import MasterPartFitment

    if not setup_vehicles_index():
        logger.error("Meilisearch setup_vehicles_index failed; skipping vehicles reindex.")
        return 0, 0

    if not delete_all_documents(index_name=INDEX_NAME_VEHICLES):
        logger.error("Meilisearch delete_all_documents (vehicles) failed; skipping vehicles reindex.")
        return 0, 0

    t0 = time.monotonic()
    combos = list(
        MasterPartFitment.objects.values(
            "year_start",
            "year_end",
            "make",
            "model",
            "submodel",
            "drive_type",
            "engine",
        ).distinct()
    )

    docs_by_id: typing.Dict[str, typing.Dict] = {}
    for row in combos:
        for year in range(row["year_start"], row["year_end"] + 1):
            # Meilisearch document ids must be alphanumeric/hyphen/underscore only - vehicle
            # make/model/submodel values routinely contain spaces, slashes, etc. (e.g. "TRX520FA6
            # FourTrax Foreman Rubicon Auto DCT EPS"), so hash the natural composite key instead
            # of using it directly as the id. year/make/model/etc. stay as separate filterable
            # fields below, which is all the FE's facet queries actually need.
            natural_key = "{}|{}|{}|{}|{}|{}".format(
                year,
                row["make"],
                row["model"],
                row["submodel"],
                row["drive_type"],
                row["engine"],
            )
            doc_id = hashlib.sha1(natural_key.encode("utf-8")).hexdigest()
            if doc_id not in docs_by_id:
                docs_by_id[doc_id] = {
                    "id": doc_id,
                    "year": year,
                    "make": row["make"],
                    "model": row["model"],
                    "submodel": row["submodel"],
                    "drive_type": row["drive_type"],
                    "engine": row["engine"],
                }
    docs = list(docs_by_id.values())
    logger.info(
        "Meilisearch vehicles reindex: expanded %s distinct fitment combos into %s vehicle documents in %.1fs",
        len(combos),
        len(docs),
        time.monotonic() - t0,
    )

    total_ok = 0
    total_fail = 0
    for i in range(0, len(docs), batch_size):
        chunk = docs[i : i + batch_size]
        # wait_for_completion=True: small index, worth the wait to catch real failures instead
        # of just an "enqueued OK" false positive (exactly what went wrong before this fix).
        ok = _upload_raw_docs(chunk, index_name=INDEX_NAME_VEHICLES, wait_for_completion=True)
        if ok:
            total_ok += len(chunk)
        else:
            total_fail += len(chunk)

    try:
        actual_count = _get_client().index(INDEX_NAME_VEHICLES).get_stats().number_of_documents
        logger.info("Meilisearch vehicles reindex: index now reports %s documents (sanity check).", actual_count)
        if actual_count != total_ok:
            logger.error(
                "Meilisearch vehicles reindex: MISMATCH - uploaded %s ok but index reports %s documents.",
                total_ok,
                actual_count,
            )
    except Exception:
        logger.exception("Meilisearch vehicles reindex: failed to fetch index stats for sanity check.")

    logger.info(
        "Meilisearch vehicles reindex: done | indexed=%s failed=%s total_elapsed_s=%.1f",
        total_ok,
        total_fail,
        time.monotonic() - t0,
    )
    return total_ok, total_fail


def reindex_all_master_parts(
    batch_size: int = REINDEX_DEFAULT_BATCH_SIZE,
    max_upload_workers: int = REINDEX_DEFAULT_UPLOAD_WORKERS,
) -> typing.Tuple[int, int]:
    """
    Configure index, delete all documents, then bulk-index every ``MasterPart``.
    Uses parallel HTTP uploads when ``max_upload_workers`` > 1.
    Returns (total_indexed, total_failed). No-op (0, 0) if Meilisearch is not configured.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured; skipping reindex.")
        return 0, 0

    from src.models import MasterPart

    total_parts = MasterPart.objects.count()
    host = getattr(settings, "MEILISEARCH_HOST", "")
    http_timeout = getattr(settings, "MEILISEARCH_HTTP_TIMEOUT", 600)
    pipeline_t0 = time.monotonic()
    logger.info(
        "Meilisearch reindex: pipeline start | index=%s host=%s total_master_parts=%s "
        "batch_size=%s max_upload_workers=%s http_timeout_s=%s",
        INDEX_NAME,
        host,
        total_parts,
        batch_size,
        max_upload_workers,
        http_timeout,
    )

    t_setup = time.monotonic()
    if not setup_index():
        logger.error("Meilisearch setup_index failed; skipping reindex.")
        return 0, 0
    logger.info("Meilisearch reindex: setup_index ok in %.2fs", time.monotonic() - t_setup)

    t_delete = time.monotonic()
    if not delete_all_documents():
        logger.error("Meilisearch delete_all_documents failed; skipping indexing.")
        return 0, 0
    logger.info("Meilisearch reindex: delete_all_documents ok in %.2fs", time.monotonic() - t_delete)

    queryset = MasterPart.objects.select_related("brand").order_by("id")
    t_index = time.monotonic()
    ok, fail = add_documents_in_batches(
        queryset,
        batch_size=batch_size,
        max_upload_workers=max_upload_workers,
    )
    index_elapsed = time.monotonic() - t_index
    total_elapsed = time.monotonic() - pipeline_t0
    logger.info(
        "Meilisearch reindex: pipeline done | indexed=%s failed=%s index_phase_s=%.1f total_elapsed_s=%.1f",
        ok,
        fail,
        index_elapsed,
        total_elapsed,
    )
    return ok, fail


def reindex_all_master_parts_zero_downtime(
    batch_size: int = REINDEX_DEFAULT_BATCH_SIZE,
    max_upload_workers: int = REINDEX_DEFAULT_UPLOAD_WORKERS,
) -> typing.Tuple[int, int]:
    """
    Zero-downtime full reindex using Meilisearch ``swap_indexes``.

    Flow:
      1. Create / configure a staging index (``<INDEX_NAME>_staging``).
      2. Index every ``MasterPart`` into the staging index.
      3. Atomically swap ``<INDEX_NAME>`` ↔ ``<INDEX_NAME>_staging``:
         users continue to query the live index throughout.
      4. Delete the staging index (which now holds the previous/stale documents).

    Falls back to ``reindex_all_master_parts`` (delete-then-reindex) if
    Meilisearch is not configured or ``swap_indexes`` is unavailable.
    Returns (total_indexed, total_failed). No-op (0, 0) if not configured.
    """
    if not is_configured():
        logger.warning("Meilisearch not configured; skipping zero-downtime reindex.")
        return 0, 0

    staging_name = "{}_staging".format(INDEX_NAME)
    from src.models import MasterPart

    total_parts = MasterPart.objects.count()
    host = getattr(settings, "MEILISEARCH_HOST", "")
    pipeline_t0 = time.monotonic()
    logger.info(
        "Meilisearch zero-downtime reindex: start | live=%s staging=%s host=%s total_master_parts=%s "
        "batch_size=%s max_upload_workers=%s",
        INDEX_NAME,
        staging_name,
        host,
        total_parts,
        batch_size,
        max_upload_workers,
    )

    try:
        client = _get_client()

        # --- Step 1: create / configure staging index ---
        try:
            client.create_index(staging_name, {"primaryKey": "id"})
            logger.info("Meilisearch zero-downtime reindex: created staging index '%s'", staging_name)
        except Exception as create_exc:
            # Index may already exist from a previous failed run — that's OK.
            logger.info(
                "Meilisearch zero-downtime reindex: staging index '%s' already exists or create failed "
                "(will configure + overwrite): %s",
                staging_name,
                create_exc,
            )

        staging = client.index(staging_name)
        staging.update_searchable_attributes(SEARCHABLE_ATTRIBUTES)
        staging.update_filterable_attributes(FILTERABLE_ATTRIBUTES)
        staging.update_sortable_attributes(SORTABLE_ATTRIBUTES)
        # setup_index() applies this to a manually-configured index, but the staging index
        # created fresh here never went through that path -- every nightly swap silently reset
        # the live index back to Meilisearch's default maxValuesPerFacet (100), truncating the
        # brand_name facet distribution to the first 100 of ~3,824 brands (alphabetically) even
        # though every brand's parts were always fully indexed and searchable.
        staging.update_faceting_settings({"maxValuesPerFacet": PARTS_MAX_VALUES_PER_FACET})
        # Same reset-every-swap risk as maxValuesPerFacet above, but for pagination.maxTotalHits
        # -- Meilisearch's default (1000) silently makes any offset+limit beyond the first 1000
        # matches (e.g. paginating the full ~4,200-brand list) return nothing past that point.
        staging.update_pagination_settings({"maxTotalHits": PARTS_MAX_TOTAL_HITS})
        # And again for typo tolerance: a fresh index allows typos on every attribute, which
        # would make every part-number search approximate the moment this index went live.
        staging.update_typo_tolerance({"disableOnAttributes": TYPO_DISABLED_ATTRIBUTES})
        logger.info(
            "Meilisearch zero-downtime reindex: staging index configured " "(searchable=%s, typoDisabled=%s)",
            SEARCHABLE_ATTRIBUTES,
            TYPO_DISABLED_ATTRIBUTES,
        )

        # --- Step 2: delete any stale docs in staging (from previous failed run) ---
        try:
            del_task = staging.delete_all_documents()
            client.wait_for_task(del_task.task_uid, timeout_in_ms=300_000)
            logger.info("Meilisearch zero-downtime reindex: staging cleared")
        except Exception as del_exc:
            logger.info("Meilisearch zero-downtime reindex: staging clear failed (may be empty): %s", del_exc)

        # --- Step 3: index all parts into staging ---
        queryset = MasterPart.objects.select_related("brand").order_by("id")
        t_index = time.monotonic()
        ok, fail = add_documents_in_batches(
            queryset,
            batch_size=batch_size,
            max_upload_workers=max_upload_workers,
            target_index_name=staging_name,
        )
        index_elapsed = time.monotonic() - t_index
        logger.info(
            "Meilisearch zero-downtime reindex: staging indexed | ok=%s fail=%s elapsed_s=%.1f",
            ok,
            fail,
            index_elapsed,
        )

        if fail > 0:
            logger.error(
                "Meilisearch zero-downtime reindex: %s documents failed to index; aborting swap "
                "to preserve live index integrity",
                fail,
            )
            return ok, fail

        # --- Step 4: atomic swap ---
        # timeout_in_ms is how long we wait to CONFIRM the swap, not how long the swap itself
        # takes (that's an instant metadata rename) -- but Meilisearch's task queue can still be
        # settling other work right after a ~90-minute, ~3M-document upload finishes, so the
        # confirmation itself can take longer than a minute. Confirmed live 2 nights running: the
        # swap actually completed successfully well under this window both times, but the old
        # 60_000 (1 min) timeout was too short to observe it, so the job logged a false error and
        # skipped its own cleanup (Step 5) despite the swap having genuinely gone through.
        # swap_indexes needs both indexes to exist. On a fresh Meilisearch (a new environment) the live index
        # does not exist yet: create it empty so the swap can go through (found on staging 2026-11-23, where the
        # failed swap was logged as done and the only copy of the data was then deleted in Step 5).
        try:
            client.get_index(INDEX_NAME)
        except Exception:
            create_live = client.create_index(INDEX_NAME, {"primaryKey": "id"})
            client.wait_for_task(create_live.task_uid, timeout_in_ms=120_000)
            logger.info("Meilisearch zero-downtime reindex: live index '%s' did not exist; created it", INDEX_NAME)
        swap_task = client.swap_indexes([{"indexes": [INDEX_NAME, staging_name]}])
        swap_result = client.wait_for_task(swap_task.task_uid, timeout_in_ms=1_200_000)
        if getattr(swap_result, "status", "succeeded") != "succeeded":
            raise RuntimeError(f"swap_indexes task {swap_task.task_uid} {swap_result.status}: {swap_result.error}")
        logger.info(
            "Meilisearch zero-downtime reindex: swap_indexes done | %s now live, %s has old data",
            INDEX_NAME,
            staging_name,
        )

        # --- Step 5: delete staging (now holds the old/stale data) ---
        try:
            del_task2 = client.delete_index(staging_name)
            client.wait_for_task(del_task2.task_uid, timeout_in_ms=120_000)
            logger.info("Meilisearch zero-downtime reindex: staging index deleted")
        except Exception as cleanup_exc:
            logger.warning("Meilisearch zero-downtime reindex: staging cleanup failed (non-fatal): %s", cleanup_exc)

        total_elapsed = time.monotonic() - pipeline_t0
        logger.info(
            "Meilisearch zero-downtime reindex: pipeline done | indexed=%s failed=%s total_elapsed_s=%.1f",
            ok,
            fail,
            total_elapsed,
        )
        return ok, fail

    except Exception as e:
        logger.exception("Meilisearch zero-downtime reindex: unexpected error: %s", e)
        # A failure here (e.g. the DB connection dying mid-upload, confirmed live: the shared
        # disk filling up broke Postgres, which broke this loop's own DB queries) can leave
        # staging partially filled with a near-full duplicate of the live index -- tens of GB
        # that would otherwise just sit there wasting disk until the next run's Step 2 clears it,
        # or until someone notices and deletes it by hand (which is what caused two consecutive
        # nightly Postgres outages: nothing freed that space until manual intervention hours
        # later). Best-effort delete it now instead. Re-fetches its own client rather than
        # reusing the try block's `client` local, since that name may not be bound yet if
        # _get_client() itself is what failed.
        try:
            cleanup_client = _get_client()
            del_task = cleanup_client.delete_index(staging_name)
            cleanup_client.wait_for_task(del_task.task_uid, timeout_in_ms=120_000)
            logger.info("Meilisearch zero-downtime reindex: staging index deleted after failure")
        except Exception as cleanup_exc:
            logger.warning(
                "Meilisearch zero-downtime reindex: staging cleanup after failure also failed "
                "(non-fatal, next run's Step 2 will still clear it): %s",
                cleanup_exc,
            )
        return 0, 0


def delete_document(part_id: int) -> bool:
    """Remove a part from the index by id."""
    if not is_configured():
        return False

    try:
        client = _get_client()
        index = client.index(INDEX_NAME)
        index.delete_document(part_id)
        return True
    except Exception as e:
        logger.exception("Meilisearch delete_document failed: %s", str(e))
        return False


def delete_all_documents(index_name: str = INDEX_NAME) -> bool:
    """
    Clear all documents from the given index (defaults to the parts index) and wait for the
    async task to complete. Meilisearch delete_all_documents() is asynchronous — without
    waiting, new documents can be indexed into the index while the delete is still in progress.
    """
    if not is_configured():
        return False

    try:
        client = _get_client()
        index = client.index(index_name)
        task = index.delete_all_documents()
        logger.info(
            "Meilisearch: delete_all_documents enqueued | index=%s task_uid=%s; waiting for completion…",
            index_name,
            task.task_uid,
        )
        client.wait_for_task(task.task_uid, timeout_in_ms=300_000)
        logger.info("Meilisearch: all documents deleted from '%s'", index_name)
        return True
    except Exception as e:
        logger.exception("Meilisearch delete_all_documents failed: %s", str(e))
        return False
