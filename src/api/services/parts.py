"""
API services for parts search and detail.
"""
import dataclasses
import decimal
import logging
import re
import typing
from urllib.parse import quote

from django.db.models import Prefetch

from src import constants as src_constants
from src import enums as src_enums
from src import models as src_models
from src.api.services import billing as billing_services
from src.api.services import direct_brands as direct_brands_services
from src.api.services import spaces as spaces_services
from src.domain import tire_spec_display, wheel_spec_display
from src.integrations import credentials as credentials_helper
from src.integrations.live_inventory import exceptions as live_inventory_exceptions
from src.integrations.live_inventory import registry as live_inventory_registry
from src.integrations.orders import registry as order_registry
from src.search import meilisearch_client as meilisearch_client

logger = logging.getLogger(__name__)


class PartsServiceError(Exception):
    """Raised for any client-correctable error (not connected, not supported, not found)."""

    def __init__(self, message: str, status: int = 400, error_code: typing.Optional[str] = None) -> None:
        Exception.__init__(self, message)
        self.message = message
        self.status = status
        # Set only for plan-limit style errors the frontend branches on (e.g. "integration_paused");
        # the view then also adds upgrade_required to the body.
        self.error_code = error_code


# Turn14 warehouse keys may be "01", "02" or "wh 01", "wh 02" - normalize to external_id
_TURN14_WH_KEY_RE = re.compile(r"^(?:wh\s+)?(\d+)$", re.IGNORECASE)


def _map_turn14_warehouse_availability(
    warehouse_availability: typing.Optional[typing.Dict],
) -> typing.Optional[typing.Dict[str, typing.Union[int, float]]]:
    """
    Map Turn14 warehouse codes (e.g. "01", "wh 01") to location names from Turn14Location.
    Returns dict with location name as key, qty as value. Unknown keys keep original.
    """
    if not warehouse_availability or not isinstance(warehouse_availability, dict):
        return warehouse_availability

    locations = {
        loc["external_id"]: loc["name"] for loc in src_models.Turn14Location.objects.all().values("external_id", "name")
    }

    result = {}
    for key, qty in warehouse_availability.items():
        if not isinstance(qty, (int, float)):
            continue
        match = _TURN14_WH_KEY_RE.match(str(key).strip())
        external_id = match.group(1) if match else str(key).strip()
        display_name = locations.get(external_id) or key
        result[display_name] = int(qty) if isinstance(qty, float) and qty == int(qty) else qty

    return result if result else None


def _atd_company_inventory(
    warehouse_availability: typing.Optional[typing.Dict],
    company_id: typing.Optional[int],
) -> typing.Tuple[typing.Optional[typing.Dict[str, typing.Union[int, float]]], typing.Optional[int]]:
    """
    Decode ATD's per-company stock out of ProviderPartInventory.warehouse_availability, which --
    unlike every other provider -- stores one entry per company_id rather than per warehouse (see
    src.integrations.services.master_parts.sync_provider_inventory_from_atd_for_company's
    docstring for why: ATD's own API ties stock to the dealer's own locationnumber, so there is no
    single distributor-wide number to show).

    Returns (display dict for this company, this company's own warehouse_total_qty override).
    (None, None) when this company has never synced ATD stock for this part -- never falls back
    to another company's numbers.
    """
    if not warehouse_availability or not isinstance(warehouse_availability, dict) or company_id is None:
        return None, None
    entry = warehouse_availability.get(str(company_id))
    if not isinstance(entry, dict):
        return None, None
    display = {
        "Local DC": entry.get("local") or 0,
        "Local + Adjacent DCs": entry.get("localplus") or 0,
        "Nationwide": entry.get("nationwide") or 0,
        "Ship-to-Home Eligible": entry.get("sthinventory") or 0,
    }
    return display, entry.get("nationwide") or 0


@dataclasses.dataclass
class _Connections:
    """The connections Parts Search reads for one request.

    ``by_provider`` is ``{provider_id: connection}`` for the company's own connections (an unflagged company),
    or for the one connection the current space uses per distributor. ``candidates`` is set only in "all"
    for a flagged company: per distributor, every distinct connection a visible space uses, with those spaces.
    """

    by_provider: typing.Dict[int, src_models.CompanyProviders]
    candidates: typing.Optional[
        typing.Dict[int, typing.List[typing.Tuple[src_models.CompanyProviders, typing.List[dict]]]]
    ]


def _resolve_connections(company_id: int, scope: typing.Optional[spaces_services.SpaceScope]) -> _Connections:
    """Unflagged (no scope or scope not enabled): the company's own connections, exactly as before. Flagged: the
    connections the current space uses (``spaces.feeds_for``), or in "all" every connection a visible space uses."""
    active_provider = src_enums.BrandProviderStatus.ACTIVE.value
    if scope is None or not scope.enabled:
        own = src_models.CompanyProviders.objects.filter(company_id=company_id, provider__status=active_provider)
        return _Connections({cp.provider_id: cp for cp in own.select_related("provider")}, None)

    current = scope.current_space_id
    space_ids = [current] if current is not None else list(scope.list_space_ids)
    used: typing.Dict[int, typing.Dict[int, typing.List[int]]] = {}
    for space_id in space_ids:
        for provider_id, cp in spaces_services.feeds_for(space_id).items():
            used.setdefault(provider_id, {}).setdefault(cp.id, []).append(space_id)
    connection_ids = {cp_id for per_provider in used.values() for cp_id in per_provider}
    loaded = {
        cp.id: cp
        for cp in src_models.CompanyProviders.objects.filter(
            id__in=connection_ids, provider__status=active_provider
        ).select_related("provider")
    }
    if current is not None:
        return _Connections({cp.provider_id: cp for cp in loaded.values()}, None)

    # A feed tenant's connection is owned by the tenant's space; the real company's by the main space.
    owner_by_company = {scope.company_id: scope.main_space_id}
    owner_by_company.update(
        src_models.Space.objects.filter(company_id=scope.company_id, feed_company__isnull=False).values_list(
            "feed_company_id", "id"
        )
    )
    candidates: typing.Dict[int, typing.List[typing.Tuple[src_models.CompanyProviders, typing.List[dict]]]] = {}
    for provider_id, per_provider in used.items():
        for cp_id, sids in per_provider.items():
            cp = loaded.get(cp_id)
            if cp is None:
                continue
            owner = owner_by_company.get(cp.company_id)
            ordered = sorted(sids, key=lambda sid: (sid != owner, scope.space_names.get(sid, "").lower(), sid))
            candidates.setdefault(provider_id, []).append(
                (cp, [{"id": sid, "name": scope.space_names.get(sid)} for sid in ordered])
            )
        candidates[provider_id].sort(key=lambda item: item[0].id)
    return _Connections({}, candidates)


def _company_provider_info(cp: src_models.CompanyProviders) -> typing.Dict[str, typing.Any]:
    return {
        "initial_sync_completed": cp.initial_sync_completed,
        "status": cp.status,
        "status_name": cp.status_name,
        "order_status": cp.order_status,
        "order_status_name": cp.order_status_name,
    }


def _feed_cost_and_stock(
    pp: src_models.ProviderPart,
    inv_obj: typing.Optional[src_models.ProviderPartInventory],
    pricing_company_id: int,
    cost_company_id: typing.Optional[int],
) -> typing.Tuple[typing.Optional[float], typing.Optional[int], typing.Optional[bool]]:
    """(cost, warehouse_total_qty, in_stock) of one feed for a provider part, as get_part_detail shows them: the
    pricing company's price row, and the stock (ATD's own entry for that company, else the shared total).
    ``cost_company_id`` is the company whose price row is read (the connection's own, or the direct-brand resolver's
    answer; None means no cost); ``pricing_company_id`` keeps deciding the stock."""
    cost = None
    for row in pp.company_pricing.all():
        if row.company_id == cost_company_id:
            cost = float(row.cost) if row.cost else None
            break
    if inv_obj is None:
        return cost, None, None
    qty = inv_obj.warehouse_total_qty
    if pp.provider is not None and pp.provider.kind_name == "ATD":
        _display, atd_total = _atd_company_inventory(inv_obj.warehouse_availability, pricing_company_id)
        if atd_total is not None:
            qty = atd_total
    return cost, qty, bool(qty)


def _feed_rank(cost: typing.Optional[float], qty: typing.Optional[int]) -> typing.Tuple:
    """Best buy first: priced before unpriced, in stock before out of stock, cheapest, then most stock (the
    ordering get_part_detail has always used for its rows)."""
    return (cost is None, not bool(qty), cost or 0, -(qty or 0))


def _pick_all_mode_connection(
    candidates: typing.List[typing.Tuple[src_models.CompanyProviders, typing.List[dict]]],
    cost_and_qty: typing.Callable[
        [src_models.CompanyProviders], typing.Tuple[typing.Optional[float], typing.Optional[int], typing.Optional[bool]]
    ],
) -> typing.Tuple[typing.List[dict], typing.Optional[src_models.CompanyProviders], typing.Optional[typing.Tuple]]:
    """In "all": the ranked ``feeds`` of one distributor row (one entry per connected, unpaused connection), the
    connection the row's own fields come from (feeds[0]'s, else a paused connection that has a feed, else None)
    and that feed's (cost, qty) for callers that need the quantity."""
    ranked = []
    paused = []
    for cp, spaces in candidates:
        if not (cp.credentials or {}).get("feed"):
            continue
        if cp.paused_at is not None:
            paused.append(cp)
            continue
        cost, qty, in_stock = cost_and_qty(cp)
        ranked.append((_feed_rank(cost, qty), cp, cost, qty, in_stock, spaces))
    ranked.sort(key=lambda item: (item[0], item[1].id))
    feeds = [
        {"company_provider_id": cp.id, "cost": cost, "in_stock": in_stock, "spaces": spaces}
        for _rank, cp, cost, _qty, in_stock, spaces in ranked
    ]
    if ranked:
        return feeds, ranked[0][1], (ranked[0][2], ranked[0][3])
    return feeds, (min(paused, key=lambda cp: cp.id) if paused else None), None


_LOG_PREFIX = "[PARTS-SERVICES]"

# Provider kind_name -> image URL (edit here to add logos)
PROVIDER_IMAGE_URLS = {
    "TURN_14": "https://api.aftermarketscout.com/uploads/t14_logo.png",
    "KEYSTONE": "https://api.aftermarketscout.com/uploads/keystone.png",
    "MEYER": "https://api.aftermarketscout.com/uploads/meyer_logo.png",
    "ATECH": "https://api.aftermarketscout.com/uploads/atech_logo.png",
    "DLG": "https://api.aftermarketscout.com/uploads/dlg_logo.png",
    "ROUGH_COUNTRY": "https://api.aftermarketscout.com/uploads/rough_country.png",
    "WHEELPROS": "https://api.aftermarketscout.com/uploads/wheel_pros_logo.png",
    "SDC": "",
}


def _get_provider_image_url(kind_name: typing.Optional[str]) -> typing.Optional[str]:
    """Get provider image URL. Returns None if not configured."""
    if not kind_name:
        return None
    url = src_constants.PROVIDER_IMAGE_URLS.get(kind_name) or src_constants.PROVIDER_IMAGE_URLS.get(kind_name.upper())
    return url if url else None


def get_parts_search(sku: str, limit: int = 50) -> typing.Dict:
    """
    Search MasterPart by part_number (case-insensitive contains).
    Returns the same part field shape as the Meilisearch index (plus provider_image_urls).
    """
    if not sku or not str(sku).strip():
        return {"data": [], "provider_image_urls": _get_all_provider_image_urls()}

    q = str(sku).strip()
    parts = (
        src_models.MasterPart.objects.filter(part_number__icontains=q)
        .select_related("brand")
        .prefetch_related(Prefetch("provider_parts", queryset=src_models.ProviderPart.objects.order_by("id")))
        .order_by("brand__name", "part_number")[:limit]
    )

    data = [meilisearch_client.master_part_to_index_shape(p) for p in parts]
    return {"data": data, "provider_image_urls": _get_all_provider_image_urls()}


def _get_all_provider_image_urls() -> typing.Dict[str, typing.Optional[str]]:
    """Return provider kind_name -> image URL map for all configured providers."""
    return {k: (v if v else None) for k, v in src_constants.PROVIDER_IMAGE_URLS.items()}


def _provider_go_to_link(
    kind_name: typing.Optional[str],
    master_part: src_models.MasterPart,
    provider_external_id: str,
    turn14_vmm_part: typing.Optional[str] = None,
) -> typing.Optional[str]:
    """
    Public web URL for this row's part on the distributor site, when we can derive it.
    Uses distributor-specific identifiers (not only MasterPart.sku, which may reflect another source).
    """
    ext = (provider_external_id or "").strip()
    if kind_name == "KEYSTONE":
        if not ext:
            return None
        return "https://wwwsc.ekeystone.com/Search/Detail?pid={}".format(quote(ext, safe=""))
    if kind_name == "TURN_14":
        slug_src = turn14_vmm_part or master_part.sku or master_part.part_number or ""
        slug = str(slug_src).strip()
        if not slug:
            return None
        return "https://www.turn14.com/search/index.php?vmmPart={}".format(quote(slug.lower(), safe=""))
    if kind_name == "MEYER":
        if not ext:
            return None
        return "https://online.meyerdistributing.com/parts/details/{}".format(quote(ext, safe=""))
    if kind_name == "DLG":
        brand_name = master_part.brand.name if master_part.brand else None
        pn = (master_part.part_number or "").strip()
        kw = src_constants.dlg_b2b_search_keywords(brand_name, pn)
        if not kw:
            return None
        return src_constants.DLG_B2B_INVENTORY_SEARCH_URL_TEMPLATE.format(keywords=quote(kw, safe=""))
    if kind_name == "ATECH":
        # ``provider_external_id`` is ``{atech_brand_id}_{part_number}``; public PDP slug is the part number only.
        slug_src = ext.split("_", 1)[1] if "_" in ext else (master_part.part_number or "")
        slug = str(slug_src).strip().lower()
        if not slug:
            return None
        return src_constants.ATECH_INVENTORY_PART_URL_TEMPLATE.format(part_slug=slug)
    if kind_name == "ROUGH_COUNTRY":
        # ``provider_external_id`` is ``{rc_brand_id}_{sku}``; public search takes the sku only.
        sku_src = ext.split("_", 1)[1] if "_" in ext else (master_part.part_number or "")
        sku_clean = str(sku_src).strip()
        if not sku_clean:
            return None
        return src_constants.ROUGH_COUNTRY_INVENTORY_SEARCH_URL_TEMPLATE.format(sku=quote(sku_clean, safe=""))
    if kind_name == "WHEELPROS":
        # ``provider_external_id`` is ``{wp_brand_id}_{part_number}``; the public PDP slug is the
        # part number itself, lowercased (e.g. "N205-770" -> dl.wheelpros.com/us_en/n205-770.html
        # -- confirmed against a real WheelProsPart row).
        pn_src = ext.split("_", 1)[1] if "_" in ext else (master_part.part_number or "")
        pn_clean = str(pn_src).strip().lower()
        if not pn_clean:
            return None
        return src_constants.WHEELPROS_INVENTORY_PART_URL_TEMPLATE.format(part_slug=quote(pn_clean, safe=""))
    if kind_name == "SB":
        # ``provider_external_id`` is ``{sb_brand_id}_{sku}``. S&B have no stable PDP slug we can
        # derive -- their product URLs are long marketing slugs ("jlt-cold-air-intake-for-2024-
        # 2025-ford-mustang-gt-5-0l-tune-required") that the dealer workbooks don't carry -- so
        # this goes to their own site search on the SKU, which resolves to the product.
        sku_src = ext.split("_", 1)[1] if "_" in ext else (master_part.part_number or "")
        sku_clean = str(sku_src).strip()
        if not sku_clean:
            return None
        return src_constants.SB_INVENTORY_SEARCH_URL_TEMPLATE.format(sku=quote(sku_clean, safe=""))
    return None


# Two tires are "the same size" to a buyer when they stand the same height on the same rim, which
# is never an exact match across notations -- a 265/70R17 stands 31.6" and the 32x11.50R17 people
# cross-shop it against stands 32.0". 3% is the industry tolerance for a size swap: inside it
# the speedometer error stays under the same 3% and the ABS/traction calibration still holds.
EQUIVALENT_DIAMETER_TOLERANCE = decimal.Decimal("0.03")


def _equivalent_sizes_count(tire_spec: "src_models.TireSpec") -> typing.Optional[int]:
    """
    How many *other* sizes we carry stand the same height on the same rim diameter.

    A count, not the list: it turns a spec into an action ("14 other sizes fit this wheel") without
    paying for the sizes themselves on every detail view. Served by the
    ``tire_specs_diameter_idx`` index on (rim_diameter_in, overall_diameter_in), so it is a range
    scan rather than a table scan.

    ``0`` is a real answer (nothing else that height on that rim); ``None`` only if the row somehow
    lacks the dimensions, which the table's own CHECK constraints already forbid.
    """
    if tire_spec.overall_diameter_in is None or tire_spec.rim_diameter_in is None:
        return None

    spread = tire_spec.overall_diameter_in * EQUIVALENT_DIAMETER_TOLERANCE
    return (
        src_models.TireSpec.objects.filter(
            rim_diameter_in=tire_spec.rim_diameter_in,
            overall_diameter_in__gte=tire_spec.overall_diameter_in - spread,
            overall_diameter_in__lte=tire_spec.overall_diameter_in + spread,
        )
        .exclude(size_display=tire_spec.size_display)
        .values("size_display")
        .distinct()
        .count()
    )


def _build_tire_specs(
    tire_spec: typing.Optional["src_models.TireSpec"],
) -> typing.Optional[typing.Dict[str, typing.Any]]:
    """
    The tire specification card for a tire part -- null for anything that is not a tire.

    Only ``product_type == "tire"`` MasterParts ever get a ``tire_specs`` row (the enrichment pass
    is scoped to them), so the row's existence is the gate; no separate product_type check is
    needed here, and a tire whose enrichment hasn't run yet correctly returns null rather than a
    card full of holes.

    Every column is handed to the display builder and it picks what ships -- that whitelist lives
    in one place (``src.domain.tire_spec_display``) so a new tire_specs column does not silently
    leak into the API the moment it is added.
    """
    if tire_spec is None:
        return None

    row = {field.attname: getattr(tire_spec, field.attname) for field in tire_spec._meta.concrete_fields}
    # attname for both FKs is ``<field>_id`` even though they store the code; the builder wants
    # each code under its own name, plus the label a UI actually renders. season_category is a
    # second axis on the same taxonomy (ALL_SEASON / SUMMER / ...), not a second tread category.
    row["tread_category"] = tire_spec.tread_category_id
    row["tread_category_label"] = tire_spec.tread_category.label if tire_spec.tread_category_id else None
    row["season_category"] = tire_spec.season_category_id
    row["season_category_label"] = tire_spec.season_category.label if tire_spec.season_category_id else None
    return tire_spec_display.build_tire_specs(row, equivalent_sizes_count=_equivalent_sizes_count(tire_spec))


def _build_wheel_specs(
    wheel_spec: typing.Optional["src_models.WheelSpec"],
) -> typing.Optional[typing.Dict[str, typing.Any]]:
    """
    The wheel specification card -- null for anything that is not a wheel.

    Mirrors ``_build_tire_specs``: only wheels get a ``wheel_specs`` row, so the row's existence is
    the gate and no separate product_type check is needed. A wheel whose enrichment has not run
    returns null rather than a card full of holes.

    Every column goes to the display builder and it decides what ships. That whitelist lives in one
    place (``src.domain.wheel_spec_display``) so a new wheel_specs column cannot leak into the API
    the moment it is added.
    """
    if wheel_spec is None:
        return None
    row = {field.attname: getattr(wheel_spec, field.attname) for field in wheel_spec._meta.concrete_fields}
    return wheel_spec_display.build_wheel_specs(row)


def _decimal_text(value: typing.Optional[decimal.Decimal]) -> typing.Optional[str]:
    return None if value is None else str(value)


def _direct_brand_content(row: src_models.DirectBrandPart) -> typing.Dict[str, typing.Any]:
    """The direct brand's own content for a part (never the master's). Carries no price: shown to every shop."""
    features = [f for f in ((line.strip() for line in (row.bullet_features or "").splitlines())) if f]
    images = (
        [row.image_url.strip()]
        if row.image_url and row.image_url.strip().lower().startswith(("http://", "https://"))
        else []
    )
    direct_brand = src_models.DirectBrand.objects.filter(provider_id=row.provider_id).first()
    return {
        "line": row.line or None,
        "category": row.category or None,
        "short_description": row.description or None,
        "description": row.long_description or None,
        "features": features,
        "images": images,
        "upc": row.upc or None,
        "msrp": _decimal_text(row.msrp),
        "weight_kg": _decimal_text(row.weight),
        "length_cm": _decimal_text(row.length),
        "width_cm": _decimal_text(row.width),
        "height_cm": _decimal_text(row.height),
        "fitment_summary": row.one_line_fitment or None,
        "shipping_policy": direct_brands_services.shipping_policy_payload(direct_brand or src_models.DirectBrand()),
    }


def _direct_brand_line_and_fitments(
    provider_parts: typing.List[src_models.ProviderPart],
) -> typing.Tuple[
    typing.Optional[str], typing.List[typing.Dict[str, typing.Any]], typing.Optional[typing.Dict[str, typing.Any]]
]:
    """
    The direct brand's product line, raw fitment rows and own content for a part, read through the direct brand's
    ProviderPart (its external id is the SKU). ``provider_parts`` already omits no-price and dropped rows, so a part
    the brand does not offer gets (None, [], None). Shown to every shop (no price). Year "All" rows are never returned
    (plan OQ-10).
    """
    for pp in provider_parts:
        if not (pp.provider and (src_constants.catalog_entry_for_kind(pp.provider.kind) or {}).get("direct_brand")):
            continue
        sku = pp.provider_external_id
        if not sku:
            continue
        db_part = src_models.DirectBrandPart.objects.filter(provider_id=pp.provider_id, sku=sku).first()
        line = db_part.line if db_part else None
        fitments = [
            {
                "year_start": f.year_start,
                "year_end": f.year_end,
                "all_years": f.all_years,
                "make": f.make,
                "model_group": f.model_group,
                "model": f.model,
                "submodel": f.submodel,
                "vehicle_type": f.vehicle_type,
                "position": f.position,
                "note": f.note,
                "provider_id": f.provider_id,
            }
            for f in src_models.DirectBrandFitment.objects.filter(
                provider_id=pp.provider_id, sku=sku, all_years=False
            ).order_by("year_start", "make", "model", "id")
        ]
        return line or None, fitments, _direct_brand_content(db_part) if db_part else None
    return None, [], None


def get_part_detail(
    master_part_id: int,
    company_id: typing.Optional[int] = None,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
) -> typing.Optional[typing.Dict]:
    """
    Get detailed info for one MasterPart.

    Inventory and pricing are returned only when the request ``company_id`` has an active
    ``CompanyProviders`` row for that distributor. Otherwise those fields are null and
    ``company_integration.connected`` is false.
    """
    try:
        part = (
            # tire_spec is a reverse OneToOne and both category FKs carry the label a UI renders
            # (never the code -- see the TreadCategory docstring), so all three are joined here
            # rather than costing three extra queries on every tire's detail page.
            src_models.MasterPart.objects.select_related(
                "brand",
                "data",
                "tire_spec",
                "tire_spec__tread_category",
                "tire_spec__season_category",
                # Also a reverse OneToOne. A part is a wheel or a tire, never both, so exactly one
                # of these two joins finds a row and the other costs nothing.
                "wheel_spec",
            )
            .prefetch_related(
                Prefetch(
                    "fitments",
                    queryset=src_models.MasterPartFitment.objects.select_related("source_provider").order_by(
                        "year_start", "make", "model"
                    ),
                )
            )
            .get(id=master_part_id)
        )
    except src_models.MasterPart.DoesNotExist:
        return None

    try:
        part_data = part.data
    except src_models.MasterPartData.DoesNotExist:
        part_data = None

    try:
        tire_spec = part.tire_spec
    except src_models.TireSpec.DoesNotExist:
        tire_spec = None

    try:
        wheel_spec = part.wheel_spec
    except src_models.WheelSpec.DoesNotExist:
        wheel_spec = None

    base = {
        "id": part.id,
        "brand_id": part.brand_id,
        "brand_name": part.brand.name if part.brand else None,
        "part_number": part.part_number,
        "sku": part.sku,
        "description": part.description,
        "aaia_code": part.aaia_code,
        # Falls back to MasterPartData's first enrichment image (e.g. from ASAP Network) when
        # the distributor feed that created this MasterPart never supplied a primary image_url.
        "image_url": part.image_url
        or (part_data.images[0] if part_data and isinstance(part_data.images, list) and part_data.images else None),
        "gtin": part.gtin,
        "created_at": part.created_at.isoformat() if part.created_at else None,
        "updated_at": part.updated_at.isoformat() if part.updated_at else None,
        "fitments": [
            {
                "year_start": f.year_start,
                "year_end": f.year_end,
                "make": f.make,
                "model": f.model,
                "submodel": f.submodel or None,
                "engine": f.engine or None,
                "drive_type": f.drive_type or None,
                "source_provider_kind": f.source_provider.kind_name if f.source_provider_id else None,
            }
            for f in part.fitments.all()
        ],
        "product_data": (
            {
                "images": part_data.images,
                "description": part_data.description,
                "color": part_data.color,
                "material": part_data.material,
                "series": part_data.series,
                "warranty": part_data.warranty,
                "vehicle_type": part_data.vehicle_type,
                "field_specs": part_data.field_specs,
                "youtube_video": part_data.youtube_video,
                "installation_instructions": part_data.installation_instructions,
            }
            if part_data is not None
            else {}
        ),
        # wheel / tire / part -- null means "not classified yet", never "part" (see
        # MasterPart.product_type). The client needs it to know which specialised blocks below
        # are worth rendering.
        "product_type": part.product_type,
        # Populated for tires only; null on everything else.
        "tire_specs": _build_tire_specs(tire_spec),
        # Populated for wheels only; null on everything else. A part is one or the other, so at
        # most one of these two is ever non-null.
        "wheel_specs": _build_wheel_specs(wheel_spec),
    }

    company_provider_map: typing.Dict[int, typing.Dict[str, typing.Any]] = {}
    company_provider_objs: typing.Dict[int, src_models.CompanyProviders] = {}
    # Flagged "all" only: each distributor's candidate connections; the row's connection is picked per part below.
    all_mode_candidates: typing.Optional[typing.Dict[int, list]] = None
    if company_id is not None:
        connections = _resolve_connections(company_id, scope)
        company_provider_objs = connections.by_provider
        all_mode_candidates = connections.candidates
        company_provider_map = {
            provider_id: _company_provider_info(cp) for provider_id, cp in company_provider_objs.items()
        }
    # "Connected" (gates pricing/inventory/product_details below, and company_integration.connected
    # in the response) means the Product feed is actually configured, not just that a
    # CompanyProviders row exists -- same fix as get_providers_catalog's connected flag and
    # get_parts_bulk_pricing's connected_provider_ids (see integrations.py / parts.py). A feed can
    # be disconnected (credentials.feed cleared to {}) while the row survives because Ordering is
    # still configured -- company_provider_objs/company_provider_map above intentionally still
    # include those rows (can_order_in_app below needs them), only this set is feed-specific.
    #
    # A connection paused for plan limits (CompanyProviders.paused_at, see plan_lifecycle) is NOT
    # connected here, so pricing/inventory/product_details stay null for it -- but the row is still
    # returned, flagged ``locked``, so the UI can say "Keystone carries this, upgrade to see
    # pricing". The row sinks to the bottom of the sort below and can never become a best-cost pick.
    paused_provider_ids: typing.Set[int] = {
        provider_id
        for provider_id, cp in company_provider_objs.items()
        if cp.paused_at is not None and (cp.credentials or {}).get("feed")
    }
    connected_provider_ids: typing.Set[int] = {
        provider_id
        for provider_id, cp in company_provider_objs.items()
        if (cp.credentials or {}).get("feed") and cp.paused_at is None
    }
    # Ordering is a plan feature (off on Scout, so also off for a downgraded company); computed once
    # rather than per distributor row.
    ordering_enabled = company_id is not None and billing_services.check_po_checkout_allowed(company_id)[0]

    # Provider-kind -> catalog entry, precomputed once rather than scanning PROVIDER_CATALOG
    # per row below. Used to answer "does this provider support ordering at all" independent of
    # any one company's connection — see supports_ordering below.
    _provider_catalog_by_kind = {entry["kind"].value: entry for entry in src_constants.PROVIDER_CATALOG}

    def _provider_supports_ordering(kind: int) -> bool:
        """
        Whether this distributor supports in-app ordering at all — true whenever the catalog
        declares an order adapter is registered, OR declares its own order-specific credential
        fields (Meyer/Wheel Pros/Premier all report true here ahead of their order adapter
        actually being built, same policy as the catalog endpoint's own supports_ordering), OR
        declares email-order fields (every distributor with a real feed client can be ordered
        by emailing a rep, regardless of whether it also has a real order API — see
        src.enums.OrderMethod). Distinct from can_order_in_app below, which additionally
        requires THIS connection to have a working, configured order method right now.
        """
        if order_registry.supports_ordering(kind):
            return True
        entry = _provider_catalog_by_kind.get(kind)
        if not entry:
            return False
        return bool(
            entry.get("order_connection_required_fields")
            or entry.get("order_connection_optional_fields")
            or entry.get("email_order_connection_required_fields")
            or entry.get("email_order_connection_optional_fields")
        )

    provider_parts = list(
        src_models.ProviderPart.objects.filter(master_part=part)
        .exclude(is_discontinued=True, provider__kind__in=src_constants.direct_brand_kind_values())
        .select_related("provider")
        .prefetch_related("inventory", "company_pricing")
    )

    t14_eid_to_part_number: typing.Dict[str, str] = {}
    t14_external_ids = [
        pp.provider_external_id
        for pp in provider_parts
        if pp.provider and pp.provider.kind_name == "TURN_14" and (pp.provider_external_id or "").strip()
    ]
    if t14_external_ids:
        for row in src_models.Turn14Items.objects.filter(external_id__in=t14_external_ids).values(
            "external_id", "part_number"
        ):
            pn = row.get("part_number")
            if isinstance(pn, str):
                pn = pn.strip()
            else:
                pn = str(pn or "").strip()
            if pn:
                t14_eid_to_part_number[row["external_id"]] = pn

    # Scout-tier companies see only the aggregate warehouse_total_qty below, not the
    # per-warehouse breakdown — "Multi-warehouse stock visibility" is a paid-plan feature.
    can_see_multi_warehouse = billing_services.has_multi_warehouse_visibility(company_id)

    providers_data = []
    for pp in provider_parts:
        try:
            inv_obj = pp.inventory
        except src_models.ProviderPartInventory.DoesNotExist:
            inv_obj = None

        feeds: typing.Optional[typing.List[dict]] = None
        if all_mode_candidates is not None:
            # Flagged "all": every connection a visible space uses is a feed; the row reads from the best one.
            feeds, row_cp, _picked = _pick_all_mode_connection(
                all_mode_candidates.get(pp.provider_id, []),
                lambda cp: _feed_cost_and_stock(
                    pp, inv_obj, cp.company_id, direct_brands_services.pricing_company_id(cp)
                ),
            )
            company_provider_objs.pop(pp.provider_id, None)
            company_provider_map.pop(pp.provider_id, None)
            paused_provider_ids.discard(pp.provider_id)
            connected_provider_ids.discard(pp.provider_id)
            if row_cp is not None:
                company_provider_objs[pp.provider_id] = row_cp
                company_provider_map[pp.provider_id] = _company_provider_info(row_cp)
                if row_cp.paused_at is not None:
                    paused_provider_ids.add(pp.provider_id)
                else:
                    connected_provider_ids.add(pp.provider_id)

        kind_name = pp.provider.kind_name if pp.provider else None
        integrated = company_id is not None and pp.provider_id is not None and pp.provider_id in connected_provider_ids
        turn14_vmm = (
            t14_eid_to_part_number.get(pp.provider_external_id)
            if kind_name == "TURN_14" and pp.provider_external_id
            else None
        )
        distributor_logo_image_url = _get_provider_image_url(kind_name)
        default_order_account = (
            credentials_helper.get_default_order_account(company_provider_objs[pp.provider_id])
            if pp.provider_id in company_provider_objs
            else None
        )
        provider_info = {
            "provider_id": pp.provider_id,
            "provider_name": pp.provider.name if pp.provider else None,
            "provider_kind_name": kind_name,
            "provider_display_name": src_constants.PROVIDER_DISPLAY_NAMES.get(kind_name, kind_name)
            if kind_name
            else None,
            "provider_image_url": distributor_logo_image_url,
            "distributor_logo_image_url": distributor_logo_image_url,
            "distributor_refreshed_at": (
                pp.distributor_refreshed_at.isoformat() if pp.distributor_refreshed_at else None
            ),
            "provider_external_id": pp.provider_external_id,
            "provider_go_to_link": _provider_go_to_link(
                kind_name,
                part,
                pp.provider_external_id or "",
                turn14_vmm,
            ),
            # Whether "Add to PO" (in-app ordering) is available for this distributor row —
            # see src.integrations.orders.registry. get_adapter() is the single source of
            # truth: it resolves EITHER the connection's registered API adapter OR (when the
            # default order account's order_method is EMAIL — see src.enums.OrderMethod) the
            # generic EmailOrderAdapter, and returns None whenever neither is actually
            # configured with working credentials for this connection right now. Deliberately
            # NOT gated on order_registry.supports_ordering(kind) here anymore — that only
            # covers the API-adapter case and would incorrectly hide "Add to PO" for a
            # connection that's configured for email ordering on a kind with no API adapter.
            # Those rows keep provider_go_to_link only until an order method is configured.
            # Ordering works independently of the feed (see connect_provider's "connected via
            # Ordering alone" docstring) -- gated on the connection existing at all, not on
            # `integrated` (which is feed-specific as of the fix above), else an Ordering-only
            # company would wrongly lose "Add to PO" the moment we started requiring feed
            # credentials for `integrated`.
            # Also off for a paused connection and whenever the plan has no ordering (Scout).
            "can_order_in_app": bool(
                pp.provider_id
                and pp.provider_id in company_provider_objs
                and pp.provider_id not in paused_provider_ids
                and ordering_enabled
                and order_registry.get_adapter(company_provider_objs[pp.provider_id])
            ),
            # Which channel this connection currently places orders through -- see
            # src.enums.OrderMethod. Read straight off the default CompanyProviderOrderAccount
            # (order credentials/settings live there, not on CompanyProviders) rather than
            # inferred from can_order_in_app, since a row can be order-connected via email with
            # no API adapter at all. Null when no order account is configured yet.
            "order_method": default_order_account.order_method if default_order_account else None,
            "order_method_name": (default_order_account.order_method_name if default_order_account else None),
            # Whether this DISTRIBUTOR supports in-app ordering at all, independent of any one
            # company's connection — same "does the catalog offer it" question the integrations
            # catalog endpoint answers via its own supports_ordering field. A row can have
            # supports_ordering=true and can_order_in_app=false (ordering exists for this
            # provider, but this company hasn't connected/configured order credentials yet, or
            # isn't connected at all) — use this to decide whether to show an "ordering
            # available" affordance/prompt versus hiding ordering entirely for this provider.
            "supports_ordering": bool(pp.provider_id) and _provider_supports_ordering(pp.provider.kind),
            # Whether this DISTRIBUTOR has an on-demand live-inventory API integration at all
            # (src.integrations.live_inventory.registry), independent of any one company's
            # connection -- same "does the capability exist" role supports_ordering plays above.
            "supports_live_inventory_refresh": (
                bool(pp.provider_id) and live_inventory_registry.supports_live_inventory(pp.provider.kind)
            ),
            # Whether THIS connection can actually call it right now -- registry.get_provider()
            # returns None both when no implementation is registered for this kind AND when this
            # connection's credentials are missing/invalid (see its docstring), so this alone
            # tells the frontend whether to enable the "check live inventory" click; no separate
            # credential check needed.
            "can_refresh_live_inventory": bool(
                pp.provider_id
                and pp.provider_id in company_provider_objs
                and pp.provider_id not in paused_provider_ids
                and live_inventory_registry.get_provider(company_provider_objs[pp.provider_id])
            ),
            # True when this distributor carries the part but the company's connection to it is
            # paused for plan limits: no price, stock or product details are returned for it.
            "locked": pp.provider_id in paused_provider_ids,
            "company_integration": {
                # connected/initial_sync_completed/status/status_name are feed-specific (see
                # `integrated` above). order_status/order_status_name are NOT -- Ordering has its
                # own independent connectivity (see can_order_in_app above), so those two stay
                # gated on the row existing at all, else an Ordering-only company's real
                # order_status would wrongly read as null.
                "connected": integrated,
                "paused": pp.provider_id in paused_provider_ids,
                "initial_sync_completed": (
                    company_provider_map[pp.provider_id]["initial_sync_completed"] if integrated else None
                ),
                "status": company_provider_map[pp.provider_id]["status"] if integrated else None,
                "status_name": company_provider_map[pp.provider_id]["status_name"] if integrated else None,
                "order_status": (
                    company_provider_map[pp.provider_id]["order_status"]
                    if pp.provider_id in company_provider_objs
                    else None
                ),
                "order_status_name": (
                    company_provider_map[pp.provider_id]["order_status_name"]
                    if pp.provider_id in company_provider_objs
                    else None
                ),
            },
            "direct_brand": bool((src_constants.catalog_entry_for_kind(pp.provider.kind) or {}).get("direct_brand"))
            if pp.provider
            else False,
            "is_discontinued": pp.is_discontinued,
            "is_special_order": pp.is_special_order,
            "inventory": None,
            "pricing": None,
            "product_details": None,
        }
        if feeds is not None:
            provider_info["feeds"] = feeds

        if integrated:
            # Prices and ATD stock are read with the connection's own company: the real company for every
            # unflagged connection, a feed tenant for a space's own feed.
            pricing_company_id = company_provider_objs[pp.provider_id].company_id
            price_company_id = direct_brands_services.pricing_company_id(company_provider_objs[pp.provider_id])
            provider_info["product_details"] = pp.product_details
            if inv_obj:
                wh_avail = inv_obj.warehouse_availability
                warehouse_total_qty = inv_obj.warehouse_total_qty
                if kind_name == "TURN_14":
                    wh_avail = _map_turn14_warehouse_availability(wh_avail)
                elif kind_name == "ATD":
                    # ATD's warehouse_availability is keyed by company_id, not warehouse name (see
                    # _atd_company_inventory's docstring) -- decode this specific company's own
                    # entry and use it to override the global approximation in warehouse_total_qty.
                    atd_display, atd_total = _atd_company_inventory(wh_avail, pricing_company_id)
                    wh_avail = atd_display
                    if atd_total is not None:
                        warehouse_total_qty = atd_total
                provider_info["inventory"] = {
                    "warehouse_total_qty": warehouse_total_qty,
                    "manufacturer_inventory": inv_obj.manufacturer_inventory,
                    "manufacturer_esd": inv_obj.manufacturer_esd.isoformat() if inv_obj.manufacturer_esd else None,
                    # Scout sees only the aggregate total above; the per-warehouse breakdown is
                    # a paid-plan feature (see billing.has_multi_warehouse_visibility).
                    "warehouse_availability": wh_avail if can_see_multi_warehouse else None,
                    "last_synced_at": inv_obj.last_synced_at.isoformat() if inv_obj.last_synced_at else None,
                }

            pricing_row = None
            if company_id is not None:
                for p in pp.company_pricing.all():
                    if p.company_id == price_company_id:
                        pricing_row = p
                        break
            if pricing_row:
                provider_info["pricing"] = {
                    "cost": float(pricing_row.cost) if pricing_row.cost else None,
                    "jobber_price": float(pricing_row.jobber_price) if pricing_row.jobber_price else None,
                    "map_price": float(pricing_row.map_price) if pricing_row.map_price else None,
                    "msrp": float(pricing_row.msrp) if pricing_row.msrp else None,
                    "retail_price": (float(pricing_row.retail_price) if pricing_row.retail_price else None),
                    "last_synced_at": (pricing_row.last_synced_at.isoformat() if pricing_row.last_synced_at else None),
                    "cost_tooltip": ("Cost set by user in Settings" if kind_name == "WHEELPROS" else None),
                }

        providers_data.append(provider_info)

    # Best buy first: rows without a cost (not connected, or connected with no company pricing
    # synced yet) always sort last. Among priced rows, in-stock beats out-of-stock regardless of
    # price -- a cheaper row nobody can fulfill isn't the better pick -- then cheapest cost wins,
    # then higher warehouse_total_qty breaks remaining ties. Same ranking as
    # get_parts_bulk_pricing's best_cost selection, kept consistent across both endpoints.
    providers_data.sort(
        key=lambda row: (
            (row["pricing"] or {}).get("cost") is None,
            not bool((row["inventory"] or {}).get("warehouse_total_qty")),
            (row["pricing"] or {}).get("cost") or 0,
            -((row["inventory"] or {}).get("warehouse_total_qty") or 0),
        )
    )

    (
        base["direct_brand_line"],
        base["direct_brand_fitments"],
        base["direct_brand_content"],
    ) = _direct_brand_line_and_fitments(provider_parts)
    base["provider_image_urls"] = _get_all_provider_image_urls()
    base["providers"] = providers_data
    return base


_BULK_PRICING_MAX_IDS = 50


def get_fitment_conditions(
    master_part_ids: typing.List[int], year: int, make: str, model: str
) -> typing.Dict[int, typing.List[typing.Dict[str, str]]]:
    """
    For a page of search results and the vehicle the shop selected: the distinct (position, note) pairs of each part's
    direct-brand (Demon) fitment rows for that vehicle, e.g. ``[{"position": "Rear Left|Rear Right", "note": "5 inch
    Thumper Fab Long Travel Kit"}]``. Vehicle search filters on year|make|model only, so this is what tells a stock
    axle from a lift-kit one on the results page. Rows match when ``year`` is within the row's range and make/model
    are equal ignoring case (the search index's model is Demon's Model column, see reconcile_demon_fitment); Year
    "All" rows never match. Parts without a direct brand or without matching rows are left out. Read-only, no billing.

    Raises PartsServiceError (400) for no ids, too many ids, or a missing year/make/model.
    """
    ids = list(dict.fromkeys(master_part_ids or []))
    if not ids:
        raise PartsServiceError("master_part_ids is required.")
    if len(ids) > _BULK_PRICING_MAX_IDS:
        raise PartsServiceError("Too many ids: {} given, {} max.".format(len(ids), _BULK_PRICING_MAX_IDS))
    make = (make or "").strip() if isinstance(make, str) else ""
    model = (model or "").strip() if isinstance(model, str) else ""
    if not isinstance(year, int) or isinstance(year, bool) or not make or not model:
        raise PartsServiceError("year, make and model are required")

    masters_by_key: typing.Dict[typing.Tuple[int, str], typing.List[int]] = {}
    for pp in src_models.ProviderPart.objects.filter(master_part_id__in=ids).select_related("provider"):
        entry = src_constants.catalog_entry_for_kind(pp.provider.kind) if pp.provider else None
        if entry and entry.get("direct_brand") and pp.provider_external_id:
            masters_by_key.setdefault((pp.provider_id, pp.provider_external_id), []).append(pp.master_part_id)

    result: typing.Dict[int, typing.List[typing.Dict[str, str]]] = {}
    for provider_id in sorted({provider_id for provider_id, _ in masters_by_key}):
        skus = [sku for pid, sku in masters_by_key if pid == provider_id]
        rows = (
            src_models.DirectBrandFitment.objects.filter(
                provider_id=provider_id,
                sku__in=skus,
                all_years=False,
                year_start__lte=year,
                year_end__gte=year,
                make__iexact=make,
                model__iexact=model,
            )
            .order_by("position", "note", "id")
            .values_list("sku", "position", "note")
        )
        for sku, position, note in rows:
            pair = {"position": " ".join((position or "").split()), "note": " ".join((note or "").split())}
            for master_id in masters_by_key[(provider_id, sku)]:
                pairs = result.setdefault(master_id, [])
                if pair not in pairs:
                    pairs.append(pair)
    return result


def get_parts_bulk_pricing(
    master_part_ids: typing.List[int],
    company_id: int,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
) -> typing.Dict[int, typing.Dict[str, typing.Any]]:
    """
    Price-by-provider plus best cost/provider for up to _BULK_PRICING_MAX_IDS MasterParts at
    once -- built to hydrate a search-results table right after a Meilisearch page of hits
    (Meilisearch itself carries no pricing; see the parts index in src/search/meilisearch_client.py),
    not to replace GET /parts/<id>/. Deliberately lean: no fitments/product_details/inventory,
    just enough to render a price column and highlight the cheapest row -- more fields can be
    added here later without changing the shape callers already depend on.

    Unlike get_part_detail, this does NOT consume billing.check_detail_view_limit -- that limit
    is specifically for a user opening a single part's full detail page, and every search would
    burn through a company's monthly quota in one page load if this bulk hydrate counted against
    it too.

    Every provider that carries the part is included, connected or not -- same as
    get_part_detail's "providers" list -- so the caller can render a "connect this distributor"
    prompt for a provider with better pricing the company hasn't connected yet, instead of that
    row silently vanishing. Unlike get_part_detail, stock (in_stock/warehouse_total_qty) is
    shown regardless of connection -- inventory isn't company-specific data, it's the same
    warehouse quantity for every company, and seeing "12 in stock at Meyer" is exactly what
    should motivate connecting. Cost stays company-specific and is only ever populated for
    providers this company is actively connected to; each row's ``connected`` flag tells the
    caller which is which -- when False, cost is always null, never a real (if stale) value.

    Returns one entry per requested id, even for ids with no providers at all
    (best_cost/best_provider_* null, providers: []) -- so callers can always index the response
    by every id they asked for rather than treating a missing key as "still loading".

    "Best" prioritizes availability over price: a provider with stock on hand always outranks one
    with none, even if the out-of-stock provider is cheaper -- a lower price nobody can actually
    fulfill isn't the better pick to surface first. Within the same stock status, cheapest cost
    wins, and among equal cost+stock, higher warehouse_total_qty wins. If nothing is in stock,
    falls back to cheapest cost among out-of-stock providers.
    """
    ids = list(dict.fromkeys(master_part_ids or []))  # de-dupe, keep order, tolerate None input
    if not ids:
        raise PartsServiceError("master_part_ids is required.")
    if len(ids) > _BULK_PRICING_MAX_IDS:
        raise PartsServiceError("Too many ids: {} given, {} max.".format(len(ids), _BULK_PRICING_MAX_IDS))

    result: typing.Dict[int, typing.Dict[str, typing.Any]] = {
        mpid: {
            "best_cost": None,
            "best_provider_id": None,
            "best_provider_name": None,
            "best_provider_kind_name": None,
            "best_in_stock": None,
            "best_warehouse_total_qty": None,
            "providers": [],
        }
        for mpid in ids
    }
    best_key_by_mpid: typing.Dict[int, typing.Tuple[float, int, int]] = {}

    # "Connected" means the Product feed is actually configured, not just that a CompanyProviders
    # row exists -- same fix as get_providers_catalog's connected flag (see integrations.py). A
    # feed can be disconnected (credentials.feed cleared to {}) while the row survives because
    # Ordering is still configured, leaving stale ProviderPartCompanyPricing/ProviderPartInventory
    # rows from before the disconnect that must not be shown as this company's current pricing.
    #
    # Connections paused for plan limits (paused_at set, see plan_lifecycle) are split out: they are
    # not "connected" (no cost, never a best-cost pick) and their rows come back ``locked`` with no
    # cost, stock or quantity at all -- unlike a never-connected row, whose stock stays visible --
    # because a paused distributor must not leak data the plan no longer includes.
    #
    # Flagged companies read the connection the current space uses per distributor (``spaces.feeds_for``) and
    # price it with that connection's own company; in "all" every connection a visible space uses is a feed
    # (see _Connections). Unflagged companies read their own connections, as before.
    connections = _resolve_connections(company_id, scope)
    connected_provider_ids = set()
    paused_provider_ids = set()
    pricing_company_by_provider: typing.Dict[int, int] = {}
    for cp in connections.by_provider.values():
        if not (cp.credentials or {}).get("feed"):
            continue
        pricing_company_by_provider[cp.provider_id] = direct_brands_services.pricing_company_id(cp)
        (paused_provider_ids if cp.paused_at is not None else connected_provider_ids).add(cp.provider_id)
    pricing_company_ids = {cid for cid in pricing_company_by_provider.values() if cid is not None}
    for provider_id, candidates in (connections.candidates or {}).items():
        for cp, _spaces in candidates:
            if not (cp.credentials or {}).get("feed"):
                continue
            if cp.paused_at is None:
                connected_provider_ids.add(provider_id)
                cost_company_id = direct_brands_services.pricing_company_id(cp)
                if cost_company_id is not None:
                    pricing_company_ids.add(cost_company_id)
            else:
                paused_provider_ids.add(provider_id)
    # A distributor with a usable feed is connected; the paused ones only lock a row that has none.
    paused_provider_ids -= connected_provider_ids

    provider_parts = list(
        src_models.ProviderPart.objects.filter(master_part_id__in=ids)
        .exclude(is_discontinued=True, provider__kind__in=src_constants.direct_brand_kind_values())
        .values(
            "id",
            "master_part_id",
            "provider_id",
            "provider__name",
            "provider__kind",
            "provider__kind_name",
        )
    )
    if not provider_parts:
        return result

    connected_provider_part_ids = [pp["id"] for pp in provider_parts if pp["provider_id"] in connected_provider_ids]
    cost_by_provider_part_id = {
        (row["provider_part_id"], row["company_id"]): row["cost"]
        for row in src_models.ProviderPartCompanyPricing.objects.filter(
            company_id__in=pricing_company_ids or [company_id],
            provider_part_id__in=connected_provider_part_ids,
        ).values("provider_part_id", "company_id", "cost")
        if row["cost"] is not None
    }
    # Not company-scoped like cost -- shown regardless of connection, see docstring. ATD is the
    # one exception (see _atd_company_inventory's docstring): its warehouse_total_qty is only a
    # platform-wide approximation, and the real number lives per-company inside
    # warehouse_availability, decoded below for ATD rows only.
    qty_by_provider_part_id = {
        row["provider_part_id"]: (row["warehouse_total_qty"], row["warehouse_availability"])
        for row in src_models.ProviderPartInventory.objects.filter(
            provider_part_id__in=[pp["id"] for pp in provider_parts],
        ).values("provider_part_id", "warehouse_total_qty", "warehouse_availability")
    }

    def _stock(pp: dict, stock_company_id: int) -> typing.Optional[int]:
        inventory = qty_by_provider_part_id.get(pp["id"])
        if inventory is None and (src_constants.catalog_entry_for_kind(pp["provider__kind"]) or {}).get("direct_brand"):
            # A direct brand with no inventory row has not reported stock yet: unknown, not zero.
            return None
        qty, wh_avail = inventory or (0, None)
        qty = qty or 0
        if pp["provider__kind_name"] == "ATD":
            _, atd_total = _atd_company_inventory(wh_avail, stock_company_id)
            qty = atd_total if atd_total is not None else 0
        return qty

    for pp in provider_parts:
        mpid = pp["master_part_id"]
        connected = pp["provider_id"] in connected_provider_ids
        locked = pp["provider_id"] in paused_provider_ids
        feeds = None
        if connections.candidates is not None:
            feeds, row_cp, picked = _pick_all_mode_connection(
                connections.candidates.get(pp["provider_id"], []),
                lambda cp: (
                    cost_by_provider_part_id.get((pp["id"], direct_brands_services.pricing_company_id(cp))),
                    _stock(pp, cp.company_id),
                    (_stock(pp, cp.company_id) or 0) > 0,
                ),
            )
            connected = picked is not None
            locked = not connected and row_cp is not None
            feeds = [{**feed, "cost": float(feed["cost"]) if feed["cost"] is not None else None} for feed in feeds]
            if connected:
                cost, qty = picked
            else:
                cost, qty = None, _stock(pp, company_id)
        else:
            stock_company_id = pricing_company_by_provider.get(pp["provider_id"], company_id)
            cost = cost_by_provider_part_id.get((pp["id"], stock_company_id)) if connected else None
            qty = _stock(pp, stock_company_id)
        in_stock = (qty or 0) > 0
        direct_brand = bool((src_constants.catalog_entry_for_kind(pp["provider__kind"]) or {}).get("direct_brand"))
        hide_stock = locked or (direct_brand and not connected)
        entry = result[mpid]
        row = {
            "provider_id": pp["provider_id"],
            "provider_name": pp["provider__name"],
            "provider_kind_name": pp["provider__kind_name"],
            "connected": connected,
            "locked": locked,
            "cost": float(cost) if cost is not None else None,
            "direct_brand": direct_brand,
            # A direct brand's stock is shown only to shops with access; before any stock file it is unknown (None).
            "in_stock": None if hide_stock or qty is None else in_stock,
            "warehouse_total_qty": None if hide_stock else qty,
        }
        if feeds is not None:
            row["feeds"] = feeds
        entry["providers"].append(row)
        if cost is None:
            continue
        candidate_key = (0 if in_stock else 1, float(cost), -(qty or 0))
        if mpid not in best_key_by_mpid or candidate_key < best_key_by_mpid[mpid]:
            best_key_by_mpid[mpid] = candidate_key
            entry["best_cost"] = float(cost)
            entry["best_provider_id"] = pp["provider_id"]
            entry["best_provider_name"] = pp["provider__name"]
            entry["best_provider_kind_name"] = pp["provider__kind_name"]
            entry["best_in_stock"] = in_stock
            entry["best_warehouse_total_qty"] = qty

    return result


def _live_refresh_connection(
    master_part_id: int, provider_id: int, company_id: int, scope: typing.Optional[spaces_services.SpaceScope]
) -> typing.Optional[src_models.CompanyProviders]:
    """The connection a live refresh pulls with. Unflagged: the company's own, as before. Flagged: the one the
    current space uses; in "all", the best feed's (the connection get_part_detail's row is computed from)."""
    if scope is None or not scope.enabled:
        return (
            src_models.CompanyProviders.objects.filter(
                company_id=company_id,
                provider_id=provider_id,
                provider__status=src_enums.BrandProviderStatus.ACTIVE.value,
            )
            .select_related("provider")
            .first()
        )
    connections = _resolve_connections(company_id, scope)
    if connections.candidates is None:
        return connections.by_provider.get(provider_id)
    detail = get_part_detail(master_part_id=master_part_id, company_id=company_id, scope=scope)
    row = next((r for r in (detail or {}).get("providers", []) if r["provider_id"] == provider_id), None)
    if row is None:
        return None
    if row["feeds"]:
        wanted = row["feeds"][0]["company_provider_id"]
    elif row["locked"]:
        # No usable feed, but a visible space has a paused one: the paused refusal below applies.
        paused = [cp for cp, _spaces in connections.candidates.get(provider_id, []) if cp.paused_at is not None]
        return min(paused, key=lambda cp: cp.id) if paused else None
    else:
        return None
    return next((cp for cp, _spaces in connections.candidates.get(provider_id, []) if cp.id == wanted), None)


def refresh_provider_live_inventory(
    master_part_id: int,
    provider_id: int,
    company_id: int,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
) -> typing.Optional[typing.Dict]:
    """
    Pulls this item's current inventory directly from the distributor (see
    src.integrations.live_inventory), writes it to that distributor's raw feed table plus
    ProviderPartInventory, then returns the same per-provider row shape get_part_detail
    returns for this provider_id - so the frontend can replace just that one distributor row
    instead of re-fetching the whole part.

    Raises PartsServiceError for any client-correctable failure (not connected, distributor
    doesn't support live refresh yet, distributor has no inventory record for this item,
    distributor API error).
    """
    try:
        provider_part = src_models.ProviderPart.objects.select_related("provider").get(
            master_part_id=master_part_id, provider_id=provider_id
        )
    except src_models.ProviderPart.DoesNotExist:
        return None

    company_provider = _live_refresh_connection(master_part_id, provider_id, company_id, scope)
    if company_provider is None:
        raise PartsServiceError("Not connected to this distributor.", status=400)
    if company_provider.paused_at is not None:
        # Paused for plan limits (see plan_lifecycle). 402 so the frontend's upgrade dialog opens.
        # Deliberately checked before live_inventory_registry.get_provider: this company must not use a
        # paused connection's credentials to see stock its plan no longer includes.
        raise PartsServiceError(
            "This distributor is paused on your plan. Upgrade to reactivate it.",
            status=402,
            error_code="integration_paused",
        )

    provider = live_inventory_registry.get_provider(company_provider)
    if provider is None:
        kind_name = provider_part.provider.kind_name if provider_part.provider else "This distributor"
        raise PartsServiceError("Live inventory refresh isn't available for {} yet.".format(kind_name), status=400)

    try:
        provider.refresh(provider_part)
    except live_inventory_exceptions.LiveInventoryNotFoundError as e:
        raise PartsServiceError(str(e), status=404)
    except live_inventory_exceptions.LiveInventoryTransportError as e:
        logger.error(
            "{} Live inventory refresh failed for provider_part_id={}: {}".format(_LOG_PREFIX, provider_part.id, str(e))
        )
        raise PartsServiceError("Error contacting the distributor. Try again shortly.", status=502)

    part_detail = get_part_detail(master_part_id=master_part_id, company_id=company_id, scope=scope)
    if part_detail is None:
        return None
    for row in part_detail["providers"]:
        if row["provider_id"] == provider_id:
            return row
    return None


def list_part_detail_audit_history(
    *,
    company_id: int,
    user_id: typing.Optional[int] = None,
    limit: int = 50,
    offset: int = 0,
) -> typing.Dict:
    """
    Rows from ``PartRequestAudit`` for part detail requests (action=detail, ``master_part_id`` set).
    When ``user_id`` is set, restrict to that user; otherwise include all users in the company.

    Each item includes ``part`` using :func:`src.search.meilisearch_client.master_part_to_index_shape`
    when the master part still exists; otherwise ``part`` is null and ``master_part_id`` is still set.
    """
    qs = (
        src_models.PartRequestAudit.objects.filter(
            company_id=company_id,
            action="detail",
        ).exclude(master_part_id__isnull=True)
        # "-id" tiebreaks rows with an identical created_at (real: rapid page views/reloads of the
        # same part land within the same microsecond) -- "-created_at" alone has no guaranteed
        # order for ties, so offset/limit pagination could return a row twice or skip one across
        # page boundaries depending on how Postgres happens to order the tie each time.
        .order_by("-created_at", "-id")
    )
    if user_id is not None:
        qs = qs.filter(user_id=user_id)

    total = qs.count()
    page = qs[offset : offset + limit]
    rows = list(
        page.values(
            "id",
            "action",
            "created_at",
            "master_part_id",
            "user_id",
            "user__id",
            "user__email",
        )
    )
    part_ids = list({r["master_part_id"] for r in rows if r.get("master_part_id")})
    parts_by_id: typing.Dict[int, src_models.MasterPart] = {}
    if part_ids:
        for mp in (
            src_models.MasterPart.objects.filter(id__in=part_ids)
            .select_related("brand")
            .prefetch_related(Prefetch("provider_parts", queryset=src_models.ProviderPart.objects.order_by("id")))
        ):
            parts_by_id[mp.id] = mp

    data: typing.List[typing.Dict] = []
    for r in rows:
        mpid = r.get("master_part_id")
        mp = parts_by_id.get(mpid) if mpid else None
        part_payload = meilisearch_client.master_part_to_index_shape(mp) if mp else None
        uid = r.get("user_id")
        u_id = r.get("user__id")
        u_email = r.get("user__email")
        data.append(
            {
                "id": r["id"],
                "action": r["action"],
                "requested_at": r["created_at"].isoformat() if r["created_at"] else None,
                "master_part_id": mpid,
                "part": part_payload,
                "user": (
                    {
                        "id": u_id,
                        "email": u_email or None,
                    }
                    if uid is not None
                    else None
                ),
            }
        )

    return {
        "data": data,
        "provider_image_urls": _get_all_provider_image_urls(),
        "total": total,
        "limit": limit,
        "offset": offset,
    }
