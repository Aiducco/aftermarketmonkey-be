"""
Business logic for the Purchase Orders feature: the per-distributor "Add to PO" cart (a
DRAFT/QUOTED PurchaseOrder doubles as the cart — see src.models.PurchaseOrder and
_cart_queryset below), cart review/checkout, and PO/job status reads. Requesting a quote does
not create a separate "order" record — it only attaches quote data to the same cart row, which
stays fully editable and invisible to order history until it's actually submitted. Quote and
submit are both called synchronously, directly in the request/response cycle (see
run_quote_synchronously / run_submit_synchronously) — neither benefits from queue-and-poll, and
gating submit on an explicit user request is what makes it safe to call a distributor's
order-placement endpoint at all. Only status-check/cancel are enqueued as a PurchaseOrderJob
and processed by the ``process_purchase_order_jobs`` management command; see
``src.integrations.services.purchase_order_jobs``.
"""
import datetime
import decimal
import logging
import typing

from django.conf import settings
from django.core.cache import cache
from django.db import IntegrityError, transaction
from django.db.models import Count, F, Prefetch, Q
from django.utils import timezone as django_timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import address as address_services
from src.api.services import billing as billing_services
from src.api.services import direct_brands as direct_brands_services
from src.api.services import spaces as spaces_services
from src.domain import carriers as carriers_domain
from src.domain import tracking_state as tracking_state_domain
from src.integrations import credentials as credentials_helper
from src.integrations.orders import base as order_base
from src.integrations.orders import history_registry as order_history_registry
from src.integrations.orders import raw_response_parsers
from src.integrations.orders import registry as order_registry
from src.integrations.services import confirmed_purchase_order_sync
from src.integrations.services import order_tracking as order_tracking_services
from src.integrations.services import purchase_order_jobs, purchase_order_pdf

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[PURCHASE-ORDERS-API]"

ERROR_MIXED_SPACES = "mixed_spaces"
ERROR_ORDER_ACCOUNT_NOT_IN_SPACE = "order_account_not_in_space"
ERROR_ORDER_TRACKING_NOT_IN_PLAN = "order_tracking_not_in_plan"

_REQUIRED_SHIP_TO_FIELDS = ("name", "address1", "city", "state", "postal_code", "country")

# How long after submission get_confirmed_purchase_order_detail's "recent_order" flag stays
# true -- see that function.
_RECENT_ORDER_WINDOW = datetime.timedelta(minutes=20)
_REFRESH_THROTTLE_KEY = "order_tracking:refresh:po:{}"
_REFRESH_THROTTLE_SECONDS = 300


class PurchaseOrderServiceError(Exception):
    """
    Raised for any client-correctable error (bad input, not found, wrong state).
    ``error_code``, when set, lets the view branch on the reason instead of the message text —
    currently only used for billing_services.PLAN_LIMIT_ERROR_CODE (see add_cart_item /
    submit_purchase_order), so the view can return 402 + upgrade_required instead of a plain 400.
    """

    def __init__(self, message: str, error_code: typing.Optional[str] = None) -> None:
        super().__init__(message)
        self.error_code = error_code


# -- Spaces -------------------------------------------------------------------------------


def _list_space_ids(scope: spaces_services.SpaceScope) -> typing.Optional[typing.List[int]]:
    """The space ids a list filters by; None (no filter at all) for a company without the flag."""
    return scope.list_space_ids if scope.enabled else None


def _add_space_fields(
    data: typing.Dict, space_id: int, scope: typing.Optional[spaces_services.SpaceScope]
) -> typing.Dict:
    """space_id / space_name on a response row, only for a company with the flag."""
    if scope is not None and scope.enabled:
        data["space_id"] = space_id
        data["space_name"] = scope.space_names.get(space_id)
    return data


# -- Serialization ------------------------------------------------------------------------


def _decimal_to_float(value: typing.Optional[decimal.Decimal]) -> typing.Optional[float]:
    return float(value) if value is not None else None


def _build_recipient_line(po: src_models.PurchaseOrder) -> typing.Optional[str]:
    """Single joined display string for the ship-to address, built from the same
    ship_to_* snapshot fields as the structured ``ship_to`` object below — for PO-history
    list/table views that want one column instead of a nested object. None while still a
    cart draft (no ship_to captured yet), same condition as ``ship_to`` itself."""
    if not po.ship_to_address1:
        return None
    city_state_zip = " ".join(part for part in (po.ship_to_state, po.ship_to_postal_code) if part)
    parts = [
        po.ship_to_name,
        po.ship_to_address1,
        po.ship_to_address2,
        ", ".join(part for part in (po.ship_to_city, city_state_zip) if part) or None,
        po.ship_to_country,
    ]
    return ", ".join(part for part in parts if part)


def _resolve_ship_method_label(po: src_models.PurchaseOrder) -> typing.Optional[str]:
    """Human-readable name for po.ship_method (a bare distributor code like "28"/"U11"/"UPS
    GRND RES" — meaningless to a user without the FE maintaining its own per-distributor
    code->name table). Looked up against this same PO's own last-quoted ship_options, same
    convention as warehouse_code/warehouse_name decoding elsewhere. Falls back to the raw code
    if no quote has run yet or the code no longer appears in the current shipments (e.g. a
    stale quote) — never silently drops it to None when a code exists."""
    if not po.ship_method:
        return None
    for shipment in po.shipments or []:
        for option in shipment.get("ship_options") or []:
            if option.get("code") == po.ship_method:
                return option.get("name") or po.ship_method
    return po.ship_method


def _single_shipment_warehouse_name(
    li: src_models.PurchaseOrderLineItem, shipments_by_id: typing.Dict[str, typing.Dict]
) -> typing.Optional[str]:
    if not li.shipments or len(li.shipments) != 1:
        return None
    shipment = shipments_by_id.get(li.shipments[0].get("shipment_id"))
    return shipment.get("warehouse_name") if shipment else None


def _serialize_line_item(
    li: src_models.PurchaseOrderLineItem, shipments_by_id: typing.Dict[str, typing.Dict]
) -> typing.Dict:
    master_part = li.provider_part.master_part
    # unit_cost/line_total now reflect the distributor's own quoted price (net of promotions)
    # once a quote has returned one — a quote is exactly the distributor telling us what
    # they'll actually charge, so that supersedes our frozen add-to-cart catalog snapshot for
    # display purposes. Falls back to the catalog price unchanged for distributors whose
    # adapter doesn't return per-item pricing at quote time yet. Same rule as po.subtotal —
    # see purchase_order_jobs.effective_line_total/compute_totals.
    effective_unit_cost = li.distributor_unit_price if li.distributor_unit_price is not None else li.unit_cost
    effective_line_total = purchase_order_jobs.effective_line_total(li)
    return {
        "id": li.id,
        "provider_part_id": li.provider_part_id,
        "part_number": master_part.part_number if master_part else None,
        "brand_name": master_part.brand.name if master_part and master_part.brand_id else None,
        "description": master_part.description if master_part else None,
        "image_url": master_part.image_url if master_part else None,
        "quantity": li.quantity,
        "unit_cost": _decimal_to_float(effective_unit_cost),
        "line_total": _decimal_to_float(effective_line_total),
        "status": li.status,
        "status_name": li.status_name,
        "distributor_line_status_code": li.distributor_line_status_code,
        "distributor_line_status_message": li.distributor_line_status_message,
        "quantity_confirmed": li.quantity_confirmed,
        # Genuinely backordered — will still ship once restocked. Distinct from
        # quantity_not_orderable (cancelled outright, never ships/bills) — see the model's
        # docstring on PurchaseOrderLineItem.quantity_not_orderable for why these used to be
        # conflated.
        "quantity_backordered": li.quantity_backordered,
        "quantity_not_orderable": li.quantity_not_orderable,
        "manufacturer_esd": li.manufacturer_esd.isoformat() if li.manufacturer_esd else None,
        "warehouse_code": li.warehouse_code,
        # Human-readable label for warehouse_code (e.g. "Hatfield, PA" — same convention
        # Turn14's own ordering portal uses, grouping by state). Only set when there's exactly
        # one shipment, same rule as warehouse_code itself; resolved via shipments_by_id since
        # the full shipment record (including warehouse_name) now lives once at the PO level
        # (see PurchaseOrder.shipments) — for a split shipment, look up each of this line's
        # ``shipments[].shipment_id`` entries against the top-level ``shipments`` list instead.
        "warehouse_name": _single_shipment_warehouse_name(li, shipments_by_id),
        # True when this line is fulfilled from more than one shipment (see PurchaseOrder.
        # shipments — filter its items[] by this line_item_id for the per-shipment split; not
        # repeated here so line_items[] stays a flat, single-copy summary per line).
        "is_split_shipment": len(li.shipments or []) > 1,
        "promotions": li.promotions,
        # Distributor's own quoted price for this item (gross, and net of the promotions
        # above) — the authoritative billing price once a quote has returned one; see
        # PurchaseOrderLineItem.distributor_net_line_total / compute_totals. Null for
        # distributors whose adapter doesn't return per-item pricing at quote time yet.
        "distributor_unit_price": _decimal_to_float(li.distributor_unit_price),
        "distributor_line_total": _decimal_to_float(li.distributor_line_total),
        "distributor_net_line_total": _decimal_to_float(li.distributor_net_line_total),
        "is_prop_65": li.is_prop_65,
        "distributor_order_id": li.distributor_order_id,
        # Set only when this line was added by expanding a kit into its components (see
        # purchase_orders_services.add_cart_item) -- lets the FE group/label "these lines came
        # from kit X" instead of showing unrelated-looking parts. None for a normal add.
        "kit_source": (
            {
                "provider_part_id": li.kit_source_provider_part_id,
                "part_number": (
                    li.kit_source_provider_part.master_part.part_number
                    if li.kit_source_provider_part and li.kit_source_provider_part.master_part
                    else None
                ),
                "description": (
                    li.kit_source_provider_part.master_part.description
                    if li.kit_source_provider_part and li.kit_source_provider_part.master_part
                    else None
                ),
            }
            if li.kit_source_provider_part_id
            else None
        ),
    }


def _serialize_distributor_order(pdo: src_models.PurchaseOrderDistributorOrder) -> typing.Dict:
    return {
        "id": pdo.id,
        "distributor_order_number": pdo.distributor_order_number,
        "warehouse_code": pdo.warehouse_code,
        "status": pdo.status,
        "status_name": pdo.status_name,
        "tracking_numbers": pdo.tracking_numbers,
        "carrier": pdo.carrier,
    }


def _serialize_invoice(inv: src_models.PurchaseOrderInvoice) -> typing.Dict:
    return {
        "id": inv.id,
        "invoice_number": inv.invoice_number,
        "invoice_date": inv.invoice_date.isoformat() if inv.invoice_date else None,
        "distributor_order_number": inv.distributor_order_number,
        "website_order_number": inv.website_order_number,
        "total_price": _decimal_to_float(inv.total_price),
        "freight": _decimal_to_float(inv.freight),
        "discount_amount": _decimal_to_float(inv.discount_amount),
        "paid_amount": _decimal_to_float(inv.paid_amount),
        "amount_due": _decimal_to_float(inv.amount_due),
        # [{ship_method, tracking_number}] — one entry per package; an invoice commonly ships
        # as more than one.
        "tracking": inv.tracking,
        "line_items": inv.line_items,
        "comments": inv.comments,
    }


def _po_fulfillment_channel(po: src_models.PurchaseOrder) -> str:
    """
    'api' | 'email' | 'edi' — how this PO was (or will be) placed.

    Read off the account's own order_method_name rather than constructing a real adapter via
    orders.registry.get_adapter() (which this PO's order_account may not even resolve
    credentials for anymore, e.g. after a later credential change — the stored
    order_method_name is what's authoritative for "how was/will this PO be placed", independent
    of whether the adapter can be constructed right now). Falls back to resolving the
    connection's implicit default account when po.order_account is null, same convention as
    order_account_label above.

    OrderMethod only distinguishes "use the integration" from "email a rep", so an API-channel
    account then asks the registry what that distributor's integration actually IS: Rough
    Country places orders by writing EDI files to an FTP mailbox, which behaves differently
    enough from an HTTP API that the FE has to be able to tell them apart — submitting delivers
    a document, and confirmation arrives separately, hours later.
    """
    account = (
        po.order_account if po.order_account_id else credentials_helper.get_default_order_account(po.company_provider)
    )
    method = account.order_method_name.lower() if account else "api"
    if method == "email":
        return "email"
    return order_registry.fulfillment_channel_for_kind(po.company_provider.provider.kind)


def _fulfillment_channels_by_po_id(
    pos: typing.List[src_models.PurchaseOrder],
) -> typing.Dict[int, str]:
    """
    Bulk form of _po_fulfillment_channel for a whole page of POs, same 'api' | 'email' | 'edi'
    result per PO. The per-PO helper falls back to credentials_helper.get_default_order_account() for
    POs with no explicit order_account, which is one query each — fine for a single PO detail
    response, an N+1 over the up-to-200 rows of list_purchase_orders. Here the default accounts
    for every connection the page touches are fetched in one narrow .values() query instead, and
    POs that DO name an account read it off the select_related("order_account") row.
    """
    default_method_by_cp_id: typing.Dict[int, str] = {}
    cp_ids = {po.company_provider_id for po in pos if not po.order_account_id}
    if cp_ids:
        default_rows = src_models.CompanyProviderOrderAccount.objects.filter(
            company_provider_id__in=cp_ids, is_default=True, active=True
        ).values("company_provider_id", "order_method_name")
        for row in default_rows:
            default_method_by_cp_id.setdefault(row["company_provider_id"], row["order_method_name"])

    # Provider kind per connection, for the API-channel branch below — one query for the whole
    # page rather than walking po.company_provider.provider on every row.
    kind_by_cp_id: typing.Dict[int, int] = {}
    all_cp_ids = {po.company_provider_id for po in pos}
    if all_cp_ids:
        for row in src_models.CompanyProviders.objects.filter(id__in=all_cp_ids).values("id", "provider__kind"):
            kind_by_cp_id[row["id"]] = row["provider__kind"]

    channels: typing.Dict[int, str] = {}
    for po in pos:
        if po.order_account_id:
            method = po.order_account.order_method_name
        else:
            method = default_method_by_cp_id.get(po.company_provider_id)
        if (method or "").lower() == "email":
            channels[po.id] = "email"
            continue
        kind = kind_by_cp_id.get(po.company_provider_id)
        channels[po.id] = order_registry.fulfillment_channel_for_kind(kind) if kind is not None else "api"
    return channels


def _serialize_purchase_order(
    po: src_models.PurchaseOrder,
    include_line_items: bool = True,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
) -> typing.Dict:
    provider = po.company_provider.provider
    result = {
        "id": po.id,
        "po_number": po.po_number,
        "status": po.status,
        "status_name": po.status_name,
        "source": po.source,
        "source_name": po.source_name,
        "company_provider_id": po.company_provider_id,
        "provider_kind_name": provider.kind_name,
        "provider_name": provider.name,
        # Which of this connection's order accounts the PO is placed through (see
        # PurchaseOrder.order_account's docstring) — null/"Default" for the connection's
        # implicit default account, which is what the overwhelming majority of POs use. Lets a
        # cart view spanning more than one account for the same distributor label its groups
        # (e.g. "Keystone — Dropship · 2 items") instead of only showing the distributor name.
        "order_account_id": po.order_account_id,
        "order_account_label": po.order_account.label if po.order_account_id else "Default",
        # 'api' | 'email' | 'edi' — see _po_fulfillment_channel. Lets the FE show an "Emailed to
        # distributor" tag distinct from a real API-confirmed order without hardcoding which
        # distributor kinds are email-based (that's a per-order-account choice, not fixed per
        # distributor).
        "fulfillment_channel": _po_fulfillment_channel(po),
        "group_id": po.group_id,
        # Human-readable label for the cross-distributor checkout this PO belongs to (see
        # PurchaseOrderGroup.reference) — None for a PO submitted on its own (group_id is also
        # None then) or for a group created without one.
        "group_reference": po.group.reference if po.group_id else None,
        # Single joined display string built from the same ship_to_* fields as the structured
        # object below — for PO-history list/table views that want one column, not a nested
        # object.
        "recipient": _build_recipient_line(po),
        "ship_to": {
            "name": po.ship_to_name,
            "attention": po.ship_to_attention,
            "address1": po.ship_to_address1,
            "address2": po.ship_to_address2,
            "city": po.ship_to_city,
            "state": po.ship_to_state,
            "postal_code": po.ship_to_postal_code,
            "country": po.ship_to_country,
            "phone": po.ship_to_phone,
            "ship_to_my_shop": po.ship_to_is_shop_address,
            # "valid" | "corrected" | "unverified", or None when the address never went
            # through POST /api/address/validate/ (saved location, ship-to-my-shop, or an
            # older client) -- see src.enums.AddressValidationStatus.
            "validation_status": address_services.status_to_api_from_value(po.ship_to_validation_status),
        }
        if po.ship_to_address1
        else None,
        "ship_method": _resolve_ship_method_label(po),
        "subtotal": _decimal_to_float(po.subtotal),
        "estimated_shipping": _decimal_to_float(po.estimated_shipping),
        "total": _decimal_to_float(po.total),
        # Distributor's own quoted grand total and order-level fees (e.g. a dropship fee) from
        # the last quote — informational; subtotal/total above stay authoritative for billing.
        "distributor_quoted_total": _decimal_to_float(po.distributor_quoted_total),
        "fees": po.fees,
        # Grouped shipment breakdown from the last quote — one entry per distinct (warehouse,
        # in-stock-vs-backordered) group, each with its own items list and priced, ID-bearing
        # ship_options (see PurchaseOrder.shipments). This is what the FE's shipping-method
        # picker reads (one radio-group per shipment); use POST .../shipments/select/ to change
        # a shipment's selected_ship_option_id before submitting. Kept separate from
        # ``line_items`` below — neither needs to be reconstructed from the other.
        "shipments": po.shipments,
        "error_message": po.error_message,
        "notes": po.notes,
        # Customer-facing PO name/reference, set optionally at submit time (see
        # submit_purchase_order's po_name param) — sent to the distributor as ITS po_number
        # field instead of our own po_number above (see base.resolve_po_number).
        "po_name": po.po_name,
        "quoted_at": po.quoted_at.isoformat() if po.quoted_at else None,
        "quote_is_stale": (_quote_is_stale(po) if po.status == src_enums.PurchaseOrderStatus.QUOTED.value else None),
        "submitted_at": po.submitted_at.isoformat() if po.submitted_at else None,
        "created_at": po.created_at.isoformat(),
        "updated_at": po.updated_at.isoformat(),
        # Flat, quick-reference version of distributor_orders[].distributor_order_number below
        # — for a list/table view that wants one column instead of reaching into the nested
        # array. None until a submit has actually created at least one PurchaseOrderDistributorOrder
        # row (see purchase_order_jobs._run_submit). Comma-joined on the rare case a single PO
        # split into more than one genuinely separate distributor order number (Meyer only —
        # Turn14/Keystone's own multi-warehouse orders still carry a single order number).
        "distributor_order_number": ", ".join(
            pdo.distributor_order_number for pdo in po.distributor_orders.all() if pdo.distributor_order_number
        )
        or None,
        "distributor_orders": [_serialize_distributor_order(pdo) for pdo in po.distributor_orders.all()],
        # Distributor-issued invoices (see PurchaseOrderInvoice) — only populated for
        # distributors whose adapter supports it (currently Turn14) and only once items
        # actually ship, so this is commonly empty right after submit and fills in/grows over
        # the PO's lifetime as a status-check job polls (POST .../refresh-status/).
        "invoices": [_serialize_invoice(inv) for inv in po.invoices.all().order_by("-invoice_date")],
    }
    if include_line_items:
        shipments_by_id = {s["id"]: s for s in (po.shipments or [])}
        result["line_items"] = [
            _serialize_line_item(li, shipments_by_id)
            for li in po.line_items.select_related(
                "provider_part__master_part__brand", "kit_source_provider_part__master_part"
            ).all()
        ]
        result["item_count"] = sum(li["quantity"] for li in result["line_items"])
    return _add_space_fields(result, po.space_id, scope)


def _serialize_purchase_order_list_item(
    po: src_models.PurchaseOrder,
    distributor_order_status_name: typing.Optional[str] = None,
    fulfillment_channel: str = "api",
    scope: typing.Optional[spaces_services.SpaceScope] = None,
    tracked: bool = False,
) -> typing.Dict:
    """
    Lean row shape for GET /purchase-orders/ (the order-history table) -- exactly the columns
    that view renders (internal ref #, PO, distributor, status, recipient, ship method, total,
    placed) plus a few free identifiers (id, company_provider_id/provider_kind_name) needed for
    row navigation and the distributor filter dropdown. Deliberately doesn't reuse
    _serialize_purchase_order: that pulls in line_items, the full shipments/fees blobs,
    distributor_orders (whose raw_response/processed_order columns can now be large -- Keystone's
    full GetOrderHistory dump, Premier's full order + tracking, Turn14's orders/po lookup -- see
    confirmed_purchase_order_sync), and a per-PO invoices query, none of which this table shows.

    ``distributor_order_status_name`` is the distributor's own raw order status (see
    PurchaseOrderDistributorOrder.distributor_order_status_name) -- distinct from status/
    status_name above, which is our internal fulfillment lifecycle -- passed in by
    list_purchase_orders from a separate lean query rather than a prefetch, for the same
    heavy-columns reason. None when this PO has no distributor order yet, or hasn't been
    refreshed (only Turn14 currently translates this field).

    ``fulfillment_channel`` is the same 'api' | 'email' value the PO detail and confirmed-details
    responses carry (see _po_fulfillment_channel), resolved in bulk by
    _fulfillment_channels_by_po_id rather than per row. On this table it's what separates a row
    whose status came back from the distributor's API from one that was merely emailed to a rep —
    an emailed PO sits at SUBMITTED with no distributor_order_status_name and no ship_method
    indefinitely, which reads as a stuck API order unless the channel is shown.
    """
    provider = po.company_provider.provider
    row = {
        "id": po.id,
        "po_number": po.po_number,
        "po_name": po.po_name,
        "status": po.status,
        "status_name": po.status_name,
        "distributor_order_status_name": distributor_order_status_name,
        "fulfillment_channel": fulfillment_channel,
        "company_provider_id": po.company_provider_id,
        "provider_kind_name": provider.kind_name,
        "provider_name": provider.name,
        "recipient": _build_recipient_line(po),
        "ship_method": _resolve_ship_method_label(po),
        "total": _decimal_to_float(po.total),
        "submitted_at": po.submitted_at.isoformat() if po.submitted_at else None,
        "created_at": po.created_at.isoformat(),
    }
    if tracked:
        row.update(_tracking_row_fields(po))
    return _add_space_fields(row, po.space_id, scope)


# -- Cart -----------------------------------------------------------------------------------


def _resolve_user_profile_id(user_id: typing.Optional[int]) -> typing.Optional[int]:
    if not user_id:
        return None
    profile = src_models.UserProfile.objects.filter(user_id=user_id).first()
    return profile.id if profile else None


def _get_company_provider(
    company_id: int,
    provider_id: int,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
    space_id: typing.Optional[int] = None,
) -> src_models.CompanyProviders:
    """
    Resolve this company's connection (CompanyProviders) to a distributor, from the
    distributor's public catalog id (Providers.id — what part-detail responses expose as
    provider_id, and what the FE naturally has on hand). Raises if not connected.

    Deliberately does NOT gate on ordering support here — order_registry.supports_ordering(kind)
    only answers "is a real, distributor-specific API adapter registered for this kind at all,"
    which is wrong for a connection ordering through the Email channel instead (a
    CompanyProviderOrderAccount.order_method=EMAIL account is usable regardless of whether the
    kind has any API adapter — confirmed live: an A-Tech connection with Email ordering
    configured was rejected here with "A-Tech does not support in-app ordering yet." even though
    it's fully order-ready). See add_cart_item, which checks order_registry.get_adapter(cp,
    order_account) for the actually-resolved account instead, once _resolve_order_account has
    run — that's the only check that knows whether THIS connection, through whichever account
    ends up being used, can really place an order.

    Flagged companies (``scope.enabled``) resolve the connection the write space uses for the distributor
    (``spaces.feeds_for``: the company's own, a shared one or the space's own feed tenant's), active ones only;
    everyone else gets the company's own connection, exactly as before.
    """
    if scope is not None and scope.enabled and space_id is not None:
        cp = spaces_services.feeds_for(space_id).get(provider_id)
        if cp is not None:
            cp = src_models.CompanyProviders.objects.select_related("provider").get(id=cp.id)
    else:
        cp = (
            src_models.CompanyProviders.objects.filter(company_id=company_id, provider_id=provider_id)
            .select_related("provider")
            .first()
        )
    if not cp:
        if direct_brands_services.is_direct_brand_provider(provider_id):
            raise PurchaseOrderServiceError(
                "Access to this brand is not active for your company.",
                error_code=direct_brands_services.ERROR_ACCESS_REQUIRED,
            )
        raise PurchaseOrderServiceError("This distributor isn't connected for your company.")
    if cp.paused_at is not None:
        # Paused for plan limits (see plan_lifecycle): reuse the plan-limit 402 mapping.
        raise PurchaseOrderServiceError(
            "This distributor is paused on your plan. Upgrade to reactivate it.",
            error_code=billing_services.PLAN_LIMIT_ERROR_CODE,
        )
    return cp


def _resolve_order_account(
    cp: src_models.CompanyProviders, order_account_id: typing.Optional[int]
) -> typing.Optional[src_models.CompanyProviderOrderAccount]:
    """
    None means "use this connection's implicit default account" (see
    src.integrations.credentials.get_order_credentials) — what every caller meant before
    multi-account support existed, and still correct for the overwhelming majority of
    connections, which only ever have one account. A non-null ``order_account_id`` must name an
    active CompanyProviderOrderAccount belonging to this exact connection.
    """
    if not order_account_id:
        return None
    account = cp.order_accounts.filter(id=order_account_id, active=True).first()
    if not account:
        raise PurchaseOrderServiceError("Order account not found for this distributor connection.")
    return account


def _ensure_account_in_space(
    scope: spaces_services.SpaceScope,
    cp: src_models.CompanyProviders,
    order_account: typing.Optional[src_models.CompanyProviderOrderAccount],
    space_id: int,
) -> None:
    """
    Flagged companies only (AC-41): the account the order goes through must be used by the space. None means
    the connection's implicit default account, which is held to the same rule; a connection with no default
    account is used by its owner space only.
    """
    if not scope.enabled:
        return
    account = order_account or credentials_helper.get_default_order_account(cp)
    owner_space_id = spaces_services.owner_space_id_of_connection(cp, scope.main_space_id)
    if account is None:
        used_by = [owner_space_id]
    else:
        used_by = spaces_services.order_account_space_ids(account, owner_space_id)
    if space_id not in used_by:
        label = account.label if account else "the default account"
        raise spaces_services.SpaceError(
            "{} is not used by {}. An admin can add it under Integrations > {} > Used by.".format(
                label, scope.space_names.get(space_id, "this space"), cp.provider.name
            ),
            ERROR_ORDER_ACCOUNT_NOT_IN_SPACE,
        )


_PREFETCHED_ACCOUNTS_ATTR = "active_order_accounts_prefetched"


def _active_accounts_prefetch() -> Prefetch:
    """Prefetch of every connection's active order accounts (default first) with their spaces, so a list of
    connections reads them in two queries."""
    return Prefetch(
        "order_accounts",
        queryset=src_models.CompanyProviderOrderAccount.objects.filter(active=True)
        .prefetch_related("spaces")
        .order_by("-is_default", "created_at"),
        to_attr=_PREFETCHED_ACCOUNTS_ATTR,
    )


def _active_accounts(cp: src_models.CompanyProviders) -> typing.List[src_models.CompanyProviderOrderAccount]:
    """The connection's active accounts, default first: from the prefetch when there is one, else queried."""
    prefetched = getattr(cp, _PREFETCHED_ACCOUNTS_ATTR, None)
    if prefetched is not None:
        return prefetched
    return list(cp.order_accounts.filter(active=True).prefetch_related("spaces").order_by("-is_default", "created_at"))


def _serialize_order_accounts(cp: src_models.CompanyProviders) -> typing.List[typing.Dict]:
    """
    Every account this connection can order through, for the "choose which account" picker at
    add-to-cart time (see add_cart_item's ``order_account_id``): the default account (whatever
    was entered through the connection's normal "Ordering" section) first, then any additional
    named accounts. ``is_default`` marks whichever one get_order_credentials would actually pick
    when no account is specified — purely informational, not needed to place an order via the
    default (leave ``order_account_id`` unset for that).
    """
    accounts = _active_accounts(cp)
    return [{"id": account.id, "label": account.label, "is_default": account.is_default} for account in accounts]


def _accounts_for_scope(
    scope: spaces_services.SpaceScope, cp: src_models.CompanyProviders
) -> typing.Tuple[typing.List[typing.Dict], bool]:
    """_serialize_order_accounts limited to the accounts used by the scope's spaces, each + ``space_ids``
    (the spaces that use it, among the ones the caller can see). Also whether the connection has any active
    account at all (so "the space uses none of them" needs no further query)."""
    owner_space_id = spaces_services.owner_space_id_of_connection(cp, scope.main_space_id)
    shown = set(scope.list_space_ids)
    visible = set(scope.visible_space_ids)
    rows = []
    accounts = _active_accounts(cp)
    for account in accounts:
        used_by = spaces_services.order_account_space_ids(account, owner_space_id)
        if shown.intersection(used_by):
            rows.append(
                {
                    "id": account.id,
                    "label": account.label,
                    "is_default": account.is_default,
                    "space_ids": [space_id for space_id in used_by if space_id in visible],
                }
            )
    return rows, bool(accounts)


def _cart_queryset(company_id: int, space_ids: typing.Optional[typing.List[int]]):
    """
    POs that still belong to the "cart" world, as opposed to order history: never-submitted
    DRAFT/QUOTED carts, AND any FAILED PO regardless of whether the failure ever actually
    reached the distributor. A failed submission is never treated as "an order" here, even when
    the distributor genuinely rejected it — from the user's perspective nothing real happened,
    so it stays actionable (requote-and-resubmit, or discard_purchase_order) in the same place
    a never-submitted cart item is, rather than cluttering order history with something that
    didn't go through. Adding a new item for that distributor reuses/reverts this same FAILED
    row back to DRAFT exactly like it already does for a stale QUOTED cart (see
    _get_or_create_draft / _revert_to_draft) — a fresh cart edit implicitly means "never mind,
    starting over." DISCARDED is deliberately excluded — once a user discards a PO it's a dead
    end, never resurrected as a draft.

    ``space_ids`` limits it to those spaces; None means every space of the company (a company
    without the multi_spaces flag, or an object lookup that checks the space itself afterwards).
    """
    qs = src_models.PurchaseOrder.objects.filter(
        company_id=company_id,
        status__in=[
            src_enums.PurchaseOrderStatus.DRAFT.value,
            src_enums.PurchaseOrderStatus.QUOTED.value,
            src_enums.PurchaseOrderStatus.FAILED.value,
        ],
    )
    if space_ids is not None:
        qs = qs.filter(space_id__in=space_ids)
    return qs


def _revert_to_draft(po: src_models.PurchaseOrder) -> None:
    """
    Un-quotes a cart whose contents just changed (item added/edited/removed) — status drops
    back to DRAFT and the previous quote's numbers are cleared so the FE never shows shipping
    options/totals that no longer match what's actually in the cart; a fresh review is required
    before it can be submitted again. ship_to/ship_method are left alone since they're still a
    reasonable default for the next review.
    """
    po.status = src_enums.PurchaseOrderStatus.DRAFT.value
    po.status_name = src_enums.PurchaseOrderStatus.DRAFT.name
    po.quote_raw_response = None
    po.quoted_at = None
    po.subtotal = None
    po.estimated_shipping = None
    po.total = None
    po.error_message = None
    po.save(
        update_fields=[
            "status",
            "status_name",
            "quote_raw_response",
            "quoted_at",
            "subtotal",
            "estimated_shipping",
            "total",
            "error_message",
            "updated_at",
        ]
    )
    po.line_items.update(
        shipments=None,
        promotions=None,
        warehouse_code=None,
        quantity_confirmed=None,
        quantity_backordered=None,
        quantity_not_orderable=None,
        manufacturer_esd=None,
    )


def _get_or_create_draft(
    company_id: int,
    user_id: typing.Optional[int],
    cp: src_models.CompanyProviders,
    order_account: typing.Optional[src_models.CompanyProviderOrderAccount],
    space_id: int,
) -> src_models.PurchaseOrder:
    """
    Each (space, company_provider, order_account) triple has its own independent open draft — items
    added under two different accounts of the same distributor never land in the same cart (see
    PurchaseOrder.order_account's docstring and its two open-draft uniqueness constraints).
    """
    existing = (
        _cart_queryset(company_id, [space_id])
        .filter(company_provider=cp, order_account=order_account)
        .order_by("-created_at")
        .first()
    )
    if existing:
        if existing.status != src_enums.PurchaseOrderStatus.DRAFT.value:
            _revert_to_draft(existing)
        return existing

    created_by_id = _resolve_user_profile_id(user_id)
    try:
        with transaction.atomic():
            po, _created = src_models.PurchaseOrder.objects.get_or_create(
                company_id=company_id,
                space_id=space_id,
                company_provider=cp,
                order_account=order_account,
                status=src_enums.PurchaseOrderStatus.DRAFT.value,
                defaults={
                    "status_name": src_enums.PurchaseOrderStatus.DRAFT.name,
                    "source": src_enums.PurchaseOrderSource.STAFF_MANUAL.value,
                    "source_name": src_enums.PurchaseOrderSource.STAFF_MANUAL.name,
                    "created_by_id": created_by_id,
                },
            )
    except IntegrityError:
        po = src_models.PurchaseOrder.objects.get(
            company_id=company_id,
            space_id=space_id,
            company_provider=cp,
            order_account=order_account,
            status=src_enums.PurchaseOrderStatus.DRAFT.value,
        )
    return po


def _add_or_increment_line_item(
    po: src_models.PurchaseOrder,
    pricing_company_id: typing.Optional[int],
    provider_part: src_models.ProviderPart,
    quantity: int,
    kit_source_provider_part: typing.Optional[src_models.ProviderPart] = None,
) -> None:
    """
    One (purchase_order, provider_part) line item: increments quantity if already in the cart,
    creates it otherwise. Must be called inside a transaction.atomic() block by the caller (see
    add_cart_item) -- shared between adding a single part directly and adding each component of
    an expanded kit, so both go through the identical select_for_update/create-or-increment path.
    """
    pricing = (
        src_models.ProviderPartCompanyPricing.objects.filter(
            provider_part=provider_part, company_id=pricing_company_id
        ).first()
        if pricing_company_id is not None
        else None
    )
    unit_cost = pricing.cost if pricing else None

    li = (
        src_models.PurchaseOrderLineItem.objects.select_for_update()
        .filter(purchase_order=po, provider_part=provider_part)
        .first()
    )
    if li:
        li.quantity += quantity
        if unit_cost is not None:
            li.unit_cost = unit_cost
            li.line_total = unit_cost * li.quantity
        # A line item already in the cart keeps whatever kit_source it was first created with --
        # e.g. if a component was already added standalone, then later pulled in by a kit, it
        # stays a standalone line (not silently relabeled as kit-sourced) since its identity as
        # "a real request for this part" predates the kit add.
        li.save(update_fields=["quantity", "unit_cost", "line_total", "updated_at"])
    else:
        src_models.PurchaseOrderLineItem.objects.create(
            purchase_order=po,
            provider_part=provider_part,
            kit_source_provider_part=kit_source_provider_part,
            quantity=quantity,
            unit_cost=unit_cost,
            line_total=(unit_cost * quantity) if unit_cost is not None else None,
            status=src_enums.PurchaseOrderLineItemStatus.PENDING.value,
            status_name=src_enums.PurchaseOrderLineItemStatus.PENDING.name,
        )


def add_cart_item(
    company_id: int,
    scope: spaces_services.SpaceScope,
    user_id: typing.Optional[int],
    provider_id: int,
    master_part_id: int,
    quantity: int,
    order_account_id: typing.Optional[int] = None,
) -> typing.Dict:
    """
    ``provider_id`` and ``master_part_id`` are exactly what GET /parts/<id>/ already exposes
    per provider row (providers[].provider_id and the part's own id) — the FE never needs to
    know about internal CompanyProviders/ProviderPart row ids to add something to a cart.

    ``order_account_id``, when given, must be one of this connection's additional named order
    accounts (see GET .../purchase-orders/capabilities/'s ``order_accounts`` list) — leave unset
    to use the connection's implicit default account, which is what the overwhelming majority of
    connections (a single account) mean anyway. The account is decided once, here, at
    add-to-cart time: each (company_provider, order_account) pair gets its own independent open
    draft (see _get_or_create_draft), so items added under two different accounts never mix into
    the same cart/quote/order. Use set_cart_order_account to move an already-created draft to a
    different account instead of removing and re-adding every item.

    A kit ProviderPart (provider_part.is_kit) is never added to the cart as its own line item --
    its components (ProviderPartKitComponent) are added instead, each at
    requested_quantity * that component's own kit quantity, tagged with kit_source_provider_part
    for traceability. See ProviderPartKitComponent's docstring for why: neither Keystone's quote
    nor its order-submit call can handle a kit VCPN cleanly, confirmed live, so the kit's own
    VCPN must never reach that far in the first place.
    """
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)

    # The space the cart belongs to (raises space_required / space_access_denied); main for an unflagged company.
    space_id = spaces_services.write_space(scope)

    if not provider_id:
        raise PurchaseOrderServiceError("provider_id is required.")
    if not master_part_id:
        raise PurchaseOrderServiceError("master_part_id is required.")
    if not isinstance(quantity, int) or quantity <= 0:
        raise PurchaseOrderServiceError("Quantity must be a positive integer.")

    cp = _get_company_provider(company_id, provider_id, scope, space_id)
    direct_brands_services.require_active_access(cp, master_part_id)
    order_account = _resolve_order_account(cp, order_account_id)
    _ensure_account_in_space(scope, cp, order_account, space_id)
    if order_registry.get_adapter(cp, order_account) is None:
        raise PurchaseOrderServiceError(order_registry.get_adapter_unavailable_reason(cp, order_account))

    provider_part = src_models.ProviderPart.objects.filter(
        master_part_id=master_part_id, provider_id=provider_id
    ).first()
    if not provider_part:
        raise PurchaseOrderServiceError("Part not found for this distributor.")

    po = _get_or_create_draft(company_id, user_id, cp, order_account, space_id)

    with transaction.atomic():
        if provider_part.is_kit:
            kit_components = list(provider_part.kit_components.select_related("component_part").all())
            if not kit_components:
                raise PurchaseOrderServiceError("This kit's components aren't available to order individually yet.")
            for component in kit_components:
                _add_or_increment_line_item(
                    po,
                    direct_brands_services.pricing_company_id(cp),
                    component.component_part,
                    quantity * component.quantity,
                    kit_source_provider_part=provider_part,
                )
        else:
            _add_or_increment_line_item(po, direct_brands_services.pricing_company_id(cp), provider_part, quantity)

    return get_cart(company_id, scope)


def update_cart_item(
    company_id: int, scope: spaces_services.SpaceScope, line_item_id: int, quantity: int
) -> typing.Dict:
    if not isinstance(quantity, int) or quantity <= 0:
        raise PurchaseOrderServiceError("Quantity must be a positive integer.")

    li = (
        src_models.PurchaseOrderLineItem.objects.filter(
            id=line_item_id, purchase_order_id__in=_cart_queryset(company_id, None).values("id")
        )
        .select_related("purchase_order")
        .first()
    )
    if not li:
        raise PurchaseOrderServiceError("Cart item not found.")
    spaces_services.ensure_visible(scope, li.purchase_order.space_id)

    li.quantity = quantity
    if li.unit_cost is not None:
        li.line_total = li.unit_cost * quantity
    li.save(update_fields=["quantity", "line_total", "updated_at"])
    if li.purchase_order.status != src_enums.PurchaseOrderStatus.DRAFT.value:
        _revert_to_draft(li.purchase_order)
    return get_cart(company_id, scope)


def remove_cart_item(company_id: int, scope: spaces_services.SpaceScope, line_item_id: int) -> typing.Dict:
    li = (
        src_models.PurchaseOrderLineItem.objects.filter(
            id=line_item_id, purchase_order_id__in=_cart_queryset(company_id, None).values("id")
        )
        .select_related("purchase_order")
        .first()
    )
    if not li:
        raise PurchaseOrderServiceError("Cart item not found.")
    po = li.purchase_order
    spaces_services.ensure_visible(scope, po.space_id)
    li.delete()
    if po.status != src_enums.PurchaseOrderStatus.DRAFT.value:
        _revert_to_draft(po)
    return get_cart(company_id, scope)


def set_cart_order_account(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int, order_account_id: typing.Optional[int]
) -> typing.Dict:
    """
    Moves an existing cart-side PO to a different order account of the SAME connection — lets a
    user fix "added to the wrong account" without removing and re-adding every line item. Pass
    ``order_account_id=None`` to move it back to the connection's implicit default account.

    Only valid while the PO is still cart-side (see _cart_queryset) — once submitted, the
    account it was placed through is fixed for good. Reverts a QUOTED/FAILED cart back to DRAFT
    (same as update_cart_item/remove_cart_item) since a quote priced against the OLD account
    means nothing once the account backing it changes; a fresh review/quote is required.
    """
    po = _cart_queryset(company_id, None).filter(id=purchase_order_id).select_related("company_provider").first()
    if not po:
        raise PurchaseOrderServiceError("Cart not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    direct_brands_services.require_active_access(po.company_provider)

    order_account = _resolve_order_account(po.company_provider, order_account_id)
    _ensure_account_in_space(scope, po.company_provider, order_account, po.space_id)
    if order_account == po.order_account:
        return get_cart(company_id, scope)

    conflict = (
        _cart_queryset(company_id, [po.space_id])
        .filter(company_provider=po.company_provider, order_account=order_account)
        .exclude(id=po.id)
        .exists()
    )
    if conflict:
        label = order_account.label if order_account else "the default account"
        raise PurchaseOrderServiceError("You already have an open cart for {} — remove its items first.".format(label))

    po.order_account = order_account
    po.save(update_fields=["order_account", "updated_at"])
    if po.status != src_enums.PurchaseOrderStatus.DRAFT.value:
        _revert_to_draft(po)
    return get_cart(company_id, scope)


def get_cart(company_id: int, scope: spaces_services.SpaceScope) -> typing.Dict:
    drafts = (
        _cart_queryset(company_id, _list_space_ids(scope))
        .select_related("company_provider__provider", "group", "order_account")
        .prefetch_related("line_items__provider_part__master_part__brand", "distributor_orders")
        .order_by("company_provider__provider__name")
    )
    serialized = [_serialize_purchase_order(po, scope=scope) for po in drafts]
    # Only carts that actually have line items count toward the badge/review flow — an empty
    # DRAFT can exist momentarily (e.g. after removing the last item) without being "active".
    active = [po for po in serialized if po["line_items"]]
    return {
        "purchase_orders": active,
        "item_count": sum(po["item_count"] for po in active),
    }


# -- Review / checkout ------------------------------------------------------------------------


def review_cart(
    company_id: int,
    scope: spaces_services.SpaceScope,
    user_id: typing.Optional[int],
    ship_to: typing.Dict,
    purchase_order_ids: typing.Optional[typing.List[int]] = None,
    purchase_order_id: typing.Optional[int] = None,
    group_reference: typing.Optional[str] = None,
    ship_methods: typing.Optional[typing.Dict[str, str]] = None,
    shipping_method_id: typing.Optional[str] = None,
) -> typing.Dict:
    """
    ``ship_methods``: optional {purchase_order_id (as string): shipping_method_code}. Method
    codes are distributor-specific (see GET .../shipping-methods/?company_provider_id=), so
    this is keyed per-PO rather than a single value on ``ship_to`` — a cross-distributor
    checkout can legitimately want UPS Ground from one distributor and a different carrier's
    equivalent from another. Omit a PO's entry (or the whole map) to use that distributor's
    own default/cheapest pick.

    A few aliases are accepted for convenience since they're reasonable shapes a caller might
    reach for: ``ship_to.address`` for ``ship_to.address1`` (single-line address forms are
    common), ``purchase_order_id`` (singular) for a one-element ``purchase_order_ids``, and
    ``shipping_method_id`` (singular) for a one-entry ``ship_methods`` map — the last one only
    applies when exactly one PO is being reviewed, since a single method id can't sensibly
    apply across distributors with different method-code namespaces.

    ``ship_to.validation_status`` ("valid" / "corrected" / "unverified") is the answer from
    POST /api/address/validate/ that the user chose to proceed with. Optional and never
    enforced — an unrecognized or absent value simply stores NULL, which is why a client that
    doesn't call /validate at all (or a ship-to taken from a saved location) keeps working
    unchanged.
    """
    # Ordering is off for the plan (Scout, so also a downgraded company) -- same 402 gate as
    # add_cart_item / submit_purchase_order. Quoting and shipping selection call the distributor, so
    # they are refused up front; reading order history and the cart stays open.
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)

    ship_to = dict(ship_to or {})
    if not ship_to.get("address1") and ship_to.get("address"):
        ship_to["address1"] = ship_to["address"]

    missing = [f for f in _REQUIRED_SHIP_TO_FIELDS if not ship_to.get(f)]
    if missing:
        raise PurchaseOrderServiceError("Missing required ship-to field(s): {}.".format(", ".join(missing)))

    # Recorded, not enforced: address validation is advisory and the user is always allowed
    # through, so an unknown/missing value is stored as NULL rather than rejected.
    validation_status = address_services.status_from_api(ship_to.get("validation_status"))

    if not purchase_order_ids and purchase_order_id:
        purchase_order_ids = [purchase_order_id]

    ship_methods = dict(ship_methods or {})
    if shipping_method_id and not ship_methods and purchase_order_ids and len(purchase_order_ids) == 1:
        ship_methods[str(purchase_order_ids[0])] = shipping_method_id

    # DRAFT (never quoted), FAILED (a previous quote attempt failed), or QUOTED (already
    # reviewed once) are all picked up and freshly re-quoted from scratch with whatever
    # ship_to/ship_method was just submitted. Review must be safe to call again on something
    # already reviewed — e.g. the user edited the ship-to address, or just wants current
    # pricing — rather than silently treating "already quoted" as "nothing to do" (which used
    # to raise "No cart items to review" on a cart that's entirely already-quoted, even though
    # a perfectly valid line item existed).
    if purchase_order_ids:
        qs = _cart_queryset(company_id, None).filter(line_items__isnull=False, id__in=purchase_order_ids)
    else:
        # No ids: the carts of the write space (raises space_required / space_access_denied); every cart
        # for a company without the flag.
        qs = _cart_queryset(company_id, [spaces_services.write_space(scope)] if scope.enabled else None).filter(
            line_items__isnull=False
        )
    purchase_orders = list(qs.distinct())
    for po in purchase_orders:
        spaces_services.ensure_visible(scope, po.space_id)
    if scope.enabled and len({po.space_id for po in purchase_orders}) > 1:
        raise spaces_services.SpaceError(
            "These carts belong to different spaces. Review one space at a time.", ERROR_MIXED_SPACES
        )
    if not purchase_orders:
        raise PurchaseOrderServiceError("No cart items to review.")
    # Before any quote: a distributor is not asked for a price on an account the space does not use.
    for po in purchase_orders:
        _ensure_account_in_space(scope, po.company_provider, po.order_account, po.space_id)

    created_by_id = _resolve_user_profile_id(user_id)
    group = src_models.PurchaseOrderGroup.objects.create(
        company_id=company_id, created_by_id=created_by_id, reference=group_reference
    )

    # Quoting is called synchronously (see run_quote_synchronously's docstring for why this is
    # safe to do inline, unlike submit) — for a single-distributor cart this is one real HTTP
    # round-trip to that distributor; for a multi-distributor group it's currently sequential
    # (one distributor at a time). Revisit with a thread pool if/when that latency matters —
    # not worth the complexity while Turn14 is the only live adapter.
    results = []
    for po in purchase_orders:
        po.group = group
        po.ship_to_name = ship_to["name"]
        po.ship_to_attention = ship_to.get("attention")
        po.ship_to_address1 = ship_to["address1"]
        po.ship_to_address2 = ship_to.get("address2")
        po.ship_to_city = ship_to["city"]
        po.ship_to_state = ship_to["state"]
        po.ship_to_postal_code = ship_to["postal_code"]
        po.ship_to_country = ship_to["country"]
        po.ship_to_phone = ship_to.get("phone")
        # Passed straight through to Turn14 as recipient.is_shop_address (see
        # _ship_to_from_purchase_order / turn_14.py) — distinguishes "ship to the shop's own
        # address" from "drop-ship to an end customer". Defaults False when the FE omits it.
        po.ship_to_is_shop_address = bool(ship_to.get("ship_to_my_shop"))
        po.ship_to_validation_status = validation_status.value if validation_status else None
        po.ship_method = ship_methods.get(str(po.id))
        po.save(
            update_fields=[
                "group",
                "ship_to_name",
                "ship_to_attention",
                "ship_to_address1",
                "ship_to_address2",
                "ship_to_city",
                "ship_to_state",
                "ship_to_postal_code",
                "ship_to_country",
                "ship_to_phone",
                "ship_to_is_shop_address",
                "ship_to_validation_status",
                "ship_method",
                "updated_at",
            ]
        )
        quoted_po = purchase_order_jobs.run_quote_synchronously(po.id)
        results.append(_serialize_purchase_order(quoted_po, scope=scope))

    return {"group_id": group.id, "purchase_orders": results}


# -- PO / group reads -----------------------------------------------------------------------


def get_purchase_order_detail(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int
) -> typing.Dict:
    po = (
        src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id)
        .select_related("company_provider__provider", "group", "order_account")
        .prefetch_related("line_items__provider_part__master_part__brand", "distributor_orders")
        .first()
    )
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    return _serialize_purchase_order(po, scope=scope)


def get_purchase_order_pdf_bytes(company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int) -> bytes:
    """
    Regenerates the PDF that was emailed for an EmailOrderAdapter-submitted PO — see
    src.integrations.orders.email_order.EmailOrderAdapter.submit_order(), which sets
    DistributorOrderResult.request_payload to the exact PDF-rendering context.
    PurchaseOrderSubmissionAttempt.request_payload persists that context durably at submit time
    (see purchase_order_jobs._record_attempt), so no separate PDF file storage is needed — this
    is byte-for-byte reproducible from that stored context alone.
    """
    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)

    attempt = (
        po.submission_attempts.filter(operation=src_enums.PurchaseOrderOperation.SUBMIT.value, success=True)
        .order_by("-created_at")
        .first()
    )
    if not attempt or not attempt.request_payload or "rep_email" not in attempt.request_payload:
        raise PurchaseOrderServiceError("No emailed purchase order found to regenerate a PDF for.")

    return purchase_order_pdf.render_purchase_order_pdf(attempt.request_payload)


# -- Confirmed-order standardized detail (distributor_orders read straight off raw_response) ----


def _serialize_confirmed_shipped_to(po: src_models.PurchaseOrder) -> typing.Optional[typing.Dict]:
    if not po.ship_to_address1:
        return None
    return {
        "name": po.ship_to_name,
        "address1": po.ship_to_address1,
        "address2": po.ship_to_address2,
        "city": po.ship_to_city,
        "state": po.ship_to_state,
        "postal_code": po.ship_to_postal_code,
        "country": po.ship_to_country,
        "phone": po.ship_to_phone,
        "is_shop_address": po.ship_to_is_shop_address,
    }


def _serialize_confirmed_distributor_order(
    pdo: src_models.PurchaseOrderDistributorOrder, provider_kind: int
) -> typing.Dict:
    parsed = raw_response_parsers.parse(provider_kind, pdo)
    return {
        # Keystone's parser overrides this with its real distributor-native order id (KAO +
        # internal_order_number) when available -- pdo.distributor_order_number is otherwise the
        # website/order-number match key every provider's submit response actually assigns.
        "distributor_order_number": parsed.get("distributor_order_number") or pdo.distributor_order_number,
        "distributor_status": parsed["distributor_status"],
        "distributor_invoice_ids": parsed["distributor_invoice_ids"],
        "tracking": parsed["tracking"],
        "total": parsed["total"],
        "freight": parsed["freight"],
        "discount": parsed["discount"],
        "subtotal": parsed["subtotal"],
        "line_items": parsed["line_items"],
    }


def _emailed_distributor_order_line_item(
    li: src_models.PurchaseOrderLineItem,
    shipments_by_id: typing.Dict[str, typing.Dict],
    include_line_status: bool = False,
) -> typing.Dict:
    """One PO line item in the same standardized shape the raw_response parsers emit (see
    turn_14._parse_order_lines), so the confirmed-order view renders an emailed order through
    exactly the same FE code path as an API one. Prices follow the same effective-price rule as
    _serialize_line_item (distributor quote wins over the catalog snapshot when one exists),
    which for an email account is just the catalog snapshot — no quote ever runs there.

    ``status`` stays None for the email channel rather than borrowing "confirmed": the
    distributor hasn't told us anything about this line, only that a PDF was emailed. Keystone
    already emits None for a line whose status code it can't map, so None is an established
    value here, not a new one.

    EDI is the exception, and ``include_line_status`` is how it says so. There the distributor
    HAS spoken per line -- our status is written straight from their 855's ACK code and their
    856's shipped quantities (see services.rough_country_edi) -- so reporting it is their word,
    not ours.
    """
    return {
        "part_number": li.provider_part.master_part.part_number if li.provider_part.master_part else None,
        "quantity": li.quantity,
        "unit_price": _decimal_to_float(
            li.distributor_unit_price if li.distributor_unit_price is not None else li.unit_cost
        ),
        "line_total": _decimal_to_float(purchase_order_jobs.effective_line_total(li)),
        "warehouse_code": li.warehouse_code,
        "warehouse_name": _single_shipment_warehouse_name(li, shipments_by_id),
        "status": li.status_name.lower() if include_line_status and li.status_name else None,
    }


def _local_order_freight(po: src_models.PurchaseOrder) -> typing.Optional[decimal.Decimal]:
    """
    Freight for a channel with no parseable distributor body.

    Prefers an invoice's actual freight over our own estimate, because on EDI the estimate does
    not exist: Rough Country has no quote document, so po.estimated_shipping is None until their
    810 arrives and tells us what the shipping really cost. Falls back to the estimate, which is
    what the email channel has.
    """
    for invoice in po.invoices.all():
        if invoice.freight is not None:
            return invoice.freight
    return po.estimated_shipping


def _serialize_local_distributor_orders(
    po: src_models.PurchaseOrder, fulfillment_channel: str
) -> typing.List[typing.Dict]:
    """
    Stand-in for _serialize_confirmed_distributor_order on the channels whose
    PurchaseOrderDistributorOrder.raw_response is not a parseable distributor order body, so
    raw_response_parsers.parse returns the all-null/empty shape and the confirmed-order screen
    renders blank. Fill the same fields from what we do know instead.

    Two channels land here for different reasons:

    * **email** — there is no distributor API at all. raw_response holds only the delivery
      envelope ({channel, to, cc, sent_at} — see email_order.EmailOrderAdapter.submit_order).
      Nothing has been confirmed, shipped or billed, so distributor_status, tracking, invoice
      ids and per-line status all stay null/empty; only the order contents and pricing are
      filled, i.e. exactly what was printed on the PDF the rep received.
    * **edi** — there IS a distributor, and it has answered; its answers just arrive as X12
      documents applied onto our own rows rather than as a response body to parse. raw_response
      holds the decoded 855 (see services.rough_country_edi), which carries no pricing, so
      contents and prices come from our records the same way — but distributor_status, tracking,
      invoice ids and per-line status are genuinely theirs and ARE reported. Omitting them would
      hide a confirmed order's real state behind a blank screen, which is what this function
      exists to prevent.

    Lines are attached to whichever distributor order they were placed on
    (PurchaseOrderLineItem.distributor_order), falling back to the sole distributor order when
    that FK was never set — an emailed PO always produces exactly one (distributor_order_numbers
    is a single-element [po_reference]), so the fallback is the normal path, not an edge case.
    """
    pdos = list(po.distributor_orders.all())
    if not pdos:
        return []

    # EDI is the one channel here whose distributor has actually told us something.
    distributor_has_spoken = fulfillment_channel == "edi"

    shipments_by_id = {s["id"]: s for s in (po.shipments or [])}
    lines_by_pdo_id: typing.Dict[typing.Optional[int], typing.List[typing.Dict]] = {}
    for li in po.line_items.select_related("provider_part__master_part").order_by("id"):
        lines_by_pdo_id.setdefault(li.distributor_order_id, []).append(
            _emailed_distributor_order_line_item(li, shipments_by_id, include_line_status=distributor_has_spoken)
        )
    invoice_numbers = (
        [inv.invoice_number for inv in po.invoices.all() if inv.invoice_number] if distributor_has_spoken else []
    )

    unassigned = lines_by_pdo_id.pop(None, []) if len(pdos) == 1 else []

    serialized = []
    for pdo in pdos:
        line_items = lines_by_pdo_id.get(pdo.id, []) + unassigned
        line_totals = [li["line_total"] for li in line_items if li["line_total"] is not None]
        subtotal = round(sum(line_totals), 2) if line_totals else None
        # po.subtotal/total are PO-wide, so they'd double-count across a multi-order fan-out.
        # Only lend them to the single-order case (every emailed PO today); otherwise the
        # summed line totals above stand on their own.
        single_order = len(pdos) == 1
        # Tracking in the same shape the raw_response parsers emit (see turn_14), so the FE
        # renders it through one code path. Rough Country's carrier code is their own private
        # value -- "99" appeared against a published list of 55/58/78/79 -- so it is passed
        # through verbatim rather than mapped.
        tracking = (
            [{"tracking_number": number, "method": pdo.carrier} for number in (pdo.tracking_numbers or [])]
            if distributor_has_spoken
            else []
        )
        serialized.append(
            {
                "distributor_order_number": pdo.distributor_order_number,
                "distributor_status": (
                    (pdo.distributor_order_status_name or pdo.status_name) if distributor_has_spoken else None
                ),
                "distributor_invoice_ids": invoice_numbers if single_order else [],
                "tracking": tracking,
                "total": _decimal_to_float(po.total) if single_order else None,
                "freight": _decimal_to_float(_local_order_freight(po)) if single_order else None,
                "discount": None,
                "subtotal": _decimal_to_float(po.subtotal) if single_order and po.subtotal is not None else subtotal,
                "line_items": line_items,
            }
        )
    return serialized


def get_confirmed_purchase_order_detail(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int
) -> typing.Dict:
    """
    Standardized, distributor-agnostic view of a placed order: reads distributor_status/
    tracking/invoice ids/line items straight off PurchaseOrderDistributorOrder.raw_response via
    a per-provider parser (see raw_response_parsers), instead of the full cart/quote-oriented
    shape get_purchase_order_detail returns (which every cart/quote/submit flow still depends
    on and must keep returning unchanged).
    """
    po = (
        src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id)
        .select_related("company_provider__provider", "order_account")
        .prefetch_related("distributor_orders")
        .first()
    )
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)

    provider = po.company_provider.provider
    provider_kind = provider.kind
    fulfillment_channel = _po_fulfillment_channel(po)
    detail = {
        "id": po.id,
        "po_internal_number": po.po_number,
        "po_number": order_base.resolve_po_number(po),
        "status": po.status_name,
        # 'api' | 'email' | 'edi' — see _po_fulfillment_channel. 'email' means this "confirmed"
        # view is somewhat aspirational: there's no real distributor confirmation behind it, just
        # the fact that a PDF was emailed — the FE should show a distinct "Emailed to
        # distributor" tag rather than implying the same live-API confirmation the API
        # distributors get. 'edi' DOES have a real confirmation behind it (Rough Country's 855),
        # it just arrived asynchronously rather than in the submit response.
        "fulfillment_channel": fulfillment_channel,
        "distributor": {"name": provider.name, "kind": provider.kind_name},
        "shipped_to": _serialize_confirmed_shipped_to(po),
        "created_at": po.created_at.isoformat(),
        "submitted_at": po.submitted_at.isoformat() if po.submitted_at else None,
        # True for the first _RECENT_ORDER_WINDOW after submission -- lets the FE flag a PO as
        # "just placed" (e.g. to explain why distributor status/tracking might still be sparse)
        # without it having to do its own submitted_at math against the current time.
        "recent_order": bool(po.submitted_at and (django_timezone.now() - po.submitted_at) <= _RECENT_ORDER_WINDOW),
        # API orders keep reading straight off the distributor's stored raw_response. 'email'
        # and 'edi' have no parseable order body there, so parsing yields an empty order and a
        # blank screen; both are served from our own line items instead -- see
        # _serialize_local_distributor_orders for how the two channels differ.
        "distributor_orders": (
            _serialize_local_distributor_orders(po, fulfillment_channel)
            if fulfillment_channel in ("email", "edi")
            else [_serialize_confirmed_distributor_order(pdo, provider_kind) for pdo in po.distributor_orders.all()]
        ),
    }
    if _tracking_access(company_id):
        _add_tracked_confirmed_detail(detail, po, fulfillment_channel)
    return detail


def _parse_status_filter(value: typing.Optional[typing.Union[int, str]]) -> typing.Optional[int]:
    """
    Accepts either the numeric status code or the status name (e.g. "CONFIRMED", matching the
    status_name field every PO/line-item/job response already returns) — case-insensitive.
    Every serialized response exposes status_name, so filtering by that same string is the
    natural thing for a caller to do; this must not 500 just because it isn't an int.
    """
    if value is None or value == "":
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if text.lstrip("-").isdigit():
        return int(text)
    try:
        return src_enums.PurchaseOrderStatus[text.upper()].value
    except KeyError:
        valid = ", ".join(m.name for m in src_enums.PurchaseOrderStatus)
        raise PurchaseOrderServiceError(
            "Unknown status '{}'. Valid values: {} (or their numeric codes).".format(value, valid)
        )


# "Placed but not yet fully closed out" — the FE's "Open" tab alias (see list_purchase_orders'
# status param). Deliberately excludes FULFILLED/CANCELLED/FAILED, same as it excludes
# DRAFT/QUOTED by virtue of _cart_queryset already filtering those out beforehand.
_OPEN_STATUSES = [
    src_enums.PurchaseOrderStatus.SUBMITTED.value,
    src_enums.PurchaseOrderStatus.CONFIRMED.value,
    src_enums.PurchaseOrderStatus.PARTIALLY_FULFILLED.value,
]


def list_purchase_orders(
    company_id: int,
    scope: spaces_services.SpaceScope,
    status: typing.Optional[typing.Union[int, str]] = None,
    company_provider_id: typing.Optional[int] = None,
    tracking_state: typing.Optional[str] = None,
) -> typing.List[typing.Dict]:
    """Order history: everything that isn't still cart territory (see _cart_queryset) — a
    quote, even a stale one, is never "an order" here on its own, and neither is a failed
    submit attempt (it stays in the cart, actionable via requote-and-resubmit or
    discard_purchase_order, until it either succeeds for real or is explicitly discarded).
    DISCARDED is excluded separately, since a user who gave up on a PO doesn't want it
    resurfacing as "an order" either — it's not in _cart_queryset (that would let it be
    silently reused as a fresh draft, undoing the discard), but it still isn't real history.

    Lean by design: only select_related("company_provider__provider", "order_account") — the two
    joins the row shape actually needs (distributor name; the order account whose order_method_name
    is the PO's fulfillment_channel, for the POs that name one) — and no prefetch_related at all.
    distributor_orders
    used to be prefetched here for a shape (_serialize_purchase_order) this list no longer uses;
    that prefetch pulled every PurchaseOrderDistributorOrder column, including raw_response/
    processed_order, which can now be large (Keystone's full GetOrderHistory dump, Premier's
    full order + tracking, Turn14's orders/po lookup) for every PO in the list. distributor_order_
    status_name is instead fetched via a second, narrow .values() query below (just the two
    columns needed), scoped to only the page's own PO ids, rather than reintroducing that
    prefetch. See _serialize_purchase_order_list_item for exactly what this response shape
    carries."""
    tracked = _tracking_access(company_id)
    qs = (
        _placed_orders_queryset(company_id, scope)
        .select_related("company_provider__provider", "order_account")
        .order_by("-created_at")
    )
    if tracked:
        # Untracked plans ignore the parameter so it cannot reveal tracking state.
        qs = _filter_by_tracking_state(qs, tracking_state)
    if isinstance(status, str) and status.strip().lower() == "open":
        qs = qs.filter(status__in=_OPEN_STATUSES)
    else:
        status_value = _parse_status_filter(status)
        if status_value is not None:
            qs = qs.filter(status=status_value)
    if company_provider_id is not None:
        qs = qs.filter(company_provider_id=company_provider_id)
    pos = list(qs[:200])

    # Most-recently-updated distributor order per PO (a PO can fan out to more than one -- e.g.
    # Meyer's Orders array -- though none do today; this stays correct if that changes). Narrow
    # .values() query, not a prefetch, to skip the heavy raw_response/processed_order columns.
    distributor_status_by_po_id: typing.Dict[int, str] = {}
    distributor_rows = (
        src_models.PurchaseOrderDistributorOrder.objects.filter(
            purchase_order_id__in=[po.id for po in pos],
        )
        .exclude(distributor_order_status_name__isnull=True)
        .exclude(distributor_order_status_name="")
        .order_by("-updated_at")
        .values("purchase_order_id", "distributor_order_status_name")
    )
    for row in distributor_rows:
        distributor_status_by_po_id.setdefault(row["purchase_order_id"], row["distributor_order_status_name"])

    fulfillment_channel_by_po_id = _fulfillment_channels_by_po_id(pos)

    return [
        _serialize_purchase_order_list_item(
            po,
            distributor_status_by_po_id.get(po.id),
            fulfillment_channel_by_po_id.get(po.id, "api"),
            scope,
            tracked,
        )
        for po in pos
    ]


def _placed_orders_queryset(company_id: int, scope: spaces_services.SpaceScope):
    """The orders GET /purchase-orders/ lists (and the tracking-state counts count): not cart territory, not discarded,
    inside the caller's space scope."""
    qs = (
        src_models.PurchaseOrder.objects.filter(company_id=company_id)
        .exclude(id__in=_cart_queryset(company_id, None).values("id"))
        .exclude(status=src_enums.PurchaseOrderStatus.DISCARDED.value)
    )
    if scope.enabled:
        qs = qs.filter(space_id__in=scope.list_space_ids)
    return qs


def list_purchase_order_invoices(
    company_id: int,
    scope: spaces_services.SpaceScope,
    company_provider_id: typing.Optional[int] = None,
    start_date: typing.Optional[str] = None,
    end_date: typing.Optional[str] = None,
) -> typing.List[typing.Dict]:
    """Flat, cross-distributor invoice list — the same PurchaseOrderInvoice rows already
    nested under each PO's detail response (see _serialize_purchase_order), but queryable and
    sortable independent of which PO they belong to, for an "Invoices" tab."""
    qs = (
        src_models.PurchaseOrderInvoice.objects.filter(purchase_order__company_id=company_id)
        .select_related("purchase_order__company_provider__provider")
        .order_by("-invoice_date", "-created_at")
    )
    if scope.enabled:
        qs = qs.filter(purchase_order__space_id__in=scope.list_space_ids)
    if company_provider_id is not None:
        qs = qs.filter(purchase_order__company_provider_id=company_provider_id)
    if start_date:
        qs = qs.filter(invoice_date__gte=start_date)
    if end_date:
        qs = qs.filter(invoice_date__lte=end_date)
    return [_serialize_invoice_flat(inv, scope) for inv in qs[:200]]


def get_purchase_order_invoice_detail(
    company_id: int, scope: spaces_services.SpaceScope, invoice_id: int
) -> typing.Dict:
    inv = (
        src_models.PurchaseOrderInvoice.objects.filter(id=invoice_id, purchase_order__company_id=company_id)
        .select_related("purchase_order__company_provider__provider")
        .first()
    )
    if not inv:
        raise PurchaseOrderServiceError("Invoice not found.")
    spaces_services.ensure_visible(scope, inv.purchase_order.space_id)
    return _serialize_invoice_flat(inv, scope)


def _serialize_invoice_flat(
    inv: src_models.PurchaseOrderInvoice, scope: typing.Optional[spaces_services.SpaceScope] = None
) -> typing.Dict:
    po = inv.purchase_order
    provider = po.company_provider.provider
    result = _serialize_invoice(inv)
    result.update(
        {
            "purchase_order_id": po.id,
            "po_number": po.po_number,
            "company_provider_id": po.company_provider_id,
            "provider_name": provider.name,
            "provider_kind_name": provider.kind_name,
        }
    )
    return _add_space_fields(result, po.space_id, scope)


def list_purchase_order_tracking(
    company_id: int,
    scope: spaces_services.SpaceScope,
    company_provider_id: typing.Optional[int] = None,
    delivery_status: typing.Optional[str] = None,
) -> typing.List[typing.Dict]:
    """Flat, cross-distributor tracking list — one row per tracking number (a distributor order
    can carry several, e.g. a split shipment), for a "Tracking" tab. Distinct from
    PurchaseOrderDistributorOrder's nested appearance under each PO's detail response, which
    stays grouped by distributor order instead."""
    qs = (
        src_models.PurchaseOrderDistributorOrder.objects.filter(purchase_order__company_id=company_id)
        .select_related("purchase_order__company_provider__provider")
        .order_by("-updated_at")
    )
    if scope.enabled:
        qs = qs.filter(purchase_order__space_id__in=scope.list_space_ids)
    if company_provider_id is not None:
        qs = qs.filter(purchase_order__company_provider_id=company_provider_id)
    tracked = _tracking_access(company_id)
    if delivery_status and tracked:
        # Untracked plans ignore the filter so it cannot reveal tracking state (AC-20).
        qs = qs.filter(delivery_status=delivery_status)

    rows: typing.List[typing.Dict] = []
    for pdo in qs[:500]:
        po = pdo.purchase_order
        provider = po.company_provider.provider
        row = {
            "distributor_order_id": pdo.id,
            "purchase_order_id": po.id,
            "po_number": po.po_number,
            "company_provider_id": po.company_provider_id,
            "provider_name": provider.name,
            "provider_kind_name": provider.kind_name,
            "distributor_order_number": pdo.distributor_order_number,
            "warehouse_code": pdo.warehouse_code,
            "carrier": pdo.carrier,
            "ship_date": pdo.ship_date.isoformat() if tracked and pdo.ship_date else None,
            "estimated_delivery_date": (
                pdo.estimated_delivery_date.isoformat() if tracked and pdo.estimated_delivery_date else None
            ),
            "delivery_status": pdo.delivery_status if tracked else None,
            "status": pdo.status,
            "status_name": pdo.status_name,
            "updated_at": pdo.updated_at.isoformat(),
        }
        _add_space_fields(row, po.space_id, scope)
        for tracking_number in pdo.tracking_numbers or [None]:
            rows.append({**row, "tracking_number": tracking_number})
    return rows


def get_purchase_order_group_detail(company_id: int, scope: spaces_services.SpaceScope, group_id: int) -> typing.Dict:
    group = src_models.PurchaseOrderGroup.objects.filter(id=group_id, company_id=company_id).first()
    if not group:
        raise PurchaseOrderServiceError("Purchase order group not found.")
    pos = (
        group.purchase_orders.select_related("company_provider__provider", "group", "order_account")
        .prefetch_related("line_items__provider_part__master_part__brand", "distributor_orders")
        .all()
    )
    for po in pos:
        spaces_services.ensure_visible(scope, po.space_id)
    return {
        "id": group.id,
        "reference": group.reference,
        "created_at": group.created_at.isoformat(),
        "purchase_orders": [_serialize_purchase_order(po, scope=scope) for po in pos],
    }


# -- Submit / cancel / status -----------------------------------------------------------------


def _quote_is_stale(po: src_models.PurchaseOrder) -> bool:
    if not po.quoted_at:
        return True
    ttl = datetime.timedelta(minutes=settings.PURCHASE_ORDER_QUOTE_TTL_MINUTES)
    return django_timezone.now() - po.quoted_at > ttl


def submit_purchase_order(
    company_id: int,
    scope: spaces_services.SpaceScope,
    purchase_order_id: int,
    ship_method: typing.Optional[str] = None,
    notes: typing.Optional[str] = None,
    po_name: typing.Optional[str] = None,
) -> typing.Dict:
    """
    Places a REAL order with the distributor, synchronously — the caller (a POST to
    .../submit/) is the only gate on this: it's what makes calling the distributor's
    order-placement endpoint safe to do inline instead of behind a job queue a human has to
    run by hand. See run_submit_synchronously for the safety rationale in full.

    ``ship_method``, when given, is applied to the PO right before submitting — this is how
    the user's shipping choice, made *after* seeing the quote's real priced options (a quote
    call returns every available method's live price/ETA, not just one), reaches the
    distributor. Leave unset to keep whatever was set at review time (or the distributor's
    default/cheapest, if nothing was ever set).

    ``notes``, when given, overwrites ``po.notes`` right before submitting — this is what
    reaches the distributor as ``order_notes`` (see Turn14OrderAdapter.submit_order). Leave
    unset to keep whatever note was already on the PO.

    ``po_name``, when given, overwrites ``po.po_name`` — an optional customer-facing PO
    name/reference sent to the distributor AS ITS po_number field (see
    Turn14OrderAdapter._turn14_po_number), instead of our own ``po.po_number``. Leave unset (the
    default) to keep sending our own po_number, same as before this param existed.

    Never raises for a distributor-side failure — same contract as run_quote_synchronously —
    so submit_purchase_order_group can keep submitting the rest of a multi-distributor group
    instead of aborting the whole request. Returns the serialized PurchaseOrder either way;
    check status/error_message to see whether it actually went through.
    """
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)

    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    direct_brands_services.require_active_access(po.company_provider)
    _ensure_account_in_space(scope, po.company_provider, po.order_account, po.space_id)
    if ship_method is not None:
        po.ship_method = ship_method
        po.save(update_fields=["ship_method", "updated_at"])
    if notes is not None:
        po.notes = notes
        po.save(update_fields=["notes", "updated_at"])
    if po_name is not None:
        po.po_name = po_name
        po.save(update_fields=["po_name", "updated_at"])
    if po.status != src_enums.PurchaseOrderStatus.QUOTED.value:
        raise PurchaseOrderServiceError(
            "Purchase order must be quoted before it can be submitted (current status: {}).".format(po.status_name)
        )
    if _quote_is_stale(po):
        raise PurchaseOrderServiceError(
            "This quote is more than {} minute(s) old and may no longer reflect current "
            "price/availability. Re-quote before submitting.".format(settings.PURCHASE_ORDER_QUOTE_TTL_MINUTES)
        )
    po.status = src_enums.PurchaseOrderStatus.SUBMITTING.value
    po.status_name = src_enums.PurchaseOrderStatus.SUBMITTING.name
    po.save(update_fields=["status", "status_name", "updated_at"])
    submitted_po = purchase_order_jobs.run_submit_synchronously(po.id)
    return _serialize_purchase_order(submitted_po, scope=scope)


def select_shipping_options(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int, selections: typing.Dict[str, str]
) -> typing.Dict:
    """
    Applies the customer's per-shipment shipping-method choice, made after seeing the quote's
    real priced options for each shipment (see PurchaseOrder.shipments). ``selections`` maps
    shipment_id -> ship_option_id, both taken verbatim from that same po.shipments structure
    (ids are opaque; only used to look each other up here). Every id must already exist there —
    a quote must have run first. Recomputes estimated_shipping/total from the new selection(s)
    before returning, so the UI can reflect the price change immediately without a re-quote.

    Also writes the chosen option's code onto po.ship_method, not just po.shipments[].
    selected_ship_option_id — Keystone/Meyer/Premier/WheelPros's submit_order() all read
    po.ship_method directly as their one order-level service level (confirmed: Keystone's
    "service_level", Meyer's "ShipMethod", Premier's "shipMethod", Wheel Pros' "method" all come
    straight from purchase_order.ship_method); only Turn14 reads the per-shipment structure this
    function used to update exclusively. Without this, calling this endpoint had no effect at
    all on what those four distributors actually got at submit time — confirmed live: a
    Keystone submit request showed "service_level": "" despite a shipping option having been
    selected in the UI, and Keystone rejected it ("Code 210 - Shipping Error. Item ordered
    cannot be shipped via selected service level."). If more than one shipment's selection
    changes in the same call, the last one processed wins — these four distributors only ever
    accept one flat method for the whole order anyway (Keystone's own order-placement call
    takes a single "service_level" argument, not one per warehouse), so there's no meaningful
    finer-grained choice to preserve for them.
    """
    # Ordering is off for the plan (Scout, so also a downgraded company) -- same 402 gate as
    # add_cart_item / submit_purchase_order. Quoting and shipping selection call the distributor, so
    # they are refused up front; reading order history and the cart stays open.
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)

    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    if not po.shipments:
        raise PurchaseOrderServiceError("This purchase order has no quoted shipments yet — quote it first.")

    shipments_by_id = {s["id"]: s for s in po.shipments}
    new_ship_method = None
    for shipment_id, ship_option_id in selections.items():
        shipment = shipments_by_id.get(shipment_id)
        if shipment is None:
            raise PurchaseOrderServiceError("Unknown shipment_id: {}".format(shipment_id))
        matched_option = next((o for o in (shipment.get("ship_options") or []) if o.get("id") == ship_option_id), None)
        if matched_option is None:
            raise PurchaseOrderServiceError(
                "Unknown ship_option_id '{}' for shipment '{}'.".format(ship_option_id, shipment_id)
            )
        shipment["selected_ship_option_id"] = ship_option_id
        if matched_option.get("code"):
            new_ship_method = matched_option["code"]

    po.shipments = list(shipments_by_id.values())
    update_fields = ["shipments", "subtotal", "estimated_shipping", "total", "updated_at"]
    if new_ship_method is not None:
        po.ship_method = new_ship_method
        update_fields.append("ship_method")
    purchase_order_jobs.compute_totals(po)
    po.save(update_fields=update_fields)
    return _serialize_purchase_order(po, scope=scope)


def requote_purchase_order(company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int) -> typing.Dict:
    """Re-runs the quote for an already-reviewed PO (stale QUOTED, or a FAILED quote attempt)
    without rebuilding the cart — reuses the ship-to/ship-method already stored on it."""
    # Ordering is off for the plan (Scout, so also a downgraded company) -- same 402 gate as
    # add_cart_item / submit_purchase_order. Quoting and shipping selection call the distributor, so
    # they are refused up front; reading order history and the cart stays open.
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)

    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    requotable = {
        src_enums.PurchaseOrderStatus.QUOTED.value,
        src_enums.PurchaseOrderStatus.FAILED.value,
    }
    if po.status not in requotable:
        raise PurchaseOrderServiceError(
            "Purchase order can only be re-quoted from QUOTED or FAILED (current status: {}).".format(po.status_name)
        )
    if not po.ship_to_address1:
        raise PurchaseOrderServiceError("Purchase order has no ship-to address on file yet — review the cart first.")
    direct_brands_services.require_active_access(po.company_provider)
    _ensure_account_in_space(scope, po.company_provider, po.order_account, po.space_id)
    quoted_po = purchase_order_jobs.run_quote_synchronously(po.id)
    return _serialize_purchase_order(quoted_po, scope=scope)


def submit_purchase_order_group(
    company_id: int,
    scope: spaces_services.SpaceScope,
    group_id: int,
    ship_methods: typing.Optional[typing.Dict[str, str]] = None,
) -> typing.Dict:
    """``ship_methods``: optional {purchase_order_id (as string): shipping_method_code} —
    same per-PO keying as review_cart, since each distributor has its own method-code
    namespace.

    Submits each distributor's PO SEQUENTIALLY, in ``id`` order (oldest-added-to-the-group
    first) — one real distributor call at a time, never in parallel. One PO failing does NOT
    stop the others: submit_purchase_order never raises for a distributor-side failure (see
    its own docstring), so every quoted PO in the group is always attempted regardless of
    whether an earlier one succeeded or failed. There is deliberately no rollback of an
    already-successful PO if a later one fails — neither Turn14 nor Keystone expose a cancel
    endpoint, so there is no API call that could undo it anyway; each distributor's result
    must be checked independently in the response (never treat this as one pass/fail unit).
    A PO that fails here drops to FAILED, not QUOTED, so it's excluded from any retry of this
    same group call — see requote_purchase_order for how to bring a failed PO back to QUOTED
    before resubmitting it individually.

    submit_purchase_order itself never raises for a *distributor-side* failure (see its own
    docstring) — but it can still raise PurchaseOrderServiceError directly, before ever calling
    the distributor, if this PO's quote went stale mid-loop (submission is sequential and each
    real distributor call takes real time, so a later PO in a multi-distributor group can easily
    outlive the quote TTL while an earlier one is still being submitted). Each PO's call is
    wrapped individually so that failure mode degrades to a per-PO result too, exactly like a
    distributor rejection does — without this, one stale quote would raise straight out of this
    function, discarding the results of every PO that already succeeded earlier in this same
    call and turning a partial success into a total error response.
    """
    # Checked here as well as in submit_purchase_order so a group on a plan without ordering fails
    # up front, instead of raising on the first PO inside the per-PO wrapper below.
    allowed, plan_reason = billing_services.check_po_checkout_allowed(company_id)
    if not allowed:
        raise PurchaseOrderServiceError(plan_reason, error_code=billing_services.PLAN_LIMIT_ERROR_CODE)
    group = src_models.PurchaseOrderGroup.objects.filter(id=group_id, company_id=company_id).first()
    if not group:
        raise PurchaseOrderServiceError("Purchase order group not found.")
    # Every PO of the group must be visible before any is submitted (a group is one space, but check each).
    for group_po in group.purchase_orders.select_related("company_provider", "order_account"):
        spaces_services.ensure_visible(scope, group_po.space_id)
        if group_po.status == src_enums.PurchaseOrderStatus.QUOTED.value:
            direct_brands_services.require_active_access(group_po.company_provider)
            _ensure_account_in_space(scope, group_po.company_provider, group_po.order_account, group_po.space_id)
    quoted_ids = list(
        group.purchase_orders.filter(status=src_enums.PurchaseOrderStatus.QUOTED.value)
        .order_by("id")
        .values_list("id", flat=True)
    )
    if not quoted_ids:
        raise PurchaseOrderServiceError("No quoted purchase orders in this group to submit.")
    ship_methods = ship_methods or {}
    results = []
    for po_id in quoted_ids:
        try:
            results.append(submit_purchase_order(company_id, scope, po_id, ship_method=ship_methods.get(str(po_id))))
        except (PurchaseOrderServiceError, spaces_services.SpaceError) as e:
            po = src_models.PurchaseOrder.objects.filter(id=po_id, company_id=company_id).first()
            result = _serialize_purchase_order(po, scope=scope) if po else {"id": po_id}
            result["error_message"] = str(e)
            results.append(result)
    return {"group_id": group_id, "purchase_orders": results}


def get_job_status(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int, job_id: int
) -> typing.Dict:
    job = (
        src_models.PurchaseOrderJob.objects.filter(
            id=job_id, purchase_order_id=purchase_order_id, purchase_order__company_id=company_id
        )
        .select_related("purchase_order")
        .first()
    )
    if not job:
        raise PurchaseOrderServiceError("Job not found.")
    spaces_services.ensure_visible(scope, job.purchase_order.space_id)
    return {
        "id": job.id,
        "purchase_order_id": job.purchase_order_id,
        "operation": job.operation,
        "operation_name": job.operation_name,
        "status": job.status,
        "status_name": job.status_name,
        "message": job.message,
        "error_message": job.error_message,
        "attempt_count": job.attempt_count,
        "created_at": job.created_at.isoformat(),
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }


def cancel_purchase_order(company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int) -> typing.Dict:
    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    terminal = {
        src_enums.PurchaseOrderStatus.CANCELLED.value,
        src_enums.PurchaseOrderStatus.FAILED.value,
        src_enums.PurchaseOrderStatus.FULFILLED.value,
        src_enums.PurchaseOrderStatus.DISCARDED.value,
    }
    if po.status in terminal:
        raise PurchaseOrderServiceError("Purchase order is already {}.".format(po.status_name.lower()))
    job = purchase_order_jobs.enqueue_cancel_job(po.id)
    return {"purchase_order_id": po.id, "job_id": job.id}


def discard_purchase_order(company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int) -> typing.Dict:
    """
    Abandons a PO that never became — and now never will become — a real distributor order:
    a never-submitted DRAFT/QUOTED cart the user doesn't want anymore, or a FAILED submission
    attempt they've decided not to retry. Unlike cancel_purchase_order, this NEVER calls the
    distributor — there is nothing real to undo (a FAILED PO either never reached them, or was
    already rejected outright), so this is a pure local status flip, always synchronous, no
    job queue involved.

    The row itself (line items, submission-attempt audit trail) is never deleted — only hidden
    from the cart and from order history (see _cart_queryset / list_purchase_orders) — so a
    rejected attempt stays diagnosable on the backend without ever showing up to the user as
    "an order" again.

    Rejects anything that already reflects (or once reflected) a real distributor-side state —
    once a PO has actually gone anywhere with the distributor, cancel_purchase_order (or, for
    a distributor that doesn't support cancellation, nothing) is the only path forward, not this.
    """
    po = src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id).first()
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    discardable = {
        src_enums.PurchaseOrderStatus.DRAFT.value,
        src_enums.PurchaseOrderStatus.QUOTED.value,
        src_enums.PurchaseOrderStatus.FAILED.value,
    }
    if po.status not in discardable:
        raise PurchaseOrderServiceError(
            "Purchase order cannot be discarded (current status: {}). Only a never-submitted "
            "or failed purchase order can be discarded.".format(po.status_name)
        )
    po.status = src_enums.PurchaseOrderStatus.DISCARDED.value
    po.status_name = src_enums.PurchaseOrderStatus.DISCARDED.name
    po.save(update_fields=["status", "status_name", "updated_at"])
    return _serialize_purchase_order(po, scope=scope)


def refresh_purchase_order_status(
    company_id: int, scope: spaces_services.SpaceScope, purchase_order_id: int
) -> typing.Dict:
    """
    Refreshes this PO's distributor order(s) synchronously using the same per-distributor logic
    as the refresh_confirmed_purchase_orders command (see confirmed_purchase_order_sync.
    refresh_purchase_order_now) -- NOT the older, job-queued STATUS_CHECK path (see
    purchase_order_jobs._run_status_check, whose Turn14 handling has a known field-mismatch bug
    -- see confirmed_purchase_order_sync's module docstring). Returns the same standardized
    shape get_confirmed_purchase_order_detail's own endpoint returns, so a caller doesn't need a
    separate response shape or a follow-up GET just to see the refreshed data.
    """
    po = (
        src_models.PurchaseOrder.objects.filter(id=purchase_order_id, company_id=company_id)
        .select_related("company_provider__provider")
        .prefetch_related("distributor_orders")
        .first()
    )
    if not po:
        raise PurchaseOrderServiceError("Purchase order not found.")
    spaces_services.ensure_visible(scope, po.space_id)
    if not _tracking_access(company_id):
        # Scout, Tracker: today's path and today's body, no new key.
        confirmed_purchase_order_sync.refresh_purchase_order_now(po)
        return get_confirmed_purchase_order_detail(
            company_id=company_id, scope=scope, purchase_order_id=purchase_order_id
        )
    if _claim_refresh_slot(po.id):
        refresh_result = confirmed_purchase_order_sync.refresh_tracked_purchase_order_now(po)
    else:
        refresh_result = "throttled"
    detail = get_confirmed_purchase_order_detail(
        company_id=company_id, scope=scope, purchase_order_id=purchase_order_id
    )
    detail["refresh_result"] = refresh_result
    return detail


def _tracking_access(company_id: int) -> bool:
    """Whether the company's plan includes order tracking. Called once per request; gates every tracked-only key."""
    return billing_services.has_order_tracking(company_id)


def _claim_refresh_slot(purchase_order_id: int) -> bool:
    """At most one distributor refresh per PO per 5 minutes (``order_tracking:refresh:po:<id>``, value = attempt time,
    set on every attempt, success or failure). A cache error lets the refresh run (the budgets still apply)."""
    try:
        return bool(
            cache.add(
                _REFRESH_THROTTLE_KEY.format(purchase_order_id),
                django_timezone.now().isoformat(),
                _REFRESH_THROTTLE_SECONDS,
            )
        )
    except Exception:
        logger.warning("Refresh throttle unavailable for purchase_order_id={}; refreshing.".format(purchase_order_id))
        return True


# -- Order tracking read side (tracked plans only; database only, never a distributor or carrier call) ------------

_TRACKING_BACKORDERED = "backordered"
# The list's filter pills follow the order's ONE status the screens show (fe orderStatusLabels.orderStatusLabel): the
# fulfilment until the order ships, then the delivery state. "shipped" = shipped with no delivery word (awaiting a box
# or delivery not tracked). The older delivery-state values stay accepted.
_STATUS_PILLS = (
    "confirmed",
    _TRACKING_BACKORDERED,
    "partially_shipped",
    tracking_state_domain.STATE_IN_TRANSIT,
    tracking_state_domain.STATE_OUT_FOR_DELIVERY,
    tracking_state_domain.STATE_DELIVERED,
    tracking_state_domain.STATE_EXCEPTION,
    "shipped",
)
_TRACKING_FILTER_VALUES = tuple(dict.fromkeys(_STATUS_PILLS + tracking_state_domain.DELIVERY_STATES))
_SHIPPED_DELIVERY_WORDS = (
    tracking_state_domain.STATE_IN_TRANSIT,
    tracking_state_domain.STATE_OUT_FOR_DELIVERY,
    tracking_state_domain.STATE_DELIVERED,
    tracking_state_domain.STATE_EXCEPTION,
)
_TRACKING_SUMMARY_KEYS = (
    "packages",
    "packages_in_transit",
    "packages_delivered",
    "packages_not_tracked",
    "lines_backordered",
    "lines_cancelled",
)
_INVOICE_KEYS = (
    "invoice_number",
    "invoice_date",
    "distributor_order_number",
    "website_order_number",
    "total_price",
    "freight",
    "discount_amount",
    "paid_amount",
    "amount_due",
    "tracking",
    "line_items",
    "comments",
)


def _public_summary(summary: typing.Any) -> typing.Dict[str, int]:
    """The six counters of `tracking_summary`, as ints (0 when unknown). Never the internal `baseline_facts`."""
    data = summary if isinstance(summary, dict) else {}
    return {key: order_tracking_services._int(data.get(key)) for key in _TRACKING_SUMMARY_KEYS}


def _tracking_row_fields(
    row: typing.Union[src_models.PurchaseOrder, src_models.ExternalPurchaseOrder]
) -> typing.Dict[str, typing.Any]:
    """The five list-row keys (a list row never carries packages or events)."""
    return {
        "tracking_state": row.tracking_state,
        "has_backorder": bool(row.has_backorder),
        "tracking_eta": row.tracking_eta.isoformat() if row.tracking_eta else None,
        "tracking_delivered_at": _iso_utc_z(row.tracking_delivered_at),
        "tracking_summary": _public_summary(row.tracking_summary),
    }


def _fulfilment_q(model, fulfilment: str) -> Q:
    """Orders with this fulfilment: a placed order's PO status, an external order's ``fulfillment_state``."""
    if model is src_models.PurchaseOrder:
        statuses = {
            tracking_state_domain.FULFILMENT_CONFIRMED: src_enums.PurchaseOrderStatus.CONFIRMED,
            tracking_state_domain.FULFILMENT_PARTIALLY_SHIPPED: src_enums.PurchaseOrderStatus.PARTIALLY_FULFILLED,
            tracking_state_domain.FULFILMENT_SHIPPED: src_enums.PurchaseOrderStatus.FULFILLED,
        }
        return Q(status=statuses[fulfilment].value)
    return Q(fulfillment_state=fulfilment)


def _status_pill_q(model, pill: str) -> Q:
    """The orders whose one status is this pill's (mutually exclusive, like the Status column)."""
    confirmed = _fulfilment_q(model, tracking_state_domain.FULFILMENT_CONFIRMED)
    partial = _fulfilment_q(model, tracking_state_domain.FULFILMENT_PARTIALLY_SHIPPED)
    shipped = _fulfilment_q(model, tracking_state_domain.FULFILMENT_SHIPPED)
    exception = Q(tracking_state=tracking_state_domain.STATE_EXCEPTION)
    if pill == "confirmed":
        return confirmed & Q(has_backorder=False)
    if pill == _TRACKING_BACKORDERED:
        return confirmed & Q(has_backorder=True)
    if pill == "partially_shipped":
        return partial & ~exception
    if pill == tracking_state_domain.STATE_EXCEPTION:
        return (shipped | partial) & exception
    if pill == "shipped":
        return shipped & ~Q(tracking_state__in=_SHIPPED_DELIVERY_WORDS)
    return shipped & Q(tracking_state=pill)


def _filter_by_tracking_state(qs, tracking_state: typing.Optional[str]):
    """`tracking_state` list filter (tracked plans): a status pill (``_STATUS_PILLS``), or one of the older
    delivery-state values (awaiting_shipment, delivery_not_tracked)."""
    value = (tracking_state or "").strip().lower()
    if not value:
        return qs
    if value in _STATUS_PILLS:
        return qs.filter(_status_pill_q(qs.model, value))
    if value in tracking_state_domain.DELIVERY_STATES:
        return qs.filter(tracking_state=value)
    raise PurchaseOrderServiceError(
        "Unknown tracking_state '{}'. Valid values: {}.".format(tracking_state, ", ".join(_TRACKING_FILTER_VALUES))
    )


def get_tracking_state_counts(
    company_id: int, scope: spaces_services.SpaceScope, source: typing.Optional[str] = None
) -> typing.Dict[str, int]:
    """GET /purchase-orders/tracking-states/: one count per filter pill over every order the list would return with no
    filter (same space scope, no row cap). 403-style error (error_code order_tracking_not_in_plan) for untracked plans.
    """
    if not _tracking_access(company_id):
        raise PurchaseOrderServiceError(
            "Order tracking is not included in your plan.", error_code=ERROR_ORDER_TRACKING_NOT_IN_PLAN
        )
    source = (source or "placed").strip().lower()
    if source == "placed":
        qs = _placed_orders_queryset(company_id, scope)
    elif source == "external":
        qs = _external_orders_queryset(company_id, scope)
    else:
        raise PurchaseOrderServiceError("Unknown source '{}'. Valid values: placed, external.".format(source))
    counts = {"all": Count("id")}
    for pill in _STATUS_PILLS:
        counts[pill] = Count("id", filter=_status_pill_q(qs.model, pill))
    # Older pill keys, for a page loaded before this release.
    for state in (tracking_state_domain.STATE_AWAITING_SHIPMENT, tracking_state_domain.STATE_DELIVERY_NOT_TRACKED):
        counts[state] = Count("id", filter=Q(tracking_state=state))
    return qs.order_by().aggregate(**counts)


def _event_time(event: src_models.OrderEvent) -> typing.Optional[str]:
    """utc: the instant with a Z; local: as the distributor reported it (no zone is known); date: that day."""
    if event.time_basis == "utc":
        return _iso_utc_z(event.occurred_at)
    if event.time_basis == "date":
        return event.occurred_at.date().isoformat()
    return event.occurred_at.strftime("%Y-%m-%dT%H:%M:%S")


def _serialize_timeline_event(event: src_models.OrderEvent, package_ids: typing.Set[int]) -> typing.Dict:
    try:
        source = src_enums.OrderEventSource(event.source).name.lower()
    except ValueError:
        source = None
    # Never `data` or `dedup_key`.
    return {
        "id": event.id,
        "kind": (event.kind_name or "").lower(),
        "label": event.label,
        "detail": event.detail,
        "occurred_at": _event_time(event),
        "time_basis": event.time_basis,
        "seen": bool(event.seen),
        "source": source,
        "source_name": event.source_name,
        "package_id": event.package_id if event.package_id in package_ids else None,
    }


def _carrier_event_time(value: typing.Any, time_basis: typing.Optional[str]) -> typing.Optional[str]:
    """The stored `carrier_last_event.occurred_at` (an ISO string written by DjangoJSONEncoder) in the same form as a
    timeline event time."""
    if not value:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    if time_basis == "date":
        return parsed.date().isoformat()
    if time_basis == "local":
        return parsed.strftime("%Y-%m-%dT%H:%M:%S")
    return _iso_utc_z(parsed)


def _package_state(
    pkg: src_models.OrderPackage, resolved: bool, today: datetime.date
) -> typing.Tuple[str, typing.Optional[str]]:
    """(state, state_source) of one box. The writer's own box rule (`order_tracking._package_facts`: a live carrier
    status wins, a delivered signal from the carrier or the distributor is delivered, UPS/FedEx without news is in
    transit, a box nobody reports on for long enough is "delivery not tracked"), except that a distributor truck is in
    transit rather than "no carrier updates"."""
    state = order_tracking_services._package_facts(pkg, today=today, resolved=resolved, distributor_eta=None).state
    if (
        state == tracking_state_domain.PACKAGE_NO_CARRIER_UPDATES
        and pkg.carrier_code == carriers_domain.DISTRIBUTOR_TRUCK
    ):
        state = tracking_state_domain.PACKAGE_IN_TRANSIT
    if state == tracking_state_domain.PACKAGE_DELIVERED:
        carrier_delivered = pkg.carrier_delivered_at is not None or pkg.carrier_status == "delivered"
        return state, "carrier" if carrier_delivered else "distributor"
    carrier_live = (
        bool(settings.CARRIER_TRACKING_ENABLED)
        and pkg.carrier_code in (carriers_domain.UPS, carriers_domain.FEDEX)
        and pkg.carrier_status in order_tracking_services._CARRIER_LIVE_STATUSES
        and not (
            pkg.carrier_stopped_at is not None
            and pkg.carrier_stopped_reason in order_tracking_services._CARRIER_ENDED_REASONS
        )
    )
    if carrier_live and state in (
        tracking_state_domain.PACKAGE_LABEL_CREATED,
        tracking_state_domain.PACKAGE_IN_TRANSIT,
        tracking_state_domain.PACKAGE_OUT_FOR_DELIVERY,
        tracking_state_domain.PACKAGE_EXCEPTION,
    ):
        return state, "carrier"
    if pkg.distributor_status == "in_transit" and state == tracking_state_domain.PACKAGE_IN_TRANSIT:
        return state, "distributor"
    return state, None


def _serialize_order_package(pkg: src_models.OrderPackage, resolved: bool, today: datetime.date) -> typing.Dict:
    """One box. Never `carrier_tracking_raw`, the distributor's own `distributor_status` word or the carrier stop and
    polling fields."""
    carrier = carriers_domain.normalize_carrier(pkg.carrier_raw, pkg.tracking_number)
    same_carrier = carrier.code == pkg.carrier_code
    state, state_source = _package_state(pkg, resolved, today)
    last_event = pkg.carrier_last_event if isinstance(pkg.carrier_last_event, dict) else None
    return {
        "id": pkg.id,
        "tracking_number": pkg.tracking_number,
        "carrier": pkg.carrier_code,
        "carrier_label": carrier.label if same_carrier else (pkg.carrier_raw or pkg.carrier_code),
        "carrier_raw": pkg.carrier_raw,
        "tracking_url": carrier.tracking_url if same_carrier else None,
        "service": pkg.service,
        "ship_date": pkg.ship_date.isoformat() if pkg.ship_date else None,
        "items": [
            {"part_number": item.get("part_number"), "quantity": item.get("quantity")}
            for item in (pkg.items or [])
            if isinstance(item, dict)
        ],
        "state": state,
        "state_source": state_source,
        "distributor_delivered_at": _iso_utc_z(pkg.distributor_delivered_at),
        "carrier_status": pkg.carrier_status,
        "carrier_status_detail": pkg.carrier_status_detail,
        "carrier_eta": pkg.carrier_eta.isoformat() if pkg.carrier_eta else None,
        "carrier_delivered_at": _iso_utc_z(pkg.carrier_delivered_at),
        "carrier_last_event": (
            {
                "description": last_event.get("detail"),
                "location": last_event.get("location"),
                "occurred_at": _carrier_event_time(last_event.get("occurred_at"), last_event.get("time_basis")),
                "time_basis": last_event.get("time_basis"),
            }
            if last_event
            else None
        ),
        "carrier_checked_at": _iso_utc_z(pkg.carrier_checked_at),
    }


def _refresh_available_at(purchase_order_id: int) -> typing.Optional[str]:
    """When the next distributor refresh of this PO is allowed (last attempt + 5 min), null when it is allowed now.
    Read from the throttle's cache key (see `_claim_refresh_slot`); a cache error reads as allowed."""
    try:
        raw = cache.get(_REFRESH_THROTTLE_KEY.format(purchase_order_id))
        attempted = datetime.datetime.fromisoformat(str(raw)) if raw else None
    except Exception:
        return None
    if attempted is None:
        return None
    if attempted.tzinfo is not None:
        attempted = attempted.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    available = attempted + datetime.timedelta(seconds=_REFRESH_THROTTLE_SECONDS)
    return _iso_utc_z(available) if available > django_timezone.now() else None


def _tracking_detail(
    order: typing.Union[src_models.PurchaseOrder, src_models.ExternalPurchaseOrder],
) -> typing.Tuple[
    typing.Dict, typing.List[typing.Dict], typing.List[typing.Dict], typing.List[src_models.OrderPackage]
]:
    """(tracking block, packages, timeline, package rows) of one order from stored rows. Packages and events are
    scoped by the order's company and by the order itself."""
    is_placed = isinstance(order, src_models.PurchaseOrder)
    owner = {"purchase_order": order} if is_placed else {"external_purchase_order": order}
    pkgs = list(src_models.OrderPackage.objects.filter(company_id=order.company_id, **owner).order_by("id"))
    events = list(
        src_models.OrderEvent.objects.filter(company_id=order.company_id, **owner).order_by("-sort_at", "-id")
    )
    # Same inputs the writer used for the rollup: the order stopped being polled, or it rolls up to "not tracked".
    resolved = (is_placed and order.tracking_resolved_at is not None) or (
        order.tracking_state == tracking_state_domain.STATE_DELIVERY_NOT_TRACKED
    )
    today = django_timezone.now().date()
    packages = [_serialize_order_package(pkg, resolved, today) for pkg in pkgs]
    if is_placed:
        try:
            fulfilment = tracking_state_domain.fulfilment_label(src_enums.PurchaseOrderStatus(order.status))
        except ValueError:
            fulfilment = None
        distributor_checked = order.distributor_status_checked_at or order.tracking_updated_at
        refresh_available_at = _refresh_available_at(order.id)
    else:
        fulfilment = order.fulfillment_state
        distributor_checked = order.distributor_rechecked_at or order.last_synced_at
        refresh_available_at = None
    carrier_checks: typing.Dict[str, datetime.datetime] = {}
    for pkg in pkgs:
        if pkg.carrier_code in (carriers_domain.UPS, carriers_domain.FEDEX) and pkg.carrier_checked_at:
            if pkg.carrier_code not in carrier_checks or pkg.carrier_checked_at > carrier_checks[pkg.carrier_code]:
                carrier_checks[pkg.carrier_code] = pkg.carrier_checked_at
    tracking = {
        "state": order.tracking_state,
        "fulfilment": fulfilment,
        "has_backorder": bool(order.has_backorder),
        "eta": order.tracking_eta.isoformat() if order.tracking_eta else None,
        "delivered_at": _iso_utc_z(order.tracking_delivered_at),
        "summary": _public_summary(order.tracking_summary),
        "last_checked": {
            "distributor": _iso_utc_z(distributor_checked),
            "carriers": {code: _iso_utc_z(at) for code, at in carrier_checks.items()},
        },
        "refresh_available_at": refresh_available_at,
    }
    package_ids = {pkg.id for pkg in pkgs}
    # A box the carrier tracks shows the carrier's delivered, never the distributor's (often reported at pickup).
    carrier_boxes = {pkg.id for pkg in pkgs if order_tracking_services.carrier_watches(pkg)}
    timeline = [
        _serialize_timeline_event(event, package_ids)
        for event in events
        if not (
            event.kind == src_enums.OrderEventKind.PACKAGE_DELIVERED.value
            and event.source == src_enums.OrderEventSource.DISTRIBUTOR.value
            and event.package_id in carrier_boxes
        )
    ]
    return tracking, packages, timeline, pkgs


def _line_package_ids(part_number: typing.Any, pkgs: typing.Sequence[src_models.OrderPackage]) -> typing.List[int]:
    key = order_tracking_services._norm_key(part_number)
    if not key:
        return []
    return [
        pkg.id
        for pkg in pkgs
        if any(
            isinstance(item, dict) and order_tracking_services._norm_key(item.get("part_number")) == key
            for item in (pkg.items or [])
        )
    ]


def _line_label_key(label: typing.Optional[str]) -> typing.Optional[str]:
    """The contract's line enum has no "submitted"."""
    return None if label == tracking_state_domain.FULFILMENT_SUBMITTED else label


def _add_tracked_line_keys(
    lines: typing.List[typing.Dict],
    fulfillment_lines: typing.Optional[typing.List[typing.Dict]],
    pkgs: typing.Sequence[src_models.OrderPackage],
    fallback_status_by_part: typing.Optional[typing.Dict[str, int]] = None,
) -> None:
    """Add the tracked line keys in place. Quantities and the label come from the distributor order's stored
    fulfilment lines (the latest full set the writer saved), matched by part; a line without one gets null, or, where
    ``fallback_status_by_part`` is given (no raw parser: the lines are ours), the label of our own line status."""
    _int = order_tracking_services._int
    _norm = order_tracking_services._norm_key
    raws = [raw for raw in (fulfillment_lines or []) if isinstance(raw, dict)]
    for line in lines:
        key = _norm(line.get("part_number"))
        matched = [raw for raw in raws if key and key in (_norm(raw.get("part_key")), _norm(raw.get("part_number")))]
        keys = {
            "quantity_shipped": None,
            "quantity_backordered": None,
            "quantity_cancelled": None,
            "estimated_ship_date": None,
            "fulfillment_status": None,
        }
        if matched:
            ordered = sum(_int(raw.get("quantity")) for raw in matched) or _int(line.get("quantity"))
            estimates = [
                est
                for est in (order_tracking_services._parse_date(raw.get("estimated_ship_date")) for raw in matched)
                if est
            ]
            facts = tracking_state_domain.LineFacts(
                ordered=ordered,
                shipped=sum(_int(raw.get("quantity_shipped")) for raw in matched),
                backordered=sum(_int(raw.get("quantity_backordered")) for raw in matched),
                cancelled=sum(_int(raw.get("quantity_cancelled")) for raw in matched),
            )
            keys.update(
                quantity_shipped=facts.shipped,
                quantity_backordered=facts.backordered,
                quantity_cancelled=facts.cancelled,
                estimated_ship_date=min(estimates).isoformat() if estimates else None,
                fulfillment_status=_line_label_key(tracking_state_domain.line_label(facts)),
            )
        elif fallback_status_by_part is not None and key in fallback_status_by_part:
            try:
                status = src_enums.PurchaseOrderLineItemStatus(fallback_status_by_part[key])
            except ValueError:
                status = None
            facts = tracking_state_domain.LineFacts(
                ordered=_int(line.get("quantity")), status=status, has_quantities=False
            )
            keys["fulfillment_status"] = _line_label_key(tracking_state_domain.line_label(facts))
        line.update(keys)
        line["package_ids"] = _line_package_ids(line.get("part_number"), pkgs)


def _add_tracked_confirmed_detail(detail: typing.Dict, po: src_models.PurchaseOrder, fulfillment_channel: str) -> None:
    """Phase 3 keys of confirmed-details (and so of refresh-status), tracked plans only."""
    tracking, packages, timeline, pkgs = _tracking_detail(po)
    detail["tracking"] = tracking
    detail["packages"] = packages
    detail["timeline"] = timeline
    detail["invoices"] = [_serialize_invoice(inv) for inv in po.invoices.order_by("invoice_date", "id")]
    fallback = None
    if fulfillment_channel in ("email", "edi"):
        fallback = {
            order_tracking_services._norm_key(li.provider_part.master_part.part_number): li.status
            for li in po.line_items.select_related("provider_part__master_part")
            if li.provider_part.master_part
        }
    pdos = list(po.distributor_orders.all())
    for serialized, pdo in zip(detail["distributor_orders"], pdos):
        if not serialized["line_items"] and len(pdos) == 1:
            # No parsed distributor lines (no raw response stored, or a parser that found none): show our own lines,
            # so a tracked order never renders with an empty line table. Quantities still come from the stored
            # fulfilment lines below.
            serialized["line_items"] = [
                _emailed_distributor_order_line_item(li, {})
                for li in po.line_items.select_related("provider_part__master_part").order_by("id")
            ]
        serialized["ship_date"] = pdo.ship_date.isoformat() if pdo.ship_date else None
        serialized["estimated_delivery_date"] = (
            pdo.estimated_delivery_date.isoformat() if pdo.estimated_delivery_date else None
        )
        serialized["estimated_ship_date"] = pdo.estimated_ship_date.isoformat() if pdo.estimated_ship_date else None
        serialized["delivery_status"] = pdo.delivery_status
        _add_tracked_line_keys(serialized["line_items"], pdo.fulfillment_lines, pkgs, fallback)


def _tracked_external_detail(order: src_models.ExternalPurchaseOrder) -> typing.Dict:
    """Phase 3 keys of the external detail. The TrackingBlock is `tracking_block`: the row's existing `tracking` list of
    {tracking_number, carrier} stays as it is for every plan. The rows keep no per-line quantities, so a line is
    labelled only when the whole order is shipped or cancelled."""
    tracking, packages, timeline, pkgs = _tracking_detail(order)
    lines = [dict(line) for line in (order.line_items or []) if isinstance(line, dict)]
    _add_tracked_line_keys(lines, None, pkgs)
    if order.fulfillment_state in (
        tracking_state_domain.FULFILMENT_SHIPPED,
        tracking_state_domain.FULFILMENT_CANCELLED,
    ):
        for line in lines:
            line["fulfillment_status"] = order.fulfillment_state
            quantity = order_tracking_services._int(line.get("quantity"))
            shipped = order.fulfillment_state == tracking_state_domain.FULFILMENT_SHIPPED
            line["quantity_shipped"] = quantity if shipped else 0
            line["quantity_backordered"] = 0
            line["quantity_cancelled"] = 0 if shipped else quantity
    invoices = [
        {"id": None, **{key: invoice.get(key) for key in _INVOICE_KEYS}}
        for invoice in (order.invoices or [])
        if isinstance(invoice, dict)
    ]
    return {
        "tracking_block": tracking,
        "packages": packages,
        "timeline": timeline,
        "invoices": invoices,
        "line_items": lines,
    }


# -- Capabilities ---------------------------------------------------------------------------


def get_order_capabilities(
    company_id: int, scope: typing.Optional[spaces_services.SpaceScope] = None
) -> typing.List[typing.Dict]:
    """
    Per connected distributor, whether it can order and through which accounts. For a company with the
    multi_spaces flag (``scope.enabled``) the accounts are the ones the current space uses (every visible
    space's in "all"), and each has ``space_ids``, limited to the spaces the caller can see.
    """
    flagged = scope is not None and scope.enabled
    if flagged:
        # The connections the space uses (every visible space's in "all"), one row per distributor: the main
        # space's connection when visible, else the lowest id; its accounts are those of every such connection.
        used_by_provider: typing.Dict[int, typing.Dict[int, typing.Set[int]]] = {}
        for space_id in scope.list_space_ids:
            for provider_id, used_cp in spaces_services.feeds_for(space_id).items():
                used_by_provider.setdefault(provider_id, {}).setdefault(used_cp.id, set()).add(space_id)
        used_ids = [cp_id for per_provider in used_by_provider.values() for cp_id in per_provider]
        loaded_by_id = {
            cp.id: cp
            for cp in src_models.CompanyProviders.objects.filter(id__in=used_ids)
            .select_related("provider")
            .prefetch_related(_active_accounts_prefetch())
        }
        company_providers = []
        siblings_of: typing.Dict[int, typing.List[src_models.CompanyProviders]] = {}
        for provider_id in sorted(used_by_provider):
            group = [loaded_by_id[cp_id] for cp_id in sorted(used_by_provider[provider_id])]
            row_cp = next((cp for cp in group if scope.main_space_id in used_by_provider[provider_id][cp.id]), group[0])
            company_providers.append(row_cp)
            siblings_of[row_cp.id] = group
    else:
        company_providers = (
            src_models.CompanyProviders.objects.filter(company_id=company_id, active=True)
            .select_related("provider")
            .prefetch_related(_active_accounts_prefetch())
        )
    ordering_enabled = billing_services.check_po_checkout_allowed(company_id)[0]
    results = []
    for cp in company_providers:
        # get_adapter() itself is the source of truth for "can THIS connection order right
        # now" — it returns None both when no adapter is registered for the provider kind and
        # when one is but this connection's order credentials aren't configured yet (e.g.
        # Keystone's order credentials are a separate, optional namespace from its catalog
        # feed). Reporting can_order_in_app from supports_ordering() alone (registered in the
        # abstract) would tell the FE ordering is available for connections that would
        # actually fail the moment a quote/order was attempted.
        adapter = order_registry.get_adapter(cp)
        if flagged:
            order_accounts = []
            has_active_accounts = False
            for sibling in siblings_of[cp.id]:
                sibling_accounts, sibling_has_active = _accounts_for_scope(scope, sibling)
                order_accounts.extend(sibling_accounts)
                has_active_accounts = has_active_accounts or sibling_has_active
            # A connection the space uses none of the accounts of stays listed but cannot order for this space.
            used_by_none = not order_accounts and has_active_accounts
        else:
            order_accounts = _serialize_order_accounts(cp)
            used_by_none = False
        results.append(
            {
                "company_provider_id": cp.id,
                "provider_id": cp.provider_id,
                "provider_kind_name": cp.provider.kind_name,
                "provider_name": cp.provider.name,
                # False while this connection is paused for plan limits or the plan has no
                # ordering at all (Scout) -- "paused" / "ordering_enabled" say which.
                "can_order_in_app": bool(adapter) and cp.paused_at is None and ordering_enabled and not used_by_none,
                "paused": cp.paused_at is not None,
                "ordering_enabled": ordering_enabled,
                # 'api' | 'email' | 'edi' | None — see base.DistributorOrderAdapter.fulfillment_channel.
                # Lets the FE show an "Emailed to distributor" style tag without hardcoding
                # which provider kinds are email-based (that's a per-order-account choice now,
                # not fixed per distributor — see src.enums.OrderMethod).
                "fulfillment_channel": adapter.fulfillment_channel() if adapter else None,
                "supports_shipping_method_selection": bool(adapter and adapter.supports_shipping_method_selection()),
                "supports_cancel": bool(adapter and adapter.supports_cancel()),
                # Lets the FE hide/grey out the Invoices tab for a connection whose distributor
                # has no invoice API at all (e.g. WheelPros) instead of just always rendering an
                # empty list with no explanation.
                "supports_invoices": bool(adapter and adapter.supports_invoices()),
                # Every account this connection can order through (see
                # _serialize_order_accounts) — the FE shows an account picker on "Add to PO"
                # only when this has more than one entry; a single-entry list (the common case)
                # means nothing about the existing single-account UX needs to change.
                "order_accounts": order_accounts,
                "has_multiple_order_accounts": len(order_accounts) > 1,
            }
        )
    return results


def get_shipping_methods(
    company_id: int, company_provider_id: int, scope: typing.Optional[spaces_services.SpaceScope] = None
) -> typing.List[typing.Dict]:
    """With a ``scope`` of a flagged company the connection is looked up among the company's and its feed tenants'
    and must be visible (SpaceError 403 space_access_denied)."""
    company_ids = (
        spaces_services.family_company_ids(company_id) if scope is not None and scope.enabled else [company_id]
    )
    cp = (
        src_models.CompanyProviders.objects.filter(id=company_provider_id, company_id__in=company_ids)
        .select_related("provider")
        .first()
    )
    if not cp:
        raise PurchaseOrderServiceError("Distributor connection not found for this company.")
    if scope is not None:
        spaces_services.ensure_connection_visible(scope, cp)
    adapter = order_registry.get_adapter(cp)
    if not adapter or not adapter.supports_shipping_method_selection():
        raise PurchaseOrderServiceError("{} does not support choosing a shipping method.".format(cp.provider.name))
    return [{"code": m.code, "name": m.name, "carrier_name": m.carrier_name} for m in adapter.list_shipping_methods()]


# -- External (distributor-placed) orders -----------------------------------------------------
#
# GET /purchase-orders/external/ -- see docs/tasks/external-orders/contract.md (binding) and
# research-be.md (design dossier) for the full shape/reasoning. A NEW endpoint, not a flag on
# list_purchase_orders/PurchaseOrdersView above -- that one returns a bare List[Dict] today and
# the FE's 141-row table depends on that envelope staying unchanged.


def _iso_utc_z(value: typing.Optional[datetime.datetime]) -> typing.Optional[str]:
    """ISO-8601 UTC with a trailing "Z" -- contract.md requires this exact form for
    discovered_at/last_synced_at, unlike every other PO timestamp in this file (which uses plain
    .isoformat(), producing a "+00:00"-less naive string instead) -- kept local to this section
    rather than changing that shared convention for existing fields nothing here asked to
    change. USE_TZ=False project-wide (see conf.settings_base), so ``value`` is always naive and
    already represents UTC wall-clock time (same assumption every other DateTimeField in this
    codebase already makes) -- formatted directly, never through .astimezone(), which would
    wrongly reinterpret a naive value as the CALLING PROCESS's local timezone instead."""
    if value is None:
        return None
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_external_order_recipient_line(order: src_models.ExternalPurchaseOrder) -> typing.Optional[str]:
    """Same joined-line convention as _build_recipient_line above, over
    ExternalPurchaseOrder's own ship_to_* columns."""
    if not order.ship_to_address1:
        return None
    city_state_zip = " ".join(part for part in (order.ship_to_state, order.ship_to_postal_code) if part)
    parts = [
        order.ship_to_name,
        order.ship_to_address1,
        order.ship_to_address2,
        ", ".join(part for part in (order.ship_to_city, city_state_zip) if part) or None,
        order.ship_to_country,
    ]
    return ", ".join(part for part in parts if part)


# Whether a distributor's order-discovery feed can report a recipient at all. Keystone's
# GetOrderHistory has no name/street/city/postal/phone column and its Electronic Order Web Service
# has no order-detail call to go and fetch one, so a Keystone order we did not place simply has no
# knowable recipient. Absent from this map means "yes, expected to report one".
_SHIP_TO_REPORTABLE_KINDS = {
    src_enums.BrandProviderKind.KEYSTONE.value: False,
}


def _serialize_external_purchase_order(
    order: src_models.ExternalPurchaseOrder,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
    tracked: bool = False,
) -> typing.Dict:
    has_ship_to = any(
        [
            order.ship_to_name,
            order.ship_to_address1,
            order.ship_to_address2,
            order.ship_to_city,
            order.ship_to_state,
            order.ship_to_postal_code,
            order.ship_to_country,
            order.ship_to_phone,
        ]
    )
    ship_to = (
        {
            "name": order.ship_to_name,
            "address1": order.ship_to_address1,
            "address2": order.ship_to_address2,
            "city": order.ship_to_city,
            "state": order.ship_to_state,
            "postal_code": order.ship_to_postal_code,
            "country": order.ship_to_country,
            "phone": order.ship_to_phone,
        }
        if has_ship_to
        else None
    )

    # "authoritative" only for Meyer's own "API Order": "No" flag -- every other distributor's
    # row got here via a PO-number-match inference (see src.enums.ExternalOrderOriginSignal).
    origin_confidence = (
        "authoritative"
        if order.origin_signal == src_enums.ExternalOrderOriginSignal.MEYER_API_ORDER_NO.value
        else "inferred"
    )

    # An order found only in the company's mailbox has no connection or account: the supplier's name stands in.
    provider = order.company_provider.provider if order.company_provider_id else None
    row = {
        "id": order.id,
        "source": order.source or "api",
        "supplier_name": order.supplier_name,
        "company_provider_id": order.company_provider_id,
        "provider_kind_name": provider.kind_name if provider else None,
        "provider_name": provider.name if provider else order.supplier_name,
        "order_account_id": order.order_account_id,
        "order_account_label": order.order_account.label if order.order_account_id else None,
        "distributor_order_number": order.distributor_order_number,
        "customer_po_number": order.customer_po_number,
        "order_date": order.order_date.isoformat() if order.order_date else None,
        "distributor_status": order.distributor_status,
        "origin_confidence": origin_confidence,
        "recipient": _build_external_order_recipient_line(order),
        "ship_to": ship_to,
        "subtotal": _decimal_to_float(order.subtotal),
        "freight": _decimal_to_float(order.freight),
        "total": _decimal_to_float(order.total),
        "line_items": order.line_items or [],
        "distributor_invoice_numbers": order.distributor_invoice_numbers or [],
        "tracking": order.tracking or [],
        "ship_method_code": order.ship_method_code,
        "ship_method": order.ship_method,
        # True when the distributor's own order feed cannot report a recipient at all, as opposed
        # to us simply not having fetched one. Keystone's GetOrderHistory is the case this exists
        # for: it carries no address fields and the service has no order-detail call, so the UI
        # must say "not reported" rather than render a blank the user reads as a bug.
        "ship_to_reportable": _SHIP_TO_REPORTABLE_KINDS.get(provider.kind, True) if provider else True,
        "estimated_delivery_date": (
            order.estimated_delivery_date.isoformat() if order.estimated_delivery_date else None
        ),
        "discovered_at": _iso_utc_z(order.discovered_at),
        "last_synced_at": _iso_utc_z(order.last_synced_at),
    }
    if tracked:
        row.update(_tracking_row_fields(order))
        row["fulfillment_state"] = order.fulfillment_state
        row["order_date_source"] = order.order_date_source
    row = _add_space_fields(row, order.space_id, scope)
    if scope is not None and scope.enabled:
        # Why the order sits in its space ("Why this space"); null for a row stored before the company was flagged.
        row["space_reason"] = order.space_reason_name.lower() if order.space_reason_name else None
        row["space_reason_prefix"] = order.space_reason_prefix
    return row


def _serialize_external_purchase_order_detail(
    order: src_models.ExternalPurchaseOrder,
    scope: typing.Optional[spaces_services.SpaceScope] = None,
    tracked: bool = False,
) -> typing.Dict:
    """The list row plus everything only the detail screen needs. Mirrors what
    _serialize_confirmed_distributor_order gives an app-placed order, with one addition that has
    no app-placed equivalent: status_history. A PurchaseOrder carries a single current status,
    but Keystone returns one row per stage transition, so a discovered order can show its whole
    dated progression (RCV ORD -> ORDER -> PICK -> PACKAGE -> INVOICE -> OUT4DLV -> DELIVRD)."""
    detail = _serialize_external_purchase_order(order, scope, tracked)
    detail["status_history"] = order.status_history or []
    if tracked:
        detail.update(_tracked_external_detail(order))
    return detail


def _polled_connection_status(
    supports_discovery: bool, watermark: typing.Optional[src_models.ExternalOrderSyncWatermark]
) -> typing.Tuple[str, typing.Optional[str], typing.Optional[str]]:
    """(status, last_synced_at_iso, error_message) for one PolledConnection row -- see
    contract.md's PolledConnection table: error_message is non-null ONLY when status=="error"."""
    if not supports_discovery:
        return "not_supported", None, None
    if watermark is None:
        return "never_run", None, None
    last_synced_at_iso = _iso_utc_z(watermark.last_run_at)
    if watermark.last_run_ok:
        return "ok", last_synced_at_iso, None
    return "error", last_synced_at_iso, watermark.last_error


def _polled_connections(
    company_id: int, scope: typing.Optional[spaces_services.SpaceScope] = None
) -> typing.List[typing.Dict]:
    """One row per ACTIVE order account on the company -- including ones that can't discover at
    all (Motor State et al., status="not_supported") -- that's what lets the FE say "this
    distributor can't report outside orders" instead of showing silence. See contract.md's
    PolledConnection section. For a flagged company (``scope``) the accounts are those of the company's and its
    feed tenants' connections that a space in the list scope uses."""
    if scope is not None and scope.enabled:
        accounts = src_models.CompanyProviderOrderAccount.objects.filter(
            company_provider__company_id__in=spaces_services.family_company_ids(company_id),
            company_provider__active=True,
            company_provider_id__in=spaces_services.connection_ids_used_by(scope, scope.list_space_ids),
            active=True,
        )
    else:
        accounts = src_models.CompanyProviderOrderAccount.objects.filter(
            company_provider__company_id=company_id, company_provider__active=True, active=True
        )
    accounts = accounts.select_related("company_provider__provider").order_by("company_provider_id", "id")
    watermarks_by_account_id = {
        w.order_account_id: w for w in src_models.ExternalOrderSyncWatermark.objects.filter(order_account__in=accounts)
    }

    results = []
    for account in accounts:
        cp = account.company_provider
        supports_discovery = order_history_registry.supports_order_discovery(cp.provider.kind)
        status, last_synced_at, error_message = _polled_connection_status(
            supports_discovery, watermarks_by_account_id.get(account.id)
        )
        results.append(
            {
                "company_provider_id": cp.id,
                "provider_kind_name": cp.provider.kind_name,
                "provider_name": cp.provider.name,
                "order_account_id": account.id,
                "order_account_label": account.label,
                "supports_discovery": supports_discovery,
                "last_synced_at": last_synced_at,
                "status": status,
                "error_message": error_message,
            }
        )
    return results


def list_external_purchase_orders(
    company_id: int,
    scope: spaces_services.SpaceScope,
    provider: typing.Optional[str] = None,
    since: typing.Optional[str] = None,
    tracking_state: typing.Optional[str] = None,
) -> typing.Dict:
    """
    GET /purchase-orders/external/'s result -- see contract.md for the full response shape.
    ``provider`` (a BrandProviderKind name, e.g. "MEYER") and ``since`` ("YYYY-MM-DD") are both
    optional filters on ``orders`` only; ``polled_connections`` always lists every active order
    account regardless of either filter, since it describes connections, not individual orders.
    """
    tracked = _tracking_access(company_id)
    qs = _external_orders_queryset(company_id, scope).select_related("company_provider__provider", "order_account")
    if tracked:
        # Untracked plans ignore the parameter so it cannot reveal tracking state.
        qs = _filter_by_tracking_state(qs, tracking_state)
    if provider:
        try:
            provider_kind = src_enums.BrandProviderKind[provider.strip().upper()].value
        except KeyError:
            valid = ", ".join(m.name for m in src_enums.BrandProviderKind)
            raise PurchaseOrderServiceError("Unknown provider '{}'. Valid values: {}".format(provider, valid))
        qs = qs.filter(company_provider__provider__kind=provider_kind)
    if since:
        try:
            since_date = datetime.date.fromisoformat(since)
        except ValueError:
            raise PurchaseOrderServiceError("Invalid 'since' date '{}'; expected YYYY-MM-DD.".format(since))
        qs = qs.filter(order_date__gte=since_date)

    # Newest order first, by the date the distributor says it was placed -- which is what the
    # "Placed" column shows and how the app-placed table is read. Nulls last, because an order
    # the distributor has not dated yet (Premier before it invoices) is not the newest thing that
    # happened; discovered_at breaks ties and orders the undated ones among themselves.
    orders = [
        _serialize_external_purchase_order(order, scope, tracked)
        for order in qs.order_by(F("order_date").desc(nulls_last=True), "-discovered_at")
    ]
    result = {"orders": orders, "polled_connections": _polled_connections(company_id, scope)}
    if scope.enabled:
        result["space_summary"] = _external_space_summary(company_id, scope)
    return result


def _external_orders_queryset(company_id: int, scope: spaces_services.SpaceScope):
    """The orders GET /purchase-orders/external/ lists before its provider and date filters, inside the caller's
    space scope (also what the tracking-state counts count)."""
    qs = src_models.ExternalPurchaseOrder.objects.filter(company_id=company_id)
    if scope.enabled:
        qs = qs.filter(space_id__in=scope.list_space_ids)
    return qs


def _external_space_summary(company_id: int, scope: spaces_services.SpaceScope) -> typing.Dict:
    """Orders per visible space (whatever space is picked) and how many sit in the main space only by default
    (reason main). Pre-migration rows carry reason account, so they never count as default (spec OQ-10)."""
    visible = src_models.ExternalPurchaseOrder.objects.filter(
        company_id=company_id, space_id__in=scope.visible_space_ids
    )
    counts = {str(space_id): 0 for space_id in scope.visible_space_ids}
    for row in visible.values("space_id").annotate(n=Count("id")):
        counts[str(row["space_id"])] = row["n"]
    main_default = visible.filter(
        space_id=scope.main_space_id, space_reason=src_enums.ExternalOrderSpaceReason.MAIN.value
    ).count()
    return {"counts": counts, "main_default_count": main_default}


MAX_MOVE_ORDERS = 500


def move_external_purchase_orders(
    company_id: int,
    user_id: int,
    scope: spaces_services.SpaceScope,
    external_order_ids: typing.Any,
    space_id: typing.Any,
) -> typing.Dict:
    """
    POST /purchase-orders/external/move/ (company admin of a flagged company, AC-29/AC-30): the orders belong to
    ``space_id`` from now on, with reason "moved", so a later sync or re-sort never moves them back. Tracking and
    invoices are columns of the row, so they go with it (D6). Orders already in that space are left alone.
    Returns {"moved": n}.
    """
    spaces_services.require_admin(scope)
    ids = external_order_ids
    if (
        not isinstance(ids, list)
        or not ids
        or len(ids) > MAX_MOVE_ORDERS
        or not all(isinstance(i, int) and not isinstance(i, bool) for i in ids)
    ):
        raise PurchaseOrderServiceError(
            "external_order_ids must be a list of 1 to {} order ids.".format(MAX_MOVE_ORDERS)
        )
    if len(set(ids)) != len(ids):
        raise PurchaseOrderServiceError("external_order_ids must not repeat an order id.")
    if not isinstance(space_id, int) or isinstance(space_id, bool) or space_id not in scope.space_names:
        raise PurchaseOrderServiceError("space_id is not a space of this company.")
    with transaction.atomic():
        orders = list(
            src_models.ExternalPurchaseOrder.objects.select_for_update().filter(company_id=company_id, id__in=set(ids))
        )
        if len(orders) != len(set(ids)):
            raise PurchaseOrderServiceError("Some of those orders were not found.")
        to_move = [order.id for order in orders if order.space_id != space_id]
        moved = src_models.ExternalPurchaseOrder.objects.filter(id__in=to_move).update(
            space_id=space_id,
            space_reason=src_enums.ExternalOrderSpaceReason.MOVED.value,
            space_reason_name=src_enums.ExternalOrderSpaceReason.MOVED.name,
            space_reason_prefix=None,
            space_moved_by_id=_profile_id(company_id, user_id),
            space_moved_at=django_timezone.now(),
        )
    return {"moved": moved}


def _profile_id(company_id: int, user_id: int) -> typing.Optional[int]:
    return (
        src_models.UserProfile.objects.filter(company_id=company_id, user_id=user_id)
        .values_list("id", flat=True)
        .first()
    )


def get_external_purchase_order(
    company_id: int, scope: spaces_services.SpaceScope, external_order_id: int
) -> typing.Dict:
    """
    GET /purchase-orders/external/<id>/. Scoped by company_id from the caller's token, never from
    a request parameter -- an id belonging to another tenant reads as not found rather than
    leaking its existence.
    """
    order = (
        src_models.ExternalPurchaseOrder.objects.filter(company_id=company_id, id=external_order_id)
        .select_related("company_provider__provider", "order_account")
        .first()
    )
    if order is None:
        raise PurchaseOrderServiceError("External order {} was not found.".format(external_order_id))
    spaces_services.ensure_visible(scope, order.space_id)
    return _serialize_external_purchase_order_detail(order, scope, _tracking_access(company_id))
