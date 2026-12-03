"""
Common interface every distributor order adapter implements (Turn14, Keystone, Premier,
Meyer — the four distributors whose APIs support placing an order). Distributors without an
adapter registered in ``registry.py`` are treated as "quote-only via redirect link"; nothing
here is invoked for them.

Kept separate from ``src/integrations/clients/`` and ``src/integrations/services/`` (the
existing read-only catalog-sync layer) because order APIs use entirely different transports
per distributor (SOAP vs REST, different auth schemes) and are a distinct, write-capable
capability layered on top.
"""
import abc
import dataclasses
import datetime
import decimal
import typing

from src import enums as src_enums
from src import models as src_models
from src.domain import space_prefix
from src.integrations.orders import exceptions as order_exceptions


@dataclasses.dataclass
class ShipToAddress:
    name: str
    address1: str
    city: str
    state: str
    postal_code: str
    country: str
    address2: typing.Optional[str] = None
    attention: typing.Optional[str] = None
    phone: typing.Optional[str] = None
    email: typing.Optional[str] = None
    # Ship to the shop's own address (True) vs. drop-ship to an end customer (False) — set from
    # the FE's review-cart request and passed through to whichever adapter has an equivalent
    # concept (currently only Turn14's recipient.is_shop_address; see turn_14.py). Defaults False
    # to match the hardcoded value every adapter used before this field existed.
    is_shop_address: bool = False


@dataclasses.dataclass
class OrderLineItemRequest:
    """One line item to quote/order, keyed to our own PurchaseOrderLineItem."""

    line_item_id: int
    provider_part: src_models.ProviderPart
    quantity: int
    additional_info: typing.Optional[str] = None


@dataclasses.dataclass
class ShipOption:
    service_level_code: str
    service_level_name: str
    estimated_delivery_date: typing.Optional[datetime.date] = None
    cost: typing.Optional[decimal.Decimal] = None
    # Number of business days in transit (distinct from estimated_delivery_date — some
    # distributors, Turn14 included, give only one or the other per option).
    days_in_transit: typing.Optional[int] = None
    # Distributor's own marketing/eligibility blurb for this specific option (e.g. Turn14's
    # "Preferred Access $9.75 Flat Rate ... For Powersports" text) — display-only, and NOT a
    # substitute for service_level_name: most options don't carry one at all, and where present
    # it describes eligibility/terms, not a clean carrier/method name.
    verbose_eta: typing.Optional[str] = None
    # The identifier to send back when SELECTING this exact priced option — e.g. Turn14's
    # shipping_quote_id, which is distinct from and more specific than service_level_code (one
    # code can recur across many shipments/quotes; this id is unique to this one priced
    # quote-line and is what submit_order must send to actually choose it). Distributors with
    # no separate quote-scoped id (Keystone/Meyer/Premier — their create-order calls take one
    # plain method code for the whole order) just set this equal to service_level_code.
    quote_option_id: typing.Optional[str] = None


@dataclasses.dataclass
class LinePromotion:
    """A distributor-applied discount on a quoted line (e.g. Turn14's per-item pricing promos)
    — NOT already netted into the distributor's own unit_price/line_total in the raw response;
    adapters must compute and attach it separately (see turn_14.py: Turn14 reports a per-unit
    promo_amount plus a promo_qty, and ``amount`` here must be the two multiplied together — the
    real total to deduct — not the bare per-unit rate). Subtracted from
    ShippingQuoteLine.distributor_line_total to produce
    PurchaseOrderLineItem.distributor_net_line_total, which IS what feeds po.subtotal (see
    compute_totals) — this never touches unit_cost/line_total themselves, which stay our
    frozen catalog pricing regardless."""

    description: str
    amount: typing.Optional[decimal.Decimal] = None


@dataclasses.dataclass
class LineFee:
    """A distributor-applied fee that isn't tied to any specific line item (e.g. Turn14's
    per-shipment dropship fee) — display-only, surfaced separately from per-line pricing and
    never fed into our own subtotal/total math (see ShippingQuoteResult.fees)."""

    fee_type: str
    description: str
    amount: typing.Optional[decimal.Decimal] = None


@dataclasses.dataclass
class ShippingQuoteLine:
    line_item_id: int
    provider_external_id: str
    quantity_available: int
    quantity_backordered: int = 0
    warehouse_code: typing.Optional[str] = None
    # Human-readable label for warehouse_code (e.g. "Hatfield, PA"), when the distributor
    # exposes a location catalog we can decode it against — null for distributors/adapters that
    # don't have one. Display-only; warehouse_code remains the identifier for selection/dedup.
    warehouse_name: typing.Optional[str] = None
    manufacturer_esd: typing.Optional[datetime.date] = None
    ship_options: typing.List[ShipOption] = dataclasses.field(default_factory=list)
    # Normalized flags, e.g. "kit", "backorder", "must_order_case_qty", "blocked".
    flags: typing.List[str] = dataclasses.field(default_factory=list)
    # Per-item promos active on this quote (see LinePromotion) — same list on every shipment
    # line for a given item_id, since the promo applies to the item as a whole, not per-shipment.
    promotions: typing.List[LinePromotion] = dataclasses.field(default_factory=list)
    # Distributor's own quoted price for THIS shipment-split (gross, before promotions).
    # Summed across every split for this item_id and netted against promotions to produce
    # PurchaseOrderLineItem.distributor_net_line_total, which drives po.subtotal when present
    # (see compute_totals) — this is the authoritative billing price once a quote has
    # returned one; it never overwrites unit_cost/line_total themselves, which stay our frozen
    # catalog pricing (used as a fallback only for distributors that don't quote per-item
    # pricing). unit_price is normally stable across every split for the same item_id;
    # line_total is per-split (unit_price * this split's quantity), not the item's overall total.
    distributor_unit_price: typing.Optional[decimal.Decimal] = None
    distributor_line_total: typing.Optional[decimal.Decimal] = None


@dataclasses.dataclass
class ShippingQuoteResult:
    lines: typing.List[ShippingQuoteLine]
    # Opaque distributor-specific token(s) needed later to submit against this exact quote
    # (e.g. Turn14's quote_id + per-location shipping_quote_id). Stored verbatim on
    # PurchaseOrder.quote_raw_response and handed back to submit_order() unchanged.
    raw_response: typing.Dict
    # Distributor's own quoted grand total across every line (gross, before any shipping
    # method is selected) — display-only, never fed into PurchaseOrder.total (our own frozen
    # catalog pricing stays authoritative for billing).
    distributor_total: typing.Optional[decimal.Decimal] = None
    # Fees that apply to the order as a whole rather than any specific line (e.g. a dropship
    # fee) — see LineFee. Display-only, same reasoning as distributor_total.
    fees: typing.List[LineFee] = dataclasses.field(default_factory=list)
    # The logical request body/params this adapter actually sent for the quote call (never
    # includes credentials — those are header/transport-level on every adapter, not part of
    # the body built here). Recorded verbatim on PurchaseOrderSubmissionAttempt.request_payload
    # so a bad/rejected quote can be diagnosed without reproducing it by hand. None only when an
    # adapter hasn't been updated to populate it yet.
    request_payload: typing.Optional[typing.Dict] = None


@dataclasses.dataclass
class LineItemPlacement:
    line_item_id: int
    distributor_order_number: str
    quantity_confirmed: int
    quantity_backordered: int = 0
    warehouse_code: typing.Optional[str] = None
    status_code: typing.Optional[str] = None
    status_message: typing.Optional[str] = None


@dataclasses.dataclass
class DistributorOrderResult:
    """
    One submit_order() call can yield more than one distributor-side order number — either
    genuinely separate orders (Meyer's ``Orders`` array) or one order with several fulfilling
    warehouses (Keystone, Turn14's single-order/multi-shipment shape). Both are represented
    the same way here: one or more distinct ``distributor_order_number`` values, each with
    its own PurchaseOrderDistributorOrder row.
    """

    distributor_order_numbers: typing.List[str]
    line_item_placements: typing.List[LineItemPlacement]
    raw_response: typing.Dict
    # Same role as ShippingQuoteResult.request_payload, for the submit call.
    request_payload: typing.Optional[typing.Dict] = None
    # True (default — current behavior for every adapter that existed before this field) means
    # distributor_order_numbers represents a real distributor-side confirmation, so the caller
    # should mark the PurchaseOrder CONFIRMED. False means distributor_order_numbers is a
    # placeholder reference (EmailOrderAdapter sets this to our own po_number/po_name, since
    # emailing a rep doesn't confirm anything) — the PO should stay SUBMITTED even though a
    # PurchaseOrderDistributorOrder row was created. See
    # src.integrations.services.purchase_order_jobs._run_submit's status rollup.
    distributor_confirmed: bool = True


@dataclasses.dataclass
class FulfillmentLine:
    """One line of a distributor order as the distributor last reported it (order tracking). ``part_key`` is the
    distributor's own key for the part, matched to ``ProviderPart.provider_external_id`` by the tracking writer
    (src.integrations.services.order_tracking); ``quantity`` is the ordered quantity. Quantities are absolute, not
    deltas: the latest set replaces the stored one, so a decrease (a backorder filled) is carried through."""

    part_key: str
    part_number: typing.Optional[str] = None
    quantity: int = 0
    quantity_shipped: int = 0
    quantity_backordered: int = 0
    quantity_cancelled: int = 0
    estimated_ship_date: typing.Optional[datetime.date] = None
    status: typing.Optional[str] = None


@dataclasses.dataclass
class PackageInfo:
    """One box a distributor order shipped in. No tracking number + ``is_distributor_truck`` means a distributor
    truck delivery (stored under the package key ``truck:<distributor order number>``)."""

    tracking_number: typing.Optional[str] = None
    carrier_raw: typing.Optional[str] = None
    service: typing.Optional[str] = None
    ship_date: typing.Optional[datetime.date] = None
    items: typing.List[typing.Dict] = dataclasses.field(default_factory=list)  # [{part_number, quantity}]
    delivered_at: typing.Optional[datetime.datetime] = None
    # "in_transit" | "delivered" | None (no signal), as the distributor reports it.
    delivery_status: typing.Optional[str] = None
    is_distributor_truck: bool = False


@dataclasses.dataclass
class StatusEvent:
    """One thing that happened, as the distributor reports it. ``occurred_at`` None means "no time reported": the
    writer then records the first time we saw the fact (subject to the deploy cutoff). ``time_basis`` is "utc",
    "local" (as reported, zone unknown) or "date" (a date only). ``dedup_token`` identifies the fact (an invoice
    number, a tracking number, a stage) so writing it twice never duplicates it. ``tracking_number`` ties a package
    event to its box."""

    kind: src_enums.OrderEventKind
    occurred_at: typing.Optional[datetime.datetime] = None
    time_basis: str = "utc"
    label: typing.Optional[str] = None
    detail: typing.Optional[str] = None
    dedup_token: typing.Optional[str] = None
    tracking_number: typing.Optional[str] = None


@dataclasses.dataclass
class DistributorOrderStatus:
    distributor_order_number: str
    status_code: str
    tracking_numbers: typing.List[str] = dataclasses.field(default_factory=list)
    carrier: typing.Optional[str] = None
    raw_response: typing.Optional[typing.Dict] = None
    # Populated only where a distributor's status/tracking response actually says so (Meyer's
    # SalesTracking DeliveryETA/DeliveryDate, WheelPros' realtime tracking events, Turn14's
    # tracking/package_details ship_date) — left None everywhere else rather than guessed.
    ship_date: typing.Optional[datetime.date] = None
    estimated_delivery_date: typing.Optional[datetime.date] = None
    # Normalized to "in_transit" / "delivered" / "cancelled", or None when the distributor gives
    # no signal beyond status_code itself.
    delivery_status: typing.Optional[str] = None
    # Order tracking (all default empty/None; see src.integrations.services.order_tracking). ``lines`` is the full
    # latest line set for this distributor order (empty = the distributor gives no line detail, or the fetch had
    # none, in which case stored lines are kept). ``closed`` and ``fully_invoiced`` are the distributor's own
    # order-level signals; they are recorded but never decide a PO's status.
    lines: typing.List[FulfillmentLine] = dataclasses.field(default_factory=list)
    packages: typing.List[PackageInfo] = dataclasses.field(default_factory=list)
    events: typing.List[StatusEvent] = dataclasses.field(default_factory=list)
    order_date: typing.Optional[datetime.date] = None
    estimated_ship_date: typing.Optional[datetime.date] = None
    closed: typing.Optional[bool] = None
    fully_invoiced: typing.Optional[bool] = None


@dataclasses.dataclass
class OrderStatusResult:
    orders: typing.List[DistributorOrderStatus]


@dataclasses.dataclass
class InvoiceTrackingEntry:
    """One tracking number on an invoice, paired with the ship method it actually went out on
    (an invoice can carry more than one package/tracking number — e.g. Turn14's own invoice
    dashboard lists each separately)."""

    ship_method: typing.Optional[str] = None
    tracking_number: typing.Optional[str] = None


@dataclasses.dataclass
class InvoiceLineItem:
    """One billed line on a DistributorInvoice — only populated by adapters whose invoice
    response actually itemizes lines (Turn14, Premier); left as an empty list by adapters that
    only have header-level invoice data (Keystone's synthesized invoice) or none at all."""

    part_number: typing.Optional[str] = None
    description: typing.Optional[str] = None
    quantity: typing.Optional[int] = None
    unit_price: typing.Optional[decimal.Decimal] = None
    total_price: typing.Optional[decimal.Decimal] = None
    warehouse_code: typing.Optional[str] = None


@dataclasses.dataclass
class DistributorInvoice:
    """
    A distributor-issued invoice for (part of) a PurchaseOrder — created once items actually
    ship, not at order-placement time, so a single PO commonly accumulates more than one of
    these over its lifetime (e.g. an immediate shipment plus a later backorder release). Only
    returned by adapters where supports_invoices() is True (currently Turn14 — see
    GET /v1/invoices/po/{purchase_order_number}).
    """

    invoice_number: str
    invoice_date: typing.Optional[datetime.date] = None
    # The distributor's own order id this invoice was issued against, when the response states
    # one — informational only, not used to look anything up (see PurchaseOrderInvoice).
    distributor_order_number: typing.Optional[str] = None
    # The distributor's customer-facing "website" order number, when distinct from its
    # internal order id (Turn14's `website_order_number`) — the number a customer support
    # rep on the distributor's side would actually recognize.
    website_order_number: typing.Optional[str] = None
    total_price: typing.Optional[decimal.Decimal] = None
    freight: typing.Optional[decimal.Decimal] = None
    discount_amount: typing.Optional[decimal.Decimal] = None
    paid_amount: typing.Optional[decimal.Decimal] = None
    amount_due: typing.Optional[decimal.Decimal] = None
    tracking: typing.List[InvoiceTrackingEntry] = dataclasses.field(default_factory=list)
    line_items: typing.List[InvoiceLineItem] = dataclasses.field(default_factory=list)
    comments: typing.Optional[str] = None
    raw_response: typing.Optional[typing.Dict] = None


@dataclasses.dataclass
class StatusAndInvoices:
    """What one tracked check fetched for a PO: one status per distributor order and, where the same payload (or
    one extra call the adapter was told to make) yielded them, the invoices. ``invoices`` None = not fetched this
    time (stored invoices still count); an empty list = fetched, none yet. ``calls`` is how many distributor API
    calls the check really made, for the per-connection budget and the run summary."""

    statuses: typing.List["DistributorOrderStatus"]
    invoices: typing.Optional[typing.List["DistributorInvoice"]] = None
    calls: int = 0
    # Adapter-specific facts the handler stores next to the raw response (e.g. when billing was last read).
    extra: typing.Dict[str, typing.Any] = dataclasses.field(default_factory=dict)


def invoice_events(invoices: typing.Iterable["DistributorInvoice"]) -> typing.List["StatusEvent"]:
    """One "Invoiced" event per invoice, dated by the invoice date when the distributor gives one (a date, no time of
    day), else left unreported so the writer records when we first saw it."""
    events = []
    for invoice in invoices:
        events.append(
            StatusEvent(
                kind=src_enums.OrderEventKind.INVOICED,
                occurred_at=(
                    datetime.datetime.combine(invoice.invoice_date, datetime.time(0, 0))
                    if invoice.invoice_date
                    else None
                ),
                time_basis="date",
                detail="Invoice {}".format(invoice.invoice_number),
                dedup_token=invoice.invoice_number,
            )
        )
    return events


@dataclasses.dataclass
class ShippingMethod:
    """One entry in a distributor's catalog of selectable shipping methods (e.g. from
    Turn14's GET /v1/shipping). This is a name/carrier catalog, not a priced quote — most
    distributor APIs (Turn14 included) only compute an actual price for ONE method per
    quote call, so picking a method here is "filter the next quote to this carrier," not
    "compare live prices across methods in one call"."""

    code: str
    name: str
    carrier_name: typing.Optional[str] = None


def resolve_po_number(purchase_order: src_models.PurchaseOrder) -> str:
    """
    The PO/reference number every adapter must send to the distributor and look status up
    by — the customer-supplied ``po_name`` when one was given at submit time (POST .../submit/
    body: ``{po_name}``), else our own ``po_number``, with the space's ``po_prefix`` in front when
    the PO has one (null for the main space and every PO that existed before spaces, so those are
    unchanged). Every adapter's submit_order()
    AND get_order_status() must use this, not ``purchase_order.po_number`` directly, since
    whichever value the distributor actually recorded the order under is the only one a later
    status lookup can find it by.
    """
    return space_prefix.apply_prefix(purchase_order.po_prefix, purchase_order.po_name or purchase_order.po_number)


class DistributorOrderAdapter(abc.ABC):
    """
    One instance per CompanyProviders connection AND order account (holds that account's
    credentials — see src.integrations.credentials.get_order_credentials). ``order_account``
    is None for the connection's implicit default account (the overwhelming majority of
    connections, which only ever have one account); only set when a company has configured more
    than one named account (src.models.CompanyProviderOrderAccount) and a specific one was
    explicitly selected. Only implemented for distributors whose order API is registered in
    ``registry.py``.
    """

    provider_kind: int  # src.enums.BrandProviderKind value, set by each subclass

    def __init__(
        self,
        company_provider: src_models.CompanyProviders,
        order_account: typing.Optional[src_models.CompanyProviderOrderAccount] = None,
    ) -> None:
        self.company_provider = company_provider
        self.order_account = order_account

    @abc.abstractmethod
    def get_shipping_quote(
        self,
        line_items: typing.List[OrderLineItemRequest],
        ship_to: ShipToAddress,
        ship_method: typing.Optional[str] = None,
    ) -> ShippingQuoteResult:
        """
        Non-committal availability/pricing/shipping lookup. Safe to call repeatedly.

        ``ship_method``, when given, is a code from list_shipping_methods() — implementations
        should use it to FILTER the quote to that carrier/method (some distributors, Turn14
        included, only compute a price for one method per call; there is no live
        cross-method comparison within a single quote). Leave None to get the distributor's
        own default/cheapest pick.
        """
        raise NotImplementedError

    @abc.abstractmethod
    def submit_order(
        self,
        purchase_order: src_models.PurchaseOrder,
        line_items: typing.List[OrderLineItemRequest],
        ship_to: ShipToAddress,
    ) -> DistributorOrderResult:
        """
        Places the order for real. Where the distributor supports a dedup key (e.g. Meyer's
        CustPO), implementations should treat resubmission with the same
        ``purchase_order.po_number`` as idempotent. Where it does not (Keystone), the caller
        (the PurchaseOrderJob runner) is responsible for at-most-once execution via job
        state — this method does not attempt its own dedup in that case.
        """
        raise NotImplementedError

    @abc.abstractmethod
    def get_order_status(self, purchase_order: src_models.PurchaseOrder) -> OrderStatusResult:
        """Polls current status/tracking for every distributor order linked to this PO."""
        raise NotImplementedError

    @abc.abstractmethod
    def cancel_order(self, purchase_order: src_models.PurchaseOrder) -> bool:
        """
        Best-effort cancel. Returns False (does not raise) when the distributor's order has
        already progressed past a cancellable state. Only called when supports_cancel() is
        True; callers should surface OrderNotSupportedError to the user otherwise.
        """
        raise NotImplementedError

    def supports_cancel(self) -> bool:
        """Override to return False for distributors with no cancel endpoint at all."""
        return True

    def supports_shipping_method_selection(self) -> bool:
        """Override to return True for distributors whose adapter implements
        list_shipping_methods(). False by default — the UI should hide the picker and rely
        on the distributor's own default/cheapest pick."""
        return False

    def list_shipping_methods(self) -> typing.List[ShippingMethod]:
        """
        Catalog of selectable shipping method codes/names for this connection. Only called
        when supports_shipping_method_selection() is True. Not priced — see
        get_shipping_quote's ``ship_method`` param for how a selection actually affects cost.
        """
        raise NotImplementedError

    def supports_invoices(self) -> bool:
        """Override to return True for distributors whose adapter implements get_invoices()."""
        return False

    # Declared as a class attribute as well as a method so callers can ask "what channel is
    # this distributor?" without constructing an adapter — construction requires credentials,
    # which a PO's order account may no longer resolve after a later credential change, and the
    # channel is a property of the distributor rather than of one account's configuration. See
    # registry.fulfillment_channel_for_kind.
    fulfillment_channel_name: str = "api"

    def fulfillment_channel(self) -> str:
        """
        'api' (default), 'email' or 'edi' — lets callers (get_order_capabilities(),
        _serialize_purchase_order) surface how a PO was actually placed without hardcoding a
        list of which distributor kinds are which. 'email' is EmailOrderAdapter; 'edi' is
        RoughCountryEdiOrderAdapter, where submitting delivers a file and confirmation arrives
        separately, hours later.
        """
        return self.fulfillment_channel_name

    def get_status_and_invoices(
        self,
        purchase_order: src_models.PurchaseOrder,
        before_call: typing.Optional[typing.Callable[[], None]] = None,
        invoices_due: typing.Optional[typing.Callable[[typing.List[DistributorOrderStatus]], bool]] = None,
    ) -> StatusAndInvoices:
        """Order tracking: one status per distributor order of this PO and the invoices, each distributor order
        fetched exactly once (never one fetch per distributor order inside a loop over all of them). ``before_call``
        is invoked before EVERY distributor API call (it charges the per-connection budget and may raise
        RateBudgetExhausted). ``invoices_due`` is asked after the status fetch whether an extra invoice call is worth
        making (only adapters whose invoices cost an extra call consult it). Implemented by the adapters the tracked
        refresh serves through the generic handler; the others expose per-reference methods instead."""
        raise order_exceptions.OrderNotSupportedError(
            "get_status_and_invoices is not implemented for this distributor."
        )

    def get_invoices(self, purchase_order: src_models.PurchaseOrder) -> typing.List[DistributorInvoice]:
        """
        Fetch every invoice issued against this PO so far. Only called when
        supports_invoices() is True — invoices are created once items actually ship (not at
        order-placement time), so this can return an empty list for a while after submit, and
        can grow over the PO's lifetime as backordered items eventually ship separately.
        """
        raise NotImplementedError
