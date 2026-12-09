import enum


class CompanyStatus(enum.Enum):
    ACTIVE = 1
    INACTIVE = 2


class IntegrationDestinationType(enum.Enum):
    BIGCOMMERCE = 1


class IntegrationDestinationStatus(enum.Enum):
    ACTIVE = 1
    INACTIVE = 2


class ShopManagementProviderKind(enum.Enum):
    """Specific shop-management vendor. Separate from BrandProviderKind on purpose — a shop
    management system isn't a parts source and shouldn't share the distributor kind namespace."""

    SHOPMONKEY = 1


class ShopManagementProviderStatus(enum.Enum):
    ACTIVE = 1
    INACTIVE = 2


class ShopManagementConnectionStatus(enum.Enum):
    """Connectivity status for a CompanyShopManagementProviders connection, set synchronously
    from test_connection() at connect/update time. Simpler than CompanyProviderConnectionStatus
    (no INGESTING/WAITING) since there's no background feed to sync — just an API key check."""

    CONNECTED = 1
    FAILING = 2


class ShopMonkeySyncStatus(enum.Enum):
    """Status for ShopMonkeySyncVendor/ShopMonkeySyncBrand -- mirrors the old standalone tool's
    InventoryVendorStatus/InventoryBrandStatus one-for-one. INACTIVE until the vendor/brand is
    actually created on ShopMonkey (shopmonkey_external_id set), ACTIVE after."""

    ACTIVE = 1
    INACTIVE = 2


class ShopMonkeySyncPartStatus(enum.Enum):
    """Mirrors the old tool's InventoryPartStatus one-for-one, including the ERROR state for a
    part whose last push to ShopMonkey failed."""

    ACTIVE = 1
    INACTIVE = 2
    ERROR = 3
    # Deliberately kept out of ShopMonkey: the part was deleted in the shop after the old tool last tracked it, and
    # the shop asked for it to stay deleted. The sync never creates, updates or marks it. Stored as a plain
    # number in an existing integer column, so it needs no migration.
    SKIPPED = 4


class ShopMonkeySyncExecutionStatus(enum.Enum):
    """Mirrors the old tool's ExecutionStatus (string-valued there too, not int) for
    ShopMonkeySyncExecution. QUEUED is new (Phase 3): a "run now" request creates a QUEUED
    execution and returns immediately; process_shopmonkey_sync_jobs claims it and flips it to
    RUNNING before actually calling ShopMonkey. The scheduled (cron) sync still goes straight to
    RUNNING, bypassing QUEUED entirely -- see sync_brand_parts."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    FINISHED = "FINISHED"
    FAILURE = "FAILURE"


class BrandProvider(enum.Enum):
    CATALOG = 1
    DISTRIBUTOR = 2


class BrandProviderKind(enum.Enum):
    TURN_14 = 1
    SDC = 2
    KEYSTONE = 3
    ROUGH_COUNTRY = 4
    WHEELPROS = 5
    MEYER = 6
    ATECH = 7
    DLG = 8
    # Coming soon distributors
    ATD = 9
    ALLPRO_DISTRIBUTING = 10
    AUTOMATIC_DISTRIBUTORS = 11
    CTP_DISTRIBUTORS = 12
    CROWN_AUTOMOTIVE = 13
    DIX_PERF_NORTH = 14
    EARL_OWEN = 15
    ELITE_WHEEL = 16
    FASTCO = 17
    GRANDWEST_ENTERPRISES = 18
    HELMHOUSE = 19
    HOLLEY_PERFORMANCE = 20
    THIBAULT = 21
    MARCOR = 22
    MOTOR_STATE_DISTRIBUTING = 23
    OVERLAND_VEHICLE_SYSTEMS = 24
    PARTS_AUTHORITY = 25
    PARTS_CANADA = 26
    PARTS_UNLIMITED = 27
    PREMIER_PERFORMANCE = 28
    SSF_IMPORTED_AUTO_PARTS = 29
    THE_WHEEL_GROUP = 30
    THIBERT = 31
    WESTERN_POWER_SPORTS = 32
    XDP = 33
    ASAP_NETWORK = 34
    VOSSEN = 35
    TIRERACK = 36
    QUADRATEC = 37
    TRI_STATE = 38
    SB = 39
    THOROUGHBRED_DIESEL = 40
    NTW = 41
    RANDYS_WORLDWIDE = 42
    DEMON = 43


class ProductType(enum.Enum):
    """
    What a ``MasterPart`` physically is. Stored on ``MasterPart.product_type``.

    String-valued, unlike every other enum in this module, on purpose: the value is written
    verbatim into the Meilisearch ``parts`` index as a filter term (``product_type = "wheel"``),
    and classifying 3.2M rows means a lot of ad-hoc coverage SQL where ``= 'wheel'`` beats
    remembering that 2 means wheel.

    ``PART`` is everything that is not a rim or a tire -- lug nuts, center caps, spacers, TPMS
    sensors, valve stems, inner tubes and tire chains all land here. See
    ``src.integrations.utils.product_type`` for the rules and why accessories are excluded.

    There is deliberately no ``UNKNOWN`` member: a part we cannot classify is left NULL rather
    than labelled, so the gap stays measurable instead of being absorbed into ``PART``.
    """

    PART = "part"
    WHEEL = "wheel"
    TIRE = "tire"


class BrandProviderStatus(enum.Enum):
    ACTIVE = 1
    INACTIVE = 2


class CompanyBrandStatus(enum.Enum):
    ACTIVE = 1
    INACTIVE = 2


class DestinationExecutionRunStatus(enum.Enum):
    STARTED = 1
    COMPLETED = 2
    FAILED = 3


class ScheduledTaskExecutionStatus(enum.Enum):
    """Status for scheduled task / cron execution audit records."""

    STARTED = 1
    COMPLETED = 2
    FAILED = 3
    SKIPPED = 4  # e.g. early exit when no work to do


class IntegrationPricingSyncJobStatus(enum.Enum):
    """Queue status for per-company-provider pricing sync jobs (cron-processed)."""

    OPEN = 1
    RUNNING = 2
    COMPLETED = 3
    FAILED = 4


class CompanyProviderConnectionStatus(enum.Enum):
    """
    Live connectivity/sync status for a CompanyProviders connection. Refreshed by the
    check_company_provider_connections cron for rows where initial_sync_completed is False;
    set to CONNECTED directly by integration_pricing_sync_jobs once that flips True.
    """

    CONNECTED = 1  # credentials valid and the initial pricing sync has completed
    INGESTING = 2  # credentials valid (or relay file received); initial sync not finished yet
    WAITING = 3  # credentials valid, but relay-provisioned and the distributor's file hasn't arrived yet
    FAILING = 4  # credentials/connectivity check failed


class CompanyProviderOrderConnectionStatus(enum.Enum):
    """
    Order-placement connectivity status for a CompanyProviders connection — independent of
    (and always a separate check from) the feed status above. Ordering is meaningless without
    a live feed, so CONNECTED requires both valid order credentials AND the feed itself being
    CompanyProviderConnectionStatus.CONNECTED; WAITING models "order credentials check out fine,
    but the feed hasn't finished its initial sync yet". Refreshed at connect/update time and by
    the check_company_provider_connections cron (independently of feed initial_sync_completed,
    since order credentials can go stale on their own — e.g. a rotated API key).
    """

    CONNECTED = 1  # order credentials valid AND feed status is CONNECTED
    WAITING = 2  # order credentials valid, but feed status isn't CONNECTED yet
    ERROR = 3  # order credentials invalid, or the order connectivity check failed


class OrderMethod(enum.Enum):
    """
    Which channel a CompanyProviderOrderAccount currently places orders through. API is the
    default/legacy behavior (unchanged for every account that existed before this field). EMAIL
    routes submit_order()/get_shipping_quote()/cancel_order() through EmailOrderAdapter instead
    of the distributor-specific adapter in orders.registry — see
    src.integrations.orders.registry.get_adapter(). Switching between the two is non-destructive:
    an account's credentials JSON can hold both API and email fields at once, so toggling never
    loses previously-entered values, and subsystems that read order credentials directly rather
    than through orders.registry (e.g. src.integrations.live_inventory) are unaffected either way.
    """

    API = 1
    EMAIL = 2


class NotificationEmailType(enum.Enum):
    """Kind of transactional notification email logged in NotificationEmailLog."""

    FIRST_SYNC_COMPLETED = 1
    PURCHASE_ORDER_EMAILED = 2
    # Plan expiry / downgrade lifecycle (src.api.services.plan_lifecycle).
    TRIAL_ENDING_7D = 3
    TRIAL_ENDING_1D = 4
    TRIAL_ENDED = 5
    PLAN_RESTORED = 6
    # Direct brand access workflow (src.integrations.services.notifications).
    DIRECT_BRAND_REQUEST_RECEIVED = 7
    DIRECT_BRAND_APPROVED = 8
    DIRECT_BRAND_DECLINED = 9
    DIRECT_BRAND_REVOKED = 10
    DIRECT_BRAND_STAFF_NOTICE = 11
    # Lanyard review results to the shop (src.api.services.lanyard).
    LANYARD_SHOP_UPDATE = 12
    # A shop that shares its Lanyard with a brand dropped a level (src.api.services.lanyard_alerts).
    LANYARD_BRAND_ALERT = 13
    # A code sent to an address on the shop's website domain (src.api.services.lanyard_level4, Level 4).
    LANYARD_WEBSITE_CODE = 14
    # The confirm link to the email of whoever submitted a Lanyard (src.api.services.lanyard, Level 1).
    LANYARD_EMAIL_CONFIRM = 15


class NotificationEmailStatus(enum.Enum):
    SENT = 1
    FAILED = 2


class PurchaseOrderStatus(enum.Enum):
    """
    Lifecycle status for an internal PurchaseOrder. DRAFT doubles as the per-distributor
    "Add to PO" cart (see purchase_order_jobs / cart API) until a staff user reviews and
    quotes it — it is not just a pre-submission state.
    """

    DRAFT = 1
    QUOTED = 2
    SUBMITTING = 3
    SUBMITTED = 4
    CONFIRMED = 5
    PARTIALLY_FULFILLED = 6
    FULFILLED = 7
    CANCELLED = 8
    FAILED = 9
    # A PO that never became a real distributor order (DRAFT/QUOTED/FAILED, regardless of
    # whether FAILED reached the distributor and was rejected there) that the user explicitly
    # gave up on — see purchase_orders.discard_purchase_order. Distinct from CANCELLED, which
    # means a real distributor order existed and was successfully reversed; DISCARDED never
    # involves a distributor call at all. Hidden from both the cart and order-history views,
    # but the row (and its submission-attempt audit trail) is never deleted.
    DISCARDED = 10


class PurchaseOrderLineItemStatus(enum.Enum):
    PENDING = 1
    CONFIRMED = 2
    BACKORDERED = 3
    REJECTED = 4
    PARTIALLY_SHIPPED = 5
    SHIPPED = 6
    CANCELLED = 7


class OrderEventKind(enum.Enum):
    """What happened on an order (OrderEvent.kind). Things that happened, never states: "Shipped" and "Delivered"
    without "Package" are order states and are not events. Order-level kinds first, then package-level kinds (the
    event then carries a package)."""

    ORDERED = 1
    CONFIRMED = 2
    BACKORDERED = 3
    PICKED = 4
    INVOICED = 5
    CANCELLED = 6
    STATUS_CORRECTED = 7
    # A credit or return the supplier reported (order emails).
    CREDITED = 8
    LABEL_CREATED = 20
    PACKAGE_SHIPPED = 21
    IN_TRANSIT = 22
    OUT_FOR_DELIVERY = 23
    PACKAGE_DELIVERED = 24
    EXCEPTION = 25


class OrderEventSource(enum.Enum):
    """Who reported an OrderEvent (OrderEvent.source); the specific name (distributor or carrier) is source_name."""

    DISTRIBUTOR = 1
    CARRIER = 2
    AFTERMARKETSCOUT = 3
    # The supplier's email, read from the company's connected mailbox (order emails).
    EMAIL = 4


class PurchaseOrderSource(enum.Enum):
    """Where a PurchaseOrder originated. Only STAFF_MANUAL is used today; the others are
    reserved for a future shop-management-system webhook / public API integration."""

    STAFF_MANUAL = 1
    SMS_WEBHOOK = 2
    API = 3


class ExternalOrderOriginSignal(enum.Enum):
    """Why src.integrations.services.external_order_sync decided a discovered order is
    genuinely external (not one we placed through the app) -- kept for debugging a dedup false
    positive/negative after the fact. See ExternalPurchaseOrder.origin_signal."""

    # Meyer's own "API Order": "No" flag states the origin directly -- authoritative on its
    # own, no PO-number cross-check needed.
    MEYER_API_ORDER_NO = 1
    # Every other distributor (Premier, Keystone, Turn 14): neither distributor_order_number
    # nor customer_po_number matched anything of ours.
    NO_MATCH = 2
    # Found only in the company's mailbox (order emails): no distributor API reported it.
    EMAIL = 3


class PurchaseOrderOperation(enum.Enum):
    """Which DistributorOrderAdapter call a PurchaseOrderJob / PurchaseOrderSubmissionAttempt performs."""

    QUOTE = 1
    SUBMIT = 2
    STATUS_CHECK = 3
    CANCEL = 4


class PurchaseOrderJobStatus(enum.Enum):
    """Queue status for PurchaseOrderJob rows (cron-processed), same shape as
    IntegrationPricingSyncJobStatus."""

    OPEN = 1
    RUNNING = 2
    COMPLETED = 3
    FAILED = 4


class PurchaseOrderDistributorOrderStatus(enum.Enum):
    """Status of one distributor-side order slice (PurchaseOrderDistributorOrder)."""

    SUBMITTED = 1
    CONFIRMED = 2
    PARTIALLY_SHIPPED = 3
    SHIPPED = 4
    CANCELLED = 5


class DistributorOrderRawStatus(enum.Enum):
    """The distributor's own raw order status, as reported verbatim by their API -- distinct
    from PurchaseOrderDistributorOrderStatus, which is our internal fulfillment lifecycle.
    Currently only populated for Turn14, whose orders/po lookup reports exactly these two
    strings (see turn_14.translate_order_status)."""

    OPEN = 1
    CLOSED = 2


class EdiDirection(enum.Enum):
    """Which way an EdiDocument travelled. Named from OUR point of view, deliberately the
    opposite of Alluvia's folder names (their /Inbound is what we write to)."""

    OUTBOUND = 1
    INBOUND = 2


class EdiDocumentStatus(enum.Enum):
    """
    Lifecycle of one stored X12 interchange.

    Outbound documents go PENDING -> SENT. The row is written BEFORE the upload, so the unique
    constraint catches a reused control number before the partner ever sees it, and a crash
    mid-send leaves a PENDING row naming the exact payload rather than no record at all. SENT
    means the file was renamed into place in the partner's pickup folder, which is the strongest
    claim available: Rough Country publishes no 997 for our 850s, so nothing ever confirms they
    read it.

    Inbound documents walk RECEIVED -> PARSED -> APPLIED. UNMATCHED means it parsed but named a
    PO we do not have, which is a real condition worth alerting on rather than an error, and
    ERROR means it would not parse at all. Neither is ever silently dropped.
    """

    RECEIVED = 1
    PARSED = 2
    APPLIED = 3
    UNMATCHED = 4
    ERROR = 5
    SENT = 6
    PENDING = 7


class AddressValidationStatus(enum.Enum):
    """
    Outcome of checking a ship-to address against the address provider (see
    src/integrations/address/). Deliberately soft: the user is always allowed to proceed, so
    this records which answer they proceeded with rather than gating anything.

    VALID       provider matched the address at building level with high confidence.
    CORRECTED   provider matched it, but differs in postal code, city or street spelling.
                The user either accepted the suggestion (and the stored address is the
                suggested one) or kept their own — both end up stored as CORRECTED, since
                either way the provider disagreed with what was first typed.
    UNVERIFIED  provider could not confirm the address, was unreachable, or is not
                configured at all. Carries no judgement that the address is wrong.
    """

    VALID = 1
    CORRECTED = 2
    UNVERIFIED = 3


class SpaceKind(enum.Enum):
    """What a Space is: a physical shop (needs one address) or an online store (none)."""

    LOCATION = 1
    ONLINE_STORE = 2


class ExternalOrderSpaceReason(enum.Enum):
    """Why an ExternalPurchaseOrder sits in its space (shown to admins as "Why this space")."""

    PREFIX = 1  # its PO number starts with the space's prefix
    ACCOUNT = 2  # the order account that found it is used by that space only (or pre-spaces data)
    MAIN = 3  # no rule matched: it went to the main space by default
    MOVED = 4  # an admin moved it by hand
