import decimal
import enum

from django.contrib.auth import models as auth_models
from django.contrib.postgres import fields as pg_fields
from django.core.serializers.json import DjangoJSONEncoder
from django.db import IntegrityError
from django.db import models as django_db_models
from django.db import transaction
from django.db.models import functions as django_db_models_functions
from django.utils import timezone

from src.enums import SpaceKind


class Company(django_db_models.Model):
    name = django_db_models.CharField(max_length=255)
    slug = django_db_models.CharField(max_length=255)
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)

    # Onboarding / B2B fields (Step 2)
    business_type = django_db_models.JSONField(
        default=list, blank=True
    )  # list[str], e.g. ["retail_store", "dealership"]
    country = django_db_models.CharField(max_length=64, null=True, blank=True)
    state_province = django_db_models.CharField(max_length=128, null=True, blank=True)
    city = django_db_models.CharField(max_length=128, null=True, blank=True)
    postal_code = django_db_models.CharField(max_length=32, null=True, blank=True)
    tax_id = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Onboarding progress: 0=not_started, 1=account_created, 2=company_details, 3=personalization, 4=complete
    onboarding_step = django_db_models.PositiveSmallIntegerField(default=0, null=True, blank=True)

    # Stripe billing
    stripe_customer_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    # Local subscription state — kept in sync via Stripe webhooks
    subscription_plan = django_db_models.CharField(max_length=32, null=True, blank=True)
    subscription_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    subscription_status = django_db_models.CharField(max_length=32, null=True, blank=True)
    subscription_period_end = django_db_models.DateTimeField(null=True, blank=True)
    # Set only when subscription_plan/status above were granted manually (comp'd trial, not a
    # real Stripe subscription) -- lets demote_expired_trials.py find these rows without
    # touching companies on a real paid or Stripe-trialing subscription. Cleared as soon as a
    # real Stripe subscription is synced onto this company (see billing._sync_company_subscription).
    manual_trial_granted_at = django_db_models.DateTimeField(null=True, blank=True)

    # Plan expiry / downgrade (see src.api.services.plan_lifecycle). When a comp'd trial ends the
    # company is downgraded to Scout limits: subscription_status becomes "downgraded" (which
    # billing._plan_key already resolves to "scout" because it is not an active status) and the
    # distributors/members over the Scout caps are paused/suspended -- never deleted -- so an
    # upgrade can restore them instantly. subscription_period_end doubles as the trial end date
    # and is deliberately NOT nulled at downgrade (it records when the trial ended).
    #
    # The distributors the admin chose to keep (CompanyProviders.id list). NULL == never picked,
    # in which case the downgrade auto-picks the top Scout-limit rows by plan_lifecycle's ranking.
    # After a downgrade it holds the ids that were actually left active.
    keep_integration_ids = django_db_models.JSONField(null=True, blank=True)
    # "user" (the admin picked) or "auto" (we picked at expiry). Only an "auto" pick may be
    # changed once after expiry; NULL until a pick exists or when nothing needed picking.
    keep_integration_ids_source = django_db_models.CharField(max_length=8, null=True, blank=True)
    # When the choice became final. NULL while it can still change (trial still running, or an
    # auto-pick the admin has not yet used their one post-expiry change on).
    connections_locked_at = django_db_models.DateTimeField(null=True, blank=True)
    # History: set when the company was downgraded, deliberately NOT cleared on upgrade so we
    # can still tell a company once lapsed. downgraded_from_plan is the plan the trial was on
    # ("hunter"), used for the "Your Hunter trial ..." copy and to re-apply that plan when an
    # admin extends the trial. subscription_plan itself is set to NULL at downgrade, not "scout":
    # the extend path only re-applies a trial plan when subscription_plan is empty.
    downgraded_at = django_db_models.DateTimeField(null=True, blank=True)
    downgraded_from_plan = django_db_models.CharField(max_length=32, null=True, blank=True)
    # When an admin dismissed the post-expiry modal; NULL == still to be shown.
    downgrade_acknowledged_at = django_db_models.DateTimeField(null=True, blank=True)
    # Which lifecycle emails already went out, {"d7": iso, "d1": iso, "d0": iso, "upgrade": iso},
    # stamped only after Resend accepted the send so a cron re-run never emails twice and a
    # failed send is retried. Reset to {} when an admin extends the trial (re-arms d7/d1/d0).
    warning_emails_sent = django_db_models.JSONField(default=dict, blank=True)

    # Dedicated SFTP relay account (one per company) — auto-provisioned in the background so
    # relay-based distributors (Meyer, A-Tech, etc.) can be connected with one click instead of
    # the company emailing support for credentials.
    relay_sftp_username = django_db_models.CharField(max_length=64, null=True, blank=True, unique=True)
    relay_sftp_password = django_db_models.CharField(max_length=128, null=True, blank=True)
    relay_sftp_provisioned_at = django_db_models.DateTimeField(null=True, blank=True)

    # CRM mirror (FreshSales). A company becomes a sales account and each of its users a contact --
    # see src/integrations/services/platform_crm_sync.py. Nullable because the sync is a mirror,
    # not a dependency: nothing in the product reads these, and a CRM outage must not touch signup.
    #
    # is_internal keeps our own staff, demo, pentest and support accounts out of the CRM. It is set
    # by hand (or by migration 0206 for the rows that existed then); the sync additionally skips any
    # company whose every user sits on a FRESHSALES_INTERNAL_EMAIL_DOMAINS domain, so a new test
    # account on a known-internal domain is excluded without anyone remembering to tick this.
    is_internal = django_db_models.BooleanField(default=False, db_index=True)
    freshsales_account_id = django_db_models.TextField(null=True, blank=True)
    freshsales_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    freshsales_last_error = django_db_models.TextField(null=True, blank=True)
    # Set when FRESHSALES_SIGNUP_CREATE_DEALS opens a deal for this signup (see
    # platform_crm_sync._push_company) -- null means not attempted, not created yet, or it reused
    # an already-open deal found on the primary contact (e.g. one the Instantly sync created first
    # for the same person) rather than opening a second one.
    freshsales_deal_id = django_db_models.TextField(null=True, blank=True)

    # Space allowance (see billing.space_allowance). additional_spaces is the paid "additional space"
    # add-on quantity, written only by the Stripe subscription sync and cleared with the subscription;
    # space_base_override is the base a staff member set (>= 1), replacing the plan's base while set.
    additional_spaces = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    space_base_override = django_db_models.PositiveSmallIntegerField(null=True, blank=True)

    # Feed tenant (ADR 0002): a hidden child row that holds one space's OWN distributor connections and their
    # pricing rows. NULL for every real company. PROTECT: a parent with tenants is never deleted in a request
    # (delete_all_company_data refuses; purge_feed_tenants is the only path).
    parent_company = django_db_models.ForeignKey(
        "self",
        on_delete=django_db_models.PROTECT,
        null=True,
        blank=True,
        related_name="feed_tenants",
        db_index=True,
    )

    # Shared with Lanyard (src.api.services.lanyard): General Info and the Lanyard Business section edit the same fields.
    # The trade name is `name`.
    phone = django_db_models.CharField(max_length=32, null=True, blank=True)
    website = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    @property
    def customer_company(self) -> "Company":
        """The company that is the customer: itself, or the parent for a feed tenant. Responses, emails and rows
        created "for the company" use this, never the tenant."""
        if self.parent_company_id is None:
            return self
        return self.parent_company

    class Meta:
        db_table = "company"
        unique_together = ["slug"]


class CompanyOnboardingPreferences(django_db_models.Model):
    """
    Step 3 personalization: preferred distributors, categories, and optional credentials.
    """

    company = django_db_models.OneToOneField(
        Company, on_delete=django_db_models.CASCADE, related_name="onboarding_preferences"
    )
    # Provider IDs (e.g. Turn14=1, Keystone=3)
    preferred_distributor_ids = django_db_models.JSONField(default=list, blank=True)
    # E.g. ["Suspension/Lift Kits", "Tonneau Covers", "Lighting", "Exterior Armor", "Performance Tuning"]
    top_categories = django_db_models.JSONField(default=list, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_onboarding_preferences"


class CompanyLocation(django_db_models.Model):
    """
    A shop/warehouse address book entry for a company — e.g. "Main Warehouse", "Store #2".
    Lets the checkout flow offer "ship to one of my locations" instead of typing the address
    every time; fields mirror PurchaseOrder.ship_to_* so a location can be copied straight
    into a quote's ship_to payload.
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="locations")

    label = django_db_models.CharField(max_length=100)

    name = django_db_models.CharField(max_length=255)
    attention = django_db_models.CharField(max_length=255, null=True, blank=True)
    address1 = django_db_models.CharField(max_length=255)
    address2 = django_db_models.CharField(max_length=255, null=True, blank=True)
    city = django_db_models.CharField(max_length=128)
    state = django_db_models.CharField(max_length=64)
    postal_code = django_db_models.CharField(max_length=32)
    country = django_db_models.CharField(max_length=64)
    phone = django_db_models.CharField(max_length=32, null=True, blank=True)

    is_primary = django_db_models.BooleanField(default=False)

    # Lanyard (src.api.services.lanyard): the Google listing at this address, what kind of shop it is, and the stored
    # address check (Smarty RDI and CMRA), kept so a lookup is paid for once per address value.
    google_place_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    # The listing as Google returned it when picked (name, address, open status, rating, website, phone).
    google_place = django_db_models.JSONField(null=True, blank=True)
    location_type = django_db_models.CharField(max_length=32, null=True, blank=True)
    address_type = django_db_models.CharField(max_length=16, null=True, blank=True)  # commercial, residential, unknown
    is_mailbox = django_db_models.BooleanField(null=True, blank=True)
    address_checked_at = django_db_models.DateTimeField(null=True, blank=True)
    address_check = django_db_models.JSONField(null=True, blank=True)

    # Every address belongs to a space (see Space). save() fills the company's main space when the
    # caller sets none, so the address book's creation path stays untouched.
    space = django_db_models.ForeignKey("Space", on_delete=django_db_models.CASCADE, related_name="locations")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)
        if self.is_primary:
            self._main_space_follows_primary()

    def _main_space_follows_primary(self) -> None:
        """While the company is unflagged (multi_spaces off) its main space's address is simply its
        primary location, so turning the flag on finds the right one. Flagged companies edit a space's
        address through the spaces API instead."""
        # Imported here: feature_flags imports this module.
        from src.api.services import feature_flags

        if feature_flags.company_has_feature(self.company_id, feature_flags.FEATURE_MULTI_SPACES):
            return
        Space.objects.filter(company_id=self.company_id, is_main=True).exclude(location_id=self.id).update(
            location=self
        )

    class Meta:
        db_table = "company_locations"


class SpaceManager(django_db_models.Manager):
    def main_for(self, company_id: int) -> "Space":
        """The company's main space, created on first use (so no company-creation path has to remember
        to make one). Named after the primary location's label (else the company name) and linked to
        that location. Safe under concurrency: the partial unique index lets one creator win and the
        loser reads its row."""
        space = self.filter(company_id=company_id, is_main=True).first()
        if space:
            return space
        # A feed tenant never has a space of its own (ADR 0002); only a bug could ask for one.
        if Company.objects.filter(id=company_id, parent_company__isnull=False).exists():
            raise ValueError("Company {} is a feed tenant and has no main space.".format(company_id))
        primary = CompanyLocation.objects.filter(company_id=company_id, is_primary=True).order_by("id").first()
        name = primary.label if primary else Company.objects.values_list("name", flat=True).get(id=company_id)
        try:
            with transaction.atomic():
                return self.create(
                    company_id=company_id,
                    kind=SpaceKind.LOCATION.value,
                    kind_name=SpaceKind.LOCATION.name,
                    name=name,
                    is_main=True,
                    location=primary,
                )
        except IntegrityError:
            space = self.filter(company_id=company_id, is_main=True).first()
            if space is None:
                raise
            return space


class Space(django_db_models.Model):
    """
    A part of a company that orders on its own: a shop (Location, exactly one address) or an Online
    store (no address). Every company has one main space, created on first use (Space.objects.main_for);
    purchase orders, external orders and addresses each belong to one space. Only companies with the
    multi_spaces feature flag see or filter by spaces: unflagged, everything sits in the main space.

    No rows means the owner (ADR 0001): an order account with no ``order_accounts`` rows is used by the
    space that owns its connection, and a non-admin member with no ``members`` rows sees the main space
    only. A reader that counts rows sees zero; the API never writes an empty set.
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="spaces")

    kind = django_db_models.PositiveSmallIntegerField()
    kind_name = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255)
    # Letters/digits put in front of the PO numbers sent to distributors; null only for the main space.
    prefix = django_db_models.CharField(max_length=16, null=True, blank=True)
    is_main = django_db_models.BooleanField(default=False)

    # The space's one address (a Location); deleting the address leaves the space, deleting the space
    # deletes the address (CompanyLocation.space is CASCADE).
    location = django_db_models.OneToOneField(
        CompanyLocation,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="address_of_space",
    )
    # The hidden feed tenant that holds this space's own distributor connections (ADR 0002); null until the
    # space's first own feed. PROTECT: a tenant with rows is removed only by purge_feed_tenants.
    feed_company = django_db_models.OneToOneField(
        Company,
        on_delete=django_db_models.PROTECT,
        null=True,
        blank=True,
        related_name="feed_of_space",
    )
    members = django_db_models.ManyToManyField(
        "UserProfile", related_name="spaces", blank=True, db_table="space_members"
    )
    order_accounts = django_db_models.ManyToManyField(
        "CompanyProviderOrderAccount", related_name="spaces", blank=True, db_table="space_order_accounts"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    objects = SpaceManager()

    class Meta:
        db_table = "spaces"
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["company"],
                condition=django_db_models.Q(is_main=True),
                name="space_one_main_per_company",
            ),
            django_db_models.UniqueConstraint(
                django_db_models_functions.Lower("name"),
                "company",
                name="space_name_unique_per_company",
            ),
        ]


class SpaceProvider(django_db_models.Model):
    """
    Which connection a space uses for a distributor (ADR 0002): exactly one per (space, provider). The owner
    space's row points at its own connection (added by CompanyProviders.save() on create); a space that shares
    another space's feed has a row pointing at that connection. Flag off: readers ignore this table.
    """

    space = django_db_models.ForeignKey(Space, on_delete=django_db_models.CASCADE, related_name="space_providers")
    provider = django_db_models.ForeignKey(
        "Providers", on_delete=django_db_models.CASCADE, related_name="space_providers"
    )
    company_provider = django_db_models.ForeignKey(
        "CompanyProviders", on_delete=django_db_models.CASCADE, related_name="space_providers"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "space_providers"
        constraints = [
            django_db_models.UniqueConstraint(fields=["space", "provider"], name="space_provider_unique"),
        ]


class CompanyDestinations(django_db_models.Model):
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)
    destination_type = django_db_models.PositiveSmallIntegerField()
    destination_type_name = django_db_models.CharField(max_length=255)
    credentials = django_db_models.JSONField()

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="destinations")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_destinations"


class Providers(django_db_models.Model):
    name = django_db_models.CharField(max_length=255)
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)
    type = django_db_models.PositiveSmallIntegerField()
    type_name = django_db_models.CharField(max_length=255)

    kind = django_db_models.PositiveSmallIntegerField()
    kind_name = django_db_models.CharField(max_length=255)

    coming_soon = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "providers"
        unique_together = ["kind"]


class CompanyProviders(django_db_models.Model):
    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="company_providers")
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="brand_providers"
    )

    credentials = django_db_models.JSONField()

    primary = django_db_models.BooleanField(default=False)
    active = django_db_models.BooleanField(default=True)

    # Plan-limit pause (see src.api.services.plan_lifecycle): NOT NULL means the connection is
    # paused -- hidden from the company's search/pricing and not usable for orders -- because the
    # company's plan allows fewer connections than it has. Credentials and config are untouched
    # so an upgrade just clears these. Deliberately NOT ``active``: that flag means "row is live"
    # and is filtered on by the pricing-sync enqueue and connectivity checks, and a paused
    # connection must keep syncing for PAUSED_INTEGRATION_SYNC_DAYS so an upgrade brings back
    # fresh data (the enqueue skips it only once paused_at is older than that).
    paused_at = django_db_models.DateTimeField(null=True, blank=True)
    paused_reason = django_db_models.CharField(max_length=32, null=True, blank=True)  # "plan_limit"

    # Set to True once the first successful pricing sync completes for this connection.
    # False means the initial data ingest is still pending or in progress — the frontend
    # should show a "Ingesting data..." / "Setting up..." state instead of empty results.
    # Existing rows are migrated to True so only newly-connected providers start as False.
    initial_sync_completed = django_db_models.BooleanField(default=False)

    # Live connectivity/sync status (see src.enums.CompanyProviderConnectionStatus). Null
    # until first checked. Refreshed periodically by check_company_provider_connections for
    # rows where initial_sync_completed is False; set to CONNECTED directly once that flips
    # True. Exposed on the integrations catalog and connection detail endpoints.
    status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    status_name = django_db_models.CharField(max_length=32, null=True, blank=True)
    status_reason = django_db_models.TextField(null=True, blank=True)
    status_checked_at = django_db_models.DateTimeField(null=True, blank=True)

    # Backoff state for the feed check above, driven entirely by check_company_provider_
    # connections (see that command's _invalid_credentials_retry_delay). Credentials the
    # distributor rejects outright don't start working on their own -- only the dealer entering
    # new ones fixes them -- but the cron re-validates every pending row every ~5 minutes, which
    # means a permanently-bad credential set keeps authenticating against the vendor forever.
    # ATD's Frontline Off-Road connection (company 61) drove ~1,150 rejected logins that way
    # between 2026-10-16 and 2026-10-20 before this existed; vendors lock accounts, and throttle
    # whole source IPs, over exactly that. ``status_consecutive_failures`` counts how many checks
    # in a row came back invalid_credentials and ``status_next_check_at`` is when the cron may
    # try again -- both reset to 0/null the moment the check passes, the feed credentials are
    # re-saved (see integrations_services._connection_status_fields), or the feed is
    # disconnected. Only the credential-rejection path defers: a transient connection failure
    # isn't the dealer's fault and still gets retried every cycle.
    status_consecutive_failures = django_db_models.PositiveSmallIntegerField(default=0)
    status_next_check_at = django_db_models.DateTimeField(null=True, blank=True)

    # Order-placement connectivity status (see src.enums.CompanyProviderOrderConnectionStatus).
    # Independent of the feed status above — a company can have a working feed with no order
    # credentials configured (null here), or order credentials that validate fine but sit in
    # WAITING until the feed itself reaches CONNECTED. Null until order credentials are entered.
    order_status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    order_status_name = django_db_models.CharField(max_length=32, null=True, blank=True)
    order_status_reason = django_db_models.TextField(null=True, blank=True)
    order_status_checked_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    # High-water mark for the master-pricing-layer propagation step (e.g.
    # sync_provider_pricing_from_meyer_for_company): rows in the provider's raw pricing table
    # with updated_at >= this only get touched by their real value changing (see the
    # hand-written upsert in meyer.py's _flush_buf), so this lets that propagation step process
    # just what changed since last time instead of the whole raw pricing table every cycle.
    # Null means "never propagated" -- process everything. Only wired for Meyer so far.
    pricing_propagation_watermark = django_db_models.DateTimeField(null=True, blank=True)

    def save(self, *args, **kwargs):
        creating = self._state.adding
        super().save(*args, **kwargs)
        if creating:
            self._add_owner_space_row()

    def _add_owner_space_row(self) -> None:
        """On create, record the owner space's use of this connection (ADR 0002): the main space for a real
        company, the tenant's space for a tenant. Only when that space has no row for the provider: an existing
        row (a share, or the owner's own) is never replaced here, the connect path records the owner's use.
        bulk_create and queryset update() skip this: no code creates connections that way."""
        owner = Space.objects.filter(feed_company_id=self.company_id).first()
        if owner is None:
            if Company.objects.filter(id=self.company_id, parent_company__isnull=False).exists():
                return  # a tenant that no space points at yet: the space claims it when it is linked
            owner = Space.objects.main_for(self.company_id)
        SpaceProvider.objects.get_or_create(
            space=owner, provider_id=self.provider_id, defaults={"company_provider": self}
        )

    class Meta:
        db_table = "company_providers"
        unique_together = ["company", "provider"]


class CompanyProviderOrderAccount(django_db_models.Model):
    """
    A named order-placement credential set for a CompanyProviders connection — e.g. a company
    that has one Keystone account for its own shop's orders and a second, separate Keystone
    account it uses for drop-shipping. Every connection with order credentials configured has
    exactly one row here with ``is_default=True`` (the account get_order_credentials resolves to
    when no account is explicitly requested — see src.integrations.credentials); this is the
    single source of truth for order credentials, including for connections that only ever have
    one account, which is still represented by its own is_default row rather than living
    directly on CompanyProviders.credentials. Credentials entered through a connection's normal
    "Ordering" section (connect_provider/update_connection) are written here, to the is_default
    row — CompanyProviders.credentials never carries an "order" key.

    ``is_default`` is enforced at the application layer the same way CompanyLocation.is_primary
    is: at most one True per company_provider, and clearing/deleting the default promotes the
    next-oldest active account (see integrations_services._promote_next_default_order_account).
    """

    company_provider = django_db_models.ForeignKey(
        CompanyProviders, on_delete=django_db_models.CASCADE, related_name="order_accounts"
    )

    label = django_db_models.CharField(max_length=100)
    credentials = django_db_models.JSONField()

    # Which channel this account currently places orders through — see src.enums.OrderMethod
    # (API=1, EMAIL=2). Defaults to API so every account that existed before this field keeps
    # its exact current behavior. Switching is non-destructive: `credentials` can hold both API
    # and email keys (e.g. account_number/security_key alongside rep_email/cc_email) at once, so
    # toggling back and forth never loses previously-entered values — see
    # src.integrations.orders.registry.get_adapter().
    order_method = django_db_models.PositiveSmallIntegerField(default=1)
    order_method_name = django_db_models.CharField(max_length=16, default="API")

    is_default = django_db_models.BooleanField(default=False)
    active = django_db_models.BooleanField(default=True)

    # Order-placement connectivity status for THIS account (src.enums.CompanyProviderOrderConnectionStatus)
    # -- the source of truth for order status, including the default account's; CompanyProviders.
    # order_status/... mirrors whichever account is currently is_default, for consumers that only
    # know that older single-value shape (see integrations_services._refresh_default_order_status).
    order_status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    order_status_name = django_db_models.CharField(max_length=32, null=True, blank=True)
    order_status_reason = django_db_models.TextField(null=True, blank=True)
    order_status_checked_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_provider_order_accounts"
        unique_together = ["company_provider", "label"]


class ShopManagementProviders(django_db_models.Model):
    """Global catalog of connectable shop-management systems (ShopMonkey, ...). Deliberately
    separate from Providers/BrandProviderKind — a shop-management system isn't a parts source
    and shouldn't share that model's distributor-oriented flows or kind namespace."""

    name = django_db_models.CharField(max_length=255)
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)

    kind = django_db_models.PositiveSmallIntegerField()
    kind_name = django_db_models.CharField(max_length=255)

    coming_soon = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "shop_management_providers"
        unique_together = ["kind"]


class CompanyShopManagementProviders(django_db_models.Model):
    """Per-tenant connection to a shop-management system. One credentials namespace only
    (e.g. {"api_key": "..."}) — unlike CompanyProviders there's no separate feed/order split,
    since there's a single credential set and (for now) a single capability."""

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="shop_management_providers"
    )
    provider = django_db_models.ForeignKey(
        ShopManagementProviders, on_delete=django_db_models.CASCADE, related_name="company_connections"
    )

    credentials = django_db_models.JSONField()

    active = django_db_models.BooleanField(default=True)

    # See src.enums.ShopManagementConnectionStatus. Null until first checked.
    status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    status_name = django_db_models.CharField(max_length=32, null=True, blank=True)
    status_reason = django_db_models.TextField(null=True, blank=True)
    status_checked_at = django_db_models.DateTimeField(null=True, blank=True)

    # The one space this connection belongs to (ADR 0002): one shop-system account serves exactly one space, and a
    # space has at most one connection. Nothing here names a system. ``save()`` fills the main space when unset.
    space = django_db_models.OneToOneField(Space, on_delete=django_db_models.PROTECT, related_name="shop_connection")
    # sha256 of the credential fields the system's catalog entry names as the account identity
    # (src.domain.account_fingerprint); null when the account cannot be recognised.
    credentials_fingerprint = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "company_shop_management_providers"
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["company", "provider", "credentials_fingerprint"],
                name="shop_connection_account_unique",
            ),
        ]


class IntegrationRequest(django_db_models.Model):
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="integration_requests"
    )
    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.CASCADE, related_name="requests")
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    # Direct-brand access requests. status is NULL on a legacy "notify me" row; direct-brand rows always set it.
    # Nullable (and no backfill) so code from before the feature, which inserts without it, keeps working.
    STATUS_PENDING = "pending"
    STATUS_APPROVED = "approved"
    STATUS_DECLINED = "declined"
    STATUS_REVOKED = "revoked"
    STATUS_CHOICES = [
        (STATUS_PENDING, "Pending"),
        (STATUS_APPROVED, "Approved"),
        (STATUS_DECLINED, "Declined"),
        (STATUS_REVOKED, "Revoked"),
    ]
    status = django_db_models.CharField(max_length=16, null=True, blank=True, choices=STATUS_CHOICES)
    requested_by = django_db_models.ForeignKey(
        auth_models.User,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="direct_brand_requests",
    )
    requested_at = django_db_models.DateTimeField(null=True, blank=True)
    decided_at = django_db_models.DateTimeField(null=True, blank=True)
    updated_at = django_db_models.DateTimeField(null=True, blank=True)
    decided_by = django_db_models.ForeignKey(
        auth_models.User,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="direct_brand_decisions",
    )
    decline_reason = django_db_models.TextField(null=True, blank=True)
    # The shop's account number at the brand, set by the brand when it approves (required then) and editable after.
    # Printed on the shop's purchase orders to the brand; kept on revoke so a re-approval can reuse it.
    dealer_account_number = django_db_models.CharField(max_length=64, null=True, blank=True)

    class Meta:
        db_table = "integration_requests"
        unique_together = ["company", "provider"]
        indexes = [django_db_models.Index(fields=["provider", "status"], name="integration_req_prov_status")]


class LanyardProfile(django_db_models.Model):
    """A shop's Lanyard: its verified business profile (one per company). Trade name, phone and website live on
    Company; addresses, Google listings and shop types on CompanyLocation (one listing per location); this row holds
    only the legal entity's new facts. The level is always computed from
    the checks (LanyardCheck), never set by hand."""

    STATUS_DRAFT = "draft"
    STATUS_IN_REVIEW = "in_review"
    STATUS_NEEDS_INFO = "needs_info"
    STATUS_VERIFIED = "verified"
    STATUS_NOT_VERIFIED = "not_verified"
    STATUS_CHOICES = [
        (STATUS_DRAFT, "Draft"),
        (STATUS_IN_REVIEW, "In review"),
        (STATUS_NEEDS_INFO, "Needs info"),
        (STATUS_VERIFIED, "Verified"),
        (STATUS_NOT_VERIFIED, "Not verified"),
    ]

    company = django_db_models.OneToOneField(
        Company, on_delete=django_db_models.CASCADE, related_name="lanyard_profile"
    )
    status = django_db_models.CharField(max_length=16, choices=STATUS_CHOICES, default=STATUS_DRAFT)
    level = django_db_models.PositiveSmallIntegerField(default=0)
    legal_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    entity_type = django_db_models.CharField(max_length=32, null=True, blank=True)
    # Fernet token (LANYARD_FERNET_KEY); only ein_last4 ever leaves the server.
    ein_encrypted = django_db_models.TextField(null=True, blank=True)
    ein_last4 = django_db_models.CharField(max_length=4, null=True, blank=True)
    # HMAC-SHA256 of the 9 digits (lanyard_flags.ein_hash), so two profiles' EINs compare without decrypting either.
    ein_hash = django_db_models.CharField(max_length=64, null=True, blank=True, db_index=True)
    # Names the business also trades as (DBA), up to 5: name checks accept these too.
    dba_names = django_db_models.JSONField(default=list, blank=True)
    registration_state = django_db_models.CharField(max_length=8, null=True, blank=True)
    founded_year = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    ap_email = django_db_models.CharField(max_length=255, null=True, blank=True)
    # Resale certificates: the type of business and what it buys for resale, as written on every certificate.
    resale_business_type = django_db_models.CharField(max_length=64, null=True, blank=True)
    resale_items_description = django_db_models.TextField(null=True, blank=True)
    main_contact = django_db_models.ForeignKey(
        "UserProfile", on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    submitted_at = django_db_models.DateTimeField(null=True, blank=True)
    submitted_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    attested_at = django_db_models.DateTimeField(null=True, blank=True)
    # A Level 2 shop whose checked detail changed keeps Level 2 until then while we look again (14 days).
    level_hold_until = django_db_models.DateTimeField(null=True, blank=True)
    # Level 4 (step 6.5): since when the shop has held Level 3 without a break (Level 4 needs 90 days), and the same
    # 14-day hold as Level 2 for a Level 4 shop whose Level 4 check is back in review.
    level3_since = django_db_models.DateTimeField(null=True, blank=True)
    level4_hold_until = django_db_models.DateTimeField(null=True, blank=True)
    # When the level last changed (each change is a LanyardLevelHistory row).
    level_changed_at = django_db_models.DateTimeField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_profiles"


class LanyardLevelHistory(django_db_models.Model):
    """One row per level change: from, to, the check keys that caused it and who did it (None: the system), so we
    can say when a shop reached a level and why it dropped. Written only by lanyard.compute_level."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="level_history"
    )
    from_level = django_db_models.PositiveSmallIntegerField()
    to_level = django_db_models.PositiveSmallIntegerField()
    cause_check_keys = django_db_models.JSONField(default=list, blank=True)
    actor = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    at = django_db_models.DateTimeField()

    class Meta:
        db_table = "lanyard_level_history"
        indexes = [django_db_models.Index(fields=["profile", "at"], name="lanyard_levelhist_profile")]


class LanyardRiskFlag(django_db_models.Model):
    """Something on this profile also on another account (the same EIN, document, photo, phone, Google listing or
    address), or a possible sanctions match. Staff only: the shop sees just that we're checking something. While one
    is open the level can't rise and new sharing is paused; a person clears or confirms it (lanyard_flags). A cleared
    flag stays cleared while its match_key is the same."""

    STATUS_OPEN = "open"
    STATUS_CLEARED = "cleared"
    STATUS_CONFIRMED = "confirmed"
    OUTCOME_FAIL_CHECK = "fail_check"
    OUTCOME_CLOSE = "close"

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="risk_flags")
    kind = django_db_models.CharField(max_length=32)
    related_profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    details = django_db_models.JSONField(default=dict, blank=True)
    match_key = django_db_models.CharField(max_length=128)
    status = django_db_models.CharField(max_length=16, default=STATUS_OPEN)
    # Confirmed only: fail the related check, or close the profile (Not verified, Level 1 at most).
    outcome = django_db_models.CharField(max_length=16, null=True, blank=True)
    opened_at = django_db_models.DateTimeField()
    decided_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    decided_at = django_db_models.DateTimeField(null=True, blank=True)
    note_internal = django_db_models.TextField(null=True, blank=True)

    class Meta:
        db_table = "lanyard_risk_flags"
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["profile", "kind", "match_key"], name="lanyard_riskflag_profile_kind_match"
            )
        ]
        indexes = [django_db_models.Index(fields=["status"], name="lanyard_riskflag_status")]


class LanyardRegistrySnapshot(django_db_models.Model):
    """What the state registry said about the business (CR-9), from a registration check's answer. A new row when
    something differs from the last one; otherwise the last one's fetched_at moves (lanyard_registry)."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="registry_snapshots"
    )
    state = django_db_models.CharField(max_length=8, null=True, blank=True)
    entity_number = django_db_models.CharField(max_length=64, null=True, blank=True)
    status = django_db_models.CharField(max_length=64, null=True, blank=True)
    formation_date = django_db_models.DateField(null=True, blank=True)
    officers = django_db_models.JSONField(default=list, blank=True)
    registered_agent = django_db_models.CharField(max_length=255, null=True, blank=True)
    source_label = django_db_models.CharField(max_length=128, null=True, blank=True)
    record = django_db_models.JSONField(default=dict, blank=True)
    fetched_at = django_db_models.DateTimeField()
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_registry_snapshots"
        indexes = [django_db_models.Index(fields=["profile", "fetched_at"], name="lanyard_registry_profile")]


class LanyardSanctionsEntry(django_db_models.Model):
    """One name on the Treasury SDN list (a primary name or an alias), loaded weekly by lanyard_ofac_refresh and
    matched locally against every shop's names (lanyard_ofac)."""

    uid = django_db_models.IntegerField()  # the SDN entry number, shared by its aliases
    name = django_db_models.CharField(max_length=512)
    name_key = django_db_models.CharField(max_length=512, db_index=True)
    sdn_type = django_db_models.CharField(max_length=32, null=True, blank=True)
    programs = django_db_models.CharField(max_length=255, null=True, blank=True)
    is_alias = django_db_models.BooleanField(default=False)
    loaded_at = django_db_models.DateTimeField()

    class Meta:
        db_table = "lanyard_sanctions_entries"


class LanyardFact(django_db_models.Model):
    """Something about the business that isn't a check (CR-2): its type, segments, services, where it sells, whether it
    keeps stock. One current row per key and source (and location, for a location's fact); a change writes a new
    current row and keeps the old one as history (lanyard_facts)."""

    SOURCE_SHOP = "shop"
    SOURCE_GOOGLE = "google"
    SOURCE_REVIEWER = "reviewer"
    SOURCE_ONLINE_REPORT = "online_report"

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="facts")
    location = django_db_models.ForeignKey(
        CompanyLocation, on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="+"
    )
    key = django_db_models.CharField(max_length=48)
    value = django_db_models.JSONField(null=True, blank=True)
    source = django_db_models.CharField(max_length=16)
    observed_at = django_db_models.DateTimeField()
    verified_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    is_current = django_db_models.BooleanField(default=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_facts"
        indexes = [
            django_db_models.Index(fields=["profile", "key", "is_current"], name="lanyard_fact_profile_key"),
        ]


class LanyardChannel(django_db_models.Model):
    """Where the business sells online (CR-11): its website or a marketplace store. One is the main one; for an
    online store it stands in for the Google listing at Level 2 (checked in lanyard_channels). Evidence stays
    internal; the shop and brands see the status, source and result."""

    KIND_WEBSITE = "website"
    KIND_AMAZON = "amazon"
    KIND_EBAY = "ebay"
    KIND_WALMART = "walmart"
    KIND_FACEBOOK = "facebook"
    KIND_OTHER = "other"

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="channels")
    kind = django_db_models.CharField(max_length=16)
    url = django_db_models.CharField(max_length=500)
    seller_name = django_db_models.CharField(max_length=200, null=True, blank=True)
    seller_id = django_db_models.CharField(max_length=100, null=True, blank=True)
    is_primary = django_db_models.BooleanField(default=False)
    # not_checked until a check runs (Step 5); then a check status (passed, needs_review, verified, failed).
    status = django_db_models.CharField(max_length=16, default="not_checked")
    checked_at = django_db_models.DateTimeField(null=True, blank=True)
    source_label = django_db_models.CharField(max_length=200, null=True, blank=True)
    result_summary = django_db_models.CharField(max_length=200, null=True, blank=True)
    evidence = django_db_models.JSONField(null=True, blank=True)
    sort_order = django_db_models.PositiveSmallIntegerField(default=0)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_channels"


class LanyardProfileLink(django_db_models.Model):
    """A related business the shop declared (CR-11): a separate company with the same owners, or a parent or
    subsidiary. Declared by legal name and EIN; matched on ein_hash, never told to the shop. Confirmed once an Owner
    or Admin of the other profile says yes; only then do brands see "Related to X"."""

    RELATION_SAME_OWNERS = "same_owners"
    RELATION_PARENT_SUBSIDIARY = "parent_subsidiary"
    SOURCE_DECLARED = "declared"
    SOURCE_REGISTRY_OFFICERS = "registry_officers"
    STATUS_PENDING = "pending"
    STATUS_CONFIRMED = "confirmed"
    STATUS_DECLINED = "declined"

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="links")
    # The other business's profile, when one has the declared EIN. Null: not on Lanyard (yet).
    related_profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="incoming_links"
    )
    declared_name = django_db_models.CharField(max_length=200)
    ein_hash = django_db_models.CharField(max_length=64)
    ein_last4 = django_db_models.CharField(max_length=4)
    relation = django_db_models.CharField(max_length=24)
    source = django_db_models.CharField(max_length=24, default=SOURCE_DECLARED)
    status = django_db_models.CharField(max_length=16, default=STATUS_PENDING)
    created_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    confirmed_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    confirmed_at = django_db_models.DateTimeField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_profile_links"
        constraints = [
            django_db_models.UniqueConstraint(fields=["profile", "ein_hash"], name="lanyard_link_profile_ein"),
        ]


class LanyardDocument(django_db_models.Model):
    """A file on a Lanyard: a certificate, permit, IRS letter or shop photo. The file itself is private storage
    (lanyard_storage) under file_key; `extracted` holds the fields the AI read (each with a confidence) and what the
    shop confirmed. Status: uploaded, reading, read, read_failed, confirmed (later verified, rejected, expired)."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="documents")
    location = django_db_models.ForeignKey(
        CompanyLocation, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    type = django_db_models.CharField(max_length=32)
    # Certificates: the state they are for, and which form (state_form, mtc, sst).
    state = django_db_models.CharField(max_length=8, null=True, blank=True)
    form = django_db_models.CharField(max_length=16, null=True, blank=True)
    number = django_db_models.CharField(max_length=64, null=True, blank=True)
    issued_on = django_db_models.DateField(null=True, blank=True)
    expires_on = django_db_models.DateField(null=True, blank=True)
    file_key = django_db_models.CharField(max_length=512)
    file_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    mime = django_db_models.CharField(max_length=128, null=True, blank=True)
    size = django_db_models.PositiveIntegerField(null=True, blank=True)
    sha256 = django_db_models.CharField(max_length=64, null=True, blank=True)
    extracted = django_db_models.JSONField(null=True, blank=True)
    status = django_db_models.CharField(max_length=16, default="uploaded")
    uploaded_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_documents"
        indexes = [django_db_models.Index(fields=["profile", "type"], name="lanyard_doc_profile_type")]


class LanyardTaxRegistration(django_db_models.Model):
    """A location's sales tax permit: the number the shop confirmed from its proof (a permit or a resale certificate
    it gave before), and, in states that issue their own resale certificate (FL, WA, LA, ME, MS), that certificate,
    shared as is with suppliers. Our check of the permit is the location's resale_permit LanyardCheck; certificates
    for a state can be made once a location there has it Passed or Verified."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="tax_registrations"
    )
    location = django_db_models.ForeignKey(CompanyLocation, on_delete=django_db_models.CASCADE, related_name="+")
    state = django_db_models.CharField(max_length=8)
    permit_number = django_db_models.CharField(max_length=64, null=True, blank=True)
    proof_document = django_db_models.ForeignKey(
        LanyardDocument, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    state_issued_document = django_db_models.ForeignKey(
        LanyardDocument, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_tax_registrations"
        constraints = [
            django_db_models.UniqueConstraint(fields=["profile", "location"], name="lanyard_tax_registration_location")
        ]


class LanyardCertificateTemplate(django_db_models.Model):
    """A resale certificate form Lanyard fills in: the MTC or SST multistate form, or later a state's own (e.g.
    AZ-5000A). The blank PDF is bundled (builtin/...) or uploaded by staff; field_map says which value goes in which
    PDF field (see lanyard_certificate_pdf). A change to the PDF, its fields or the states it covers is a new version
    (a new row, the old one made inactive); certificates already made keep the version they were made with."""

    code = django_db_models.CharField(max_length=32)
    version = django_db_models.PositiveIntegerField(default=1)
    name = django_db_models.CharField(max_length=128)
    covers_states = django_db_models.JSONField(default=list, blank=True)
    pdf_template_key = django_db_models.CharField(max_length=512)
    pdf_file_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    field_map = django_db_models.JSONField(default=dict, blank=True)
    # What the signer agrees to in the sign dialog, above their typed name.
    statement_text = django_db_models.TextField()
    # {"months": 12} or {"until": "dec31"} to override the per-state limits; empty uses them.
    validity_rule = django_db_models.JSONField(default=dict, blank=True)
    accepts_electronic_signature = django_db_models.BooleanField(default=True)
    active = django_db_models.BooleanField(default=True)
    notes = django_db_models.TextField(null=True, blank=True)
    created_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_certificate_templates"
        constraints = [
            django_db_models.UniqueConstraint(fields=["code", "version"], name="lanyard_certificate_template_version")
        ]


class LanyardIssuedCertificate(django_db_models.Model):
    """A resale certificate the shop gave one supplier: a form Lanyard filled in (kind "form") or the state-issued
    copy it shares as is (kind "state_issued"). Draft from the preview until signed; the signer, time, IP and user
    agent and what they agreed to are kept with it. Statuses: draft, signed, awaiting_signed_copy (the form doesn't
    take e-signatures), needs_resign, expired, revoked, superseded."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="issued_certificates"
    )
    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.PROTECT, related_name="+")
    kind = django_db_models.CharField(max_length=16)
    template = django_db_models.ForeignKey(
        LanyardCertificateTemplate, on_delete=django_db_models.PROTECT, null=True, blank=True, related_name="+"
    )
    state_issued_document = django_db_models.ForeignKey(
        LanyardDocument, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    states = django_db_models.JSONField(default=list)
    fields_snapshot = django_db_models.JSONField(default=dict, blank=True)
    statement_text = django_db_models.TextField(null=True, blank=True)
    pdf_file_key = django_db_models.CharField(max_length=512, null=True, blank=True)
    sha256 = django_db_models.CharField(max_length=64, null=True, blank=True)
    status = django_db_models.CharField(max_length=24, default="draft")
    signer = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    signer_name = django_db_models.CharField(max_length=128, null=True, blank=True)
    signer_title = django_db_models.CharField(max_length=128, null=True, blank=True)
    signer_ip = django_db_models.CharField(max_length=64, null=True, blank=True)
    signer_user_agent = django_db_models.CharField(max_length=512, null=True, blank=True)
    signed_at = django_db_models.DateTimeField(null=True, blank=True)
    valid_from = django_db_models.DateField(null=True, blank=True)
    valid_until = django_db_models.DateField(null=True, blank=True)
    revoked_at = django_db_models.DateTimeField(null=True, blank=True)
    status_reason = django_db_models.TextField(null=True, blank=True)
    superseded_by = django_db_models.ForeignKey(
        "self", on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_issued_certificates"
        indexes = [
            django_db_models.Index(fields=["profile", "provider", "status"], name="lanyard_cert_profile_provider"),
            django_db_models.Index(fields=["provider", "status"], name="lanyard_cert_provider_status"),
        ]


class LanyardCheck(django_db_models.Model):
    """One check on a Lanyard. Location checks (address_commercial, google_listing, resale_permit) carry their
    location; profile checks (e.g. the EIN) have none. Keeps the value it checked, so a change to that value sends the check
    back to pending."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="checks")
    location = django_db_models.ForeignKey(
        CompanyLocation, on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="lanyard_checks"
    )
    check_key = django_db_models.CharField(max_length=48)
    level = django_db_models.PositiveSmallIntegerField()
    status = django_db_models.CharField(max_length=16, default="pending")
    value_checked = django_db_models.JSONField(null=True, blank=True)
    evidence = django_db_models.JSONField(null=True, blank=True)
    provider = django_db_models.CharField(max_length=32, null=True, blank=True)
    checked_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    checked_at = django_db_models.DateTimeField(null=True, blank=True)
    expires_at = django_db_models.DateTimeField(null=True, blank=True)
    # When the checked value changed (or the check appeared) after submit; a reviewer clears it once they look.
    changed_at = django_db_models.DateTimeField(null=True, blank=True)
    note_to_shop = django_db_models.TextField(null=True, blank=True)
    note_internal = django_db_models.TextField(null=True, blank=True)
    # The last scheduled re-check (lanyard_rechecks), whatever it found. Null until the first one.
    last_rechecked_at = django_db_models.DateTimeField(null=True, blank=True)
    # The sales channel a channel check is about (CR-11: the main channel of an online store).
    channel = django_db_models.ForeignKey(
        "LanyardChannel", on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )

    class Meta:
        db_table = "lanyard_checks"
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["profile", "location", "check_key"], name="lanyard_check_location_key"
            ),
            django_db_models.UniqueConstraint(
                fields=["profile", "check_key"],
                condition=django_db_models.Q(location__isnull=True),
                name="lanyard_check_profile_key",
            ),
        ]


class LanyardEvent(django_db_models.Model):
    """The Lanyard event log: every save, upload, submit and check change."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="events")
    actor = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    action = django_db_models.CharField(max_length=48)
    details = django_db_models.JSONField(default=dict, blank=True, encoder=DjangoJSONEncoder)
    at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_events"
        indexes = [django_db_models.Index(fields=["profile", "at"], name="lanyard_event_profile_at")]


class LanyardRequest(django_db_models.Model):
    """Something our reviewer asked the shop for (Ask the shop), tied to one check where there is one. Open until the
    shop answers it (a reply, or changing what it is about) or a reviewer closes it; while any is open the profile is
    Needs info."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="requests")
    check_item = django_db_models.ForeignKey(
        LanyardCheck, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="requests"
    )
    message = django_db_models.TextField()
    asked_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    asked_at = django_db_models.DateTimeField(auto_now_add=True)
    reply = django_db_models.TextField(null=True, blank=True)
    answered_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    answered_at = django_db_models.DateTimeField(null=True, blank=True)
    closed_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "lanyard_requests"
        indexes = [django_db_models.Index(fields=["profile", "asked_at"], name="lanyard_request_profile_at")]


class LanyardShare(django_db_models.Model):
    """A shop's consent to show its Lanyard to one direct brand (given when it asks for access). One row per brand;
    revoking sets revoked_at and sharing again clears it. scopes: what the brand sees (basic, contact)."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="shares")
    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.CASCADE, related_name="lanyard_shares")
    scopes = django_db_models.JSONField(default=list, blank=True)
    # The shop's note to the brand, sent with the request.
    message = django_db_models.TextField(null=True, blank=True)
    consented_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    consented_at = django_db_models.DateTimeField()
    revoked_at = django_db_models.DateTimeField(null=True, blank=True)
    revoked_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )

    class Meta:
        db_table = "lanyard_shares"
        constraints = [
            django_db_models.UniqueConstraint(fields=["profile", "provider"], name="lanyard_share_profile_provider"),
        ]


class LanyardBrandQuestion(django_db_models.Model):
    """A brand's question to a shop about its access request (Ask for information). Tied to the request, so a brand
    can ask a shop that hasn't shared its Lanyard. One open at a time per request; the shop's reply answers it, and
    approving or declining the request closes it."""

    request = django_db_models.ForeignKey(
        IntegrationRequest, on_delete=django_db_models.CASCADE, related_name="lanyard_questions"
    )
    message = django_db_models.TextField()
    asked_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    asked_at = django_db_models.DateTimeField(auto_now_add=True)
    reply = django_db_models.TextField(null=True, blank=True)
    answered_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    answered_at = django_db_models.DateTimeField(null=True, blank=True)
    closed_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "lanyard_brand_questions"
        indexes = [django_db_models.Index(fields=["request", "asked_at"], name="lanyard_bq_request_at")]


class LanyardPerson(django_db_models.Model):
    """Someone who owns (25% or more) or runs the shop's legal entity, as the shop declares it (Lanyard People). Kept
    apart from Members: an owner may never log in. Matched with the officers the state registry lists and screened on
    sanctions (lanyard_people); never shown to brands."""

    profile = django_db_models.ForeignKey(LanyardProfile, on_delete=django_db_models.CASCADE, related_name="people")
    full_name = django_db_models.CharField(max_length=128)
    title = django_db_models.CharField(max_length=64, null=True, blank=True)
    is_owner = django_db_models.BooleanField(default=False)
    is_officer = django_db_models.BooleanField(default=False)
    # Whole percent, 25 to 100; owners only.
    ownership_percent = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    email = django_db_models.CharField(max_length=254, null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lanyard_people"
        indexes = [django_db_models.Index(fields=["profile", "id"], name="lanyard_person_profile")]


class LanyardWebsiteCode(django_db_models.Model):
    """A code we emailed to an address on the shop's own website domain (Level 4, "Controls its website"). Only the
    hash is kept. The newest row for a profile is the live one; confirmed_at is set when the shop enters it."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="website_codes"
    )
    email = django_db_models.CharField(max_length=254)
    domain = django_db_models.CharField(max_length=253)
    code_hash = django_db_models.CharField(max_length=64)
    attempts = django_db_models.PositiveSmallIntegerField(default=0)
    expires_at = django_db_models.DateTimeField()
    confirmed_at = django_db_models.DateTimeField(null=True, blank=True)
    sent_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_website_codes"
        indexes = [django_db_models.Index(fields=["profile", "created_at"], name="lanyard_webcode_profile")]


class LanyardVerificationAttempt(django_db_models.Model):
    """One try at "Confirm you run this business" (CR-1, the control check): a code we emailed to an address at the
    business's own domain (domain_email), a code Twilio Verify texted or called to the number on the main location's
    Google listing (listed_phone: Twilio keeps that code, we keep its verification sid in provider_ref), or the shop
    asking our team to call (reviewer_call). Only an emailed code's hash is kept; the newest sent row is the live one.
    """

    METHOD_DOMAIN_EMAIL = "domain_email"
    METHOD_LISTED_PHONE = "listed_phone"
    METHOD_REVIEWER_CALL = "reviewer_call"
    CHANNEL_SMS = "sms"
    CHANNEL_CALL = "call"
    STATUS_SENT = "sent"
    STATUS_VERIFIED = "verified"
    STATUS_LOCKED = "locked"
    STATUS_REQUESTED = "requested"
    STATUS_SETTLED = "settled"

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="verification_attempts"
    )
    method = django_db_models.CharField(max_length=24)
    status = django_db_models.CharField(max_length=16)
    target = django_db_models.CharField(max_length=254, null=True, blank=True)
    target_masked = django_db_models.CharField(max_length=254, null=True, blank=True)
    domain = django_db_models.CharField(max_length=253, null=True, blank=True)
    code_hash = django_db_models.CharField(max_length=64, null=True, blank=True)
    channel = django_db_models.CharField(max_length=8, null=True, blank=True)
    place_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    provider_ref = django_db_models.CharField(max_length=64, null=True, blank=True)
    attempts = django_db_models.PositiveSmallIntegerField(default=0)
    expires_at = django_db_models.DateTimeField(null=True, blank=True)
    verified_at = django_db_models.DateTimeField(null=True, blank=True)
    note = django_db_models.TextField(null=True, blank=True)
    created_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_verification_attempts"
        indexes = [django_db_models.Index(fields=["profile", "created_at"], name="lanyard_verif_profile")]


class LanyardBrandAlert(django_db_models.Model):
    """Something a brand should know about a shop that shares its Lanyard with it and is pending or approved there:
    the shop dropped a level, or is no longer verified. Shown in Brand Portal (Activity, Alerts) and emailed to the
    brand's users. Brands the shop doesn't share with never get one."""

    KIND_LEVEL_DROPPED = "level_dropped"
    KIND_NOT_VERIFIED = "not_verified"

    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.CASCADE, related_name="lanyard_alerts")
    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="brand_alerts"
    )
    request = django_db_models.ForeignKey(
        IntegrationRequest, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="lanyard_alerts"
    )
    kind = django_db_models.CharField(max_length=24)
    level_from = django_db_models.PositiveSmallIntegerField()
    level_to = django_db_models.PositiveSmallIntegerField()
    message = django_db_models.TextField()
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    read_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "lanyard_brand_alerts"
        indexes = [django_db_models.Index(fields=["provider", "created_at"], name="lanyard_alert_provider_at")]


class SupplierEmailDomain(django_db_models.Model):
    """A sender domain we read supplier email from (Lanyard trade history). provider is set for suppliers we carry;
    others still count as trade under supplier_name. Only mail from these domains (and none the shop excluded) is
    ever downloaded from a shop's mailbox."""

    domain = django_db_models.CharField(max_length=255, unique=True)
    supplier_name = django_db_models.CharField(max_length=128)
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="email_domains"
    )
    active = django_db_models.BooleanField(default=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "supplier_email_domains"


class LanyardEmailConnection(django_db_models.Model):
    """A shop's mailbox connected read-only (Gmail) so Lanyard can find its supplier orders. One per company. The
    refresh token is a Fernet token (LANYARD_FERNET_KEY). history_id is where the next sync starts."""

    STATUS_CONNECTED = "connected"
    STATUS_NEEDS_RECONNECT = "needs_reconnect"
    STATUS_DISCONNECTED = "disconnected"

    company = django_db_models.OneToOneField(
        Company, on_delete=django_db_models.CASCADE, related_name="lanyard_email_connection"
    )
    kind = django_db_models.CharField(max_length=16, default="gmail")
    email = django_db_models.CharField(max_length=255)
    refresh_token_encrypted = django_db_models.TextField(null=True, blank=True)
    status = django_db_models.CharField(max_length=24, default=STATUS_CONNECTED)
    status_reason = django_db_models.CharField(max_length=255, null=True, blank=True)
    connected_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    connected_at = django_db_models.DateTimeField()
    history_id = django_db_models.CharField(max_length=32, null=True, blank=True)
    backfill_done_at = django_db_models.DateTimeField(null=True, blank=True)
    last_sync_at = django_db_models.DateTimeField(null=True, blank=True)
    messages_read = django_db_models.PositiveIntegerField(default=0)
    disconnected_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "lanyard_email_connections"


class MailboxConnection(django_db_models.Model):
    """A company's mailbox connected read-only (Gmail) so order emails can fill order tracking. One per company,
    separate from LanyardEmailConnection. The refresh token is a Fernet token (MAILBOX_FERNET_KEY). history_id is where
    the next sync starts."""

    STATUS_CONNECTED = "connected"
    STATUS_NEEDS_RECONNECT = "needs_reconnect"
    STATUS_DISCONNECTED = "disconnected"

    company = django_db_models.OneToOneField(
        Company, on_delete=django_db_models.CASCADE, related_name="mailbox_connection"
    )
    kind = django_db_models.CharField(max_length=16, default="gmail")
    email = django_db_models.CharField(max_length=255)
    refresh_token_encrypted = django_db_models.TextField(null=True, blank=True)
    status = django_db_models.CharField(max_length=24, default=STATUS_CONNECTED)
    status_reason = django_db_models.CharField(max_length=255, null=True, blank=True)
    connected_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    connected_at = django_db_models.DateTimeField()
    history_id = django_db_models.CharField(max_length=32, null=True, blank=True)
    backfill_done_at = django_db_models.DateTimeField(null=True, blank=True)
    last_sync_at = django_db_models.DateTimeField(null=True, blank=True)
    messages_read = django_db_models.PositiveIntegerField(default=0)
    # Supplier keys (MailboxMessage.supplier_key) the shop excluded: never read or applied; kept across reconnects.
    excluded_suppliers = django_db_models.JSONField(default=list, blank=True)
    disconnected_at = django_db_models.DateTimeField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "mailbox_connections"


class MailboxMessage(django_db_models.Model):
    """One email of a connected mailbox that order emails looked at (src.api.services.order_emails). Only what was
    read from it is kept (read: the order events, numbers and lines; never the body, the attachments, names or
    addresses), so a message is never downloaded twice and the read can be applied again.

    outcome: skipped (not a supplier order email by its header) | not_order (read: not about buying parts) | order
    (read: order events) | failed (could not be read; tried again up to 3 times). direction is "in" (from the
    supplier) or "out" (the shop wrote to the supplier; supplier_key is then the recipient's domain). applied_at is
    when its events were written to orders; applied lists them ([{owner: "po"|"ext", id, events}])."""

    OUTCOME_SKIPPED = "skipped"
    OUTCOME_NOT_ORDER = "not_order"
    OUTCOME_ORDER = "order"
    OUTCOME_FAILED = "failed"

    connection = django_db_models.ForeignKey(
        MailboxConnection, on_delete=django_db_models.CASCADE, related_name="messages"
    )
    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="mailbox_messages")
    message_id = django_db_models.CharField(max_length=64)
    thread_id = django_db_models.CharField(max_length=64, null=True, blank=True)
    sent_at = django_db_models.DateTimeField()
    direction = django_db_models.CharField(max_length=8)
    supplier_key = django_db_models.CharField(max_length=128, null=True, blank=True)
    supplier_name = django_db_models.CharField(max_length=128, null=True, blank=True)
    outcome = django_db_models.CharField(max_length=16)
    read = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    model = django_db_models.CharField(max_length=32, null=True, blank=True)
    input_tokens = django_db_models.PositiveIntegerField(null=True, blank=True)
    output_tokens = django_db_models.PositiveIntegerField(null=True, blank=True)
    attempts = django_db_models.PositiveSmallIntegerField(default=0)
    applied_at = django_db_models.DateTimeField(null=True, blank=True)
    applied = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "mailbox_messages"
        unique_together = [["connection", "message_id"]]
        indexes = [
            django_db_models.Index(fields=["company", "outcome", "applied_at"], name="mailbox_msg_apply_idx"),
            django_db_models.Index(fields=["connection", "thread_id"], name="mailbox_msg_thread_idx"),
        ]


class LanyardTradeEvent(django_db_models.Model):
    """A supplier email read into an order event (Lanyard trade history). Only these fields and the message id are
    kept, never the email. matched: the order is one we already know (placed in the app or reported by the
    distributor), so it is not counted again. excluded: the shop excluded the sender."""

    KIND_CONFIRMATION = "confirmation"
    KIND_SHIPPING = "shipping"
    KIND_INVOICE = "invoice"
    KIND_OTHER = "other"

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="trade_events"
    )
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    supplier_name = django_db_models.CharField(max_length=128)
    sender = django_db_models.CharField(max_length=255)
    sender_domain = django_db_models.CharField(max_length=255)
    message_id = django_db_models.CharField(max_length=64)
    subject = django_db_models.CharField(max_length=255, null=True, blank=True)
    kind = django_db_models.CharField(max_length=16)
    order_ref = django_db_models.CharField(max_length=128, null=True, blank=True)
    occurred_on = django_db_models.DateField()
    amount = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    item_count = django_db_models.PositiveIntegerField(null=True, blank=True)
    matched = django_db_models.BooleanField(default=False)
    excluded = django_db_models.BooleanField(default=False)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_trade_events"
        constraints = [
            django_db_models.UniqueConstraint(fields=["profile", "message_id"], name="lanyard_trade_event_message")
        ]
        indexes = [django_db_models.Index(fields=["profile", "occurred_on"], name="lanyard_trade_event_on")]


class LanyardExcludedSender(django_db_models.Model):
    """A supplier sender the shop told us not to read (an address or a whole domain)."""

    profile = django_db_models.ForeignKey(
        LanyardProfile, on_delete=django_db_models.CASCADE, related_name="excluded_senders"
    )
    sender = django_db_models.CharField(max_length=255)
    excluded_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    excluded_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lanyard_excluded_senders"
        constraints = [
            django_db_models.UniqueConstraint(fields=["profile", "sender"], name="lanyard_excluded_sender_unique")
        ]


class CompanyFeatureFlags(django_db_models.Model):
    """
    Per-company feature gate, independent of plan tier -- for staged rollouts where a feature
    needs to reach one company (or a short allowlist) before it's ready for everyone. ``feature``
    is a plain string, not an FK or enum, so adding a new gated feature never needs a migration --
    see FEATURE_* constants in src.api.services.feature_flags for the names actually checked.

    First use: the ShopMonkey shop-management integration (see ShopManagementProviders /
    CompanyShopManagementProviders), enabled only for Trident Motorsports (company_id=16, our own
    internal account) while it's being built out.
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="feature_flags")
    feature = django_db_models.CharField(max_length=64)
    enabled = django_db_models.BooleanField(default=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_feature_flags"
        unique_together = ["company", "feature"]


# ============================================================
# SHOPMONKEY INVENTORY SYNC
# ============================================================
# Pushes a company's own already-ingested distributor data (MasterPart/ProviderPart/
# ProviderPartInventory/ProviderPartCompanyPricing -- all already multi-tenant) into that
# company's ShopMonkey account as inventory parts. Ported from the standalone single-tenant tool
# at ~/Documents/code/shopmonkey (built for Trident specifically, still live there) -- same
# vendor -> brand -> part hierarchy and the same create-once/diff-and-update/mark-missing-as-error
# sync behavior, just reading from data we already have instead of re-fetching from each
# distributor directly, which is what makes this safe to offer per-company instead of bespoke
# per-client tooling. See src.integrations.services.shopmonkey_sync for the sync logic itself.
#
# Multi-vendor: a brand is routinely carried by several of a company's connected distributors
# (we build MasterPart *from* distributors, unlike the old tool which assumed one distributor per
# brand), so a ShopMonkeySyncBrand now sums availability across a *set* of vendors rather than
# exactly one. ``ShopMonkeySyncBrand.vendor`` stays the primary vendor (pricing + binLocation,
# with a priority fallback -- see ShopMonkeySyncBrandVendor below); ShopMonkeySyncPart is keyed on
# MasterPart, not ProviderPart, so one ShopMonkey part always represents one master part no matter
# how many of the chosen vendors carry it.
#
# Gated behind CompanyFeatureFlags (FEATURE_SHOPMONKEY_INVENTORY_SYNC in
# src.api.services.feature_flags) -- Trident Motorsports only while this is being proven out.


class ShopMonkeySyncVendor(django_db_models.Model):
    """
    One row per (company, distributor) the company has chosen to sync into ShopMonkey --
    mirrors the old tool's InventoryVendor, except scoped per company instead of being the one
    tool's single global vendor list. ``shopmonkey_external_id`` is created once (POST vendor)
    the first time any brand under this vendor is synced, then reused for every part pushed
    under it.

    ``bin_name`` is the ShopMonkey ``binLocation`` code this vendor's distributor is marked with
    on every part it contributes -- carried over from the old standalone tool's own codes
    (``T14``/``KST``/``WHE``/``ROU``/``MEY``) so Phase 6's later import of that tool's ~88K parts
    reconciles against the same codes ShopMonkey already has, rather than silently starting a
    second, different code for the same distributor. Set once at creation (see
    src.integrations.services.shopmonkey_sync._bin_name_for_provider), never overwritten.
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_vendors"
    )
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_vendors"
    )
    shopmonkey_external_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    bin_name = django_db_models.CharField(max_length=16, null=True, blank=True)

    # See src.enums.ShopMonkeySyncStatus -- ACTIVE once created on ShopMonkey, INACTIVE until then.
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    # The space whose shop-system connection this row syncs to; ``save()`` fills the main space when unset.
    space = django_db_models.ForeignKey(
        Space, on_delete=django_db_models.PROTECT, related_name="shopmonkey_sync_vendors"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "shopmonkey_sync_vendor"
        constraints = [
            django_db_models.UniqueConstraint(fields=["space", "provider"], name="shopmonkey_vendor_space_provider"),
        ]


class ShopMonkeySyncBrand(django_db_models.Model):
    """
    One row per (company, brand) the company has enabled for ShopMonkey sync -- mirrors the old
    tool's InventoryBrand. ``vendor`` is the *primary* vendor: it sources pricing and
    ``binLocation`` for every part this brand pushes, falling down to the additional vendors (see
    ShopMonkeySyncBrandVendor) in priority order only for a master part the primary doesn't
    itself carry. Availability (quantity) is summed across the primary plus every additional
    vendor -- see src.integrations.services.shopmonkey_sync.available_brands_for_company for how
    the company's choice set of connectable providers is computed, and configure_sync_brand for
    how this row plus its ShopMonkeySyncBrandVendor rows are written together.
    ``shopmonkey_external_id`` is this brand's id on ShopMonkey, created once (POST brand) and
    reused on every subsequent update.

    ``entity`` defaults to "Part" -- the old tool's own create_brand call hardcoded "Tire", which
    is wrong for every one of the 69 brands confirmed live on the real ShopMonkey account (all
    "Part"); see migration 0241 for the one-row backfill.
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_brands"
    )
    brand = django_db_models.ForeignKey(
        "Brands", on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_brands"
    )
    vendor = django_db_models.ForeignKey(
        ShopMonkeySyncVendor, on_delete=django_db_models.CASCADE, related_name="sync_brands"
    )
    shopmonkey_external_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    entity = django_db_models.CharField(max_length=32, default="Part")

    enabled = django_db_models.BooleanField(default=True)

    # See src.enums.ShopMonkeySyncStatus.
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    # The space whose shop-system connection this row syncs to; ``save()`` fills the main space when unset.
    space = django_db_models.ForeignKey(
        Space, on_delete=django_db_models.PROTECT, related_name="shopmonkey_sync_brands"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "shopmonkey_sync_brand"
        constraints = [
            django_db_models.UniqueConstraint(fields=["space", "brand"], name="shopmonkey_brand_space_brand"),
        ]


class ShopMonkeySyncBrandVendor(django_db_models.Model):
    """
    One row per additional (non-primary) vendor a ShopMonkeySyncBrand sums availability from.
    The primary vendor (pricing + binLocation unless it doesn't carry a given master part) is
    still ShopMonkeySyncBrand.vendor -- never duplicated into this table. configure_sync_brand
    is the only writer and replaces this table's rows wholesale on every call, so there is no
    path that lets a provider_id appear here AND as the brand's own ``vendor_id`` at the same
    time; nothing else enforces that invariant at the DB level.
    """

    sync_brand = django_db_models.ForeignKey(
        ShopMonkeySyncBrand, on_delete=django_db_models.CASCADE, related_name="additional_vendors"
    )
    vendor = django_db_models.ForeignKey(
        ShopMonkeySyncVendor, on_delete=django_db_models.CASCADE, related_name="brand_assignments"
    )
    # Lower runs first in the pricing fallback order -- same convention as TireBrandSource.priority.
    # The primary vendor is implicitly priority 0; these start at 1.
    priority = django_db_models.PositiveSmallIntegerField(default=1)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "shopmonkey_sync_brand_vendor"
        unique_together = ["sync_brand", "vendor"]
        # Default ordering, not a convenience: the API contract promises every `providers` /
        # `current_provider_ids` list comes back primary-first then in priority order, and the
        # frontend renders the pricing-fallback order from it. Without this, a plain
        # ``additional_vendors.all()`` returns insertion order, so reordering a brand's vendors
        # wrote correctly but kept serving the pre-reorder order on the next read.
        ordering = ["priority"]


class ShopMonkeySyncPart(django_db_models.Model):
    """
    One row per part actually pushed to ShopMonkey under a ShopMonkeySyncBrand -- mirrors the old
    tool's InventoryPart. Keyed on ``master_part``, not ``provider_part``: multi-vendor means a
    single master part can be carried by several of this brand's chosen vendors at once, and
    ShopMonkey must only ever see one inventory part for it, with availability summed and pricing
    taken from whichever vendor sourced it (see ``sourced_from_vendor``). Carries what was last
    pushed so a sync run only calls ShopMonkey again when something actually changed, exactly
    like the old tool's own diff.

    ``status`` ACTIVE/INACTIVE/ERROR mirrors the old tool's InventoryPartStatus one-for-one,
    including the same "[OBSOLETE] " / "[ERROR UPDATING PART] " name-prefix convention when a
    part disappears from our own data or fails to push -- see
    src.integrations.services.shopmonkey_sync for where those are applied. ``last_error`` carries
    the human-readable reason for the most recent ERROR status, so a failure is visible per part
    in the UI, not just in the execution-level log.
    """

    sync_brand = django_db_models.ForeignKey(
        ShopMonkeySyncBrand, on_delete=django_db_models.CASCADE, related_name="sync_parts"
    )
    master_part = django_db_models.ForeignKey(
        "MasterPart", on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_parts"
    )
    shopmonkey_external_id = django_db_models.CharField(max_length=255, null=True, blank=True)

    last_pushed_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    # The SKU last pushed -- not re-derived from master_part on every sync, so a part ported from
    # the old tool (Phase 6, out of scope here) keeps that tool's own SKU rather than being
    # silently renumbered the first time this platform syncs it.
    last_pushed_sku = django_db_models.CharField(max_length=255, null=True, blank=True)
    last_pushed_retail_cost_cents = django_db_models.DecimalField(
        max_digits=28, decimal_places=8, null=True, blank=True
    )
    last_pushed_wholesale_cost_cents = django_db_models.DecimalField(
        max_digits=28, decimal_places=8, null=True, blank=True
    )
    # Summed distributor availability across this part's contributing vendors at the last sync.
    # Despite the "last_pushed_" prefix it shares with its neighbours, this one is NOT sent to
    # ShopMonkey -- their `quantity` means units the shop holds, and distributor stock is not
    # that. Recorded so our own UI can show where a part can be sourced from. See the payload in
    # src.integrations.clients.shopmonkey.client, which matches the old tool's key for key.
    last_pushed_quantity = django_db_models.IntegerField(null=True, blank=True)
    last_pushed_bin_location = django_db_models.CharField(max_length=16, null=True, blank=True)
    # Which vendor's price (and bin_name) this part's last push actually used -- the primary
    # vendor unless it didn't carry this master part, in which case the priority fallback.
    # SET_NULL, not CASCADE: dropping a distributor connection (deleting its ShopMonkeySyncVendor)
    # must not cascade-delete every part it ever priced, just blank the attribution.
    sourced_from_vendor = django_db_models.ForeignKey(
        ShopMonkeySyncVendor,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="sourced_sync_parts",
    )
    last_error = django_db_models.TextField(null=True, blank=True)

    # See src.enums.ShopMonkeySyncPartStatus.
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "shopmonkey_sync_part"
        unique_together = ["sync_brand", "master_part"]
        indexes = [
            django_db_models.Index(fields=["sync_brand", "status"], name="smsp_sync_brand_status_idx"),
        ]


class ShopMonkeySyncExecution(django_db_models.Model):
    """
    One row per sync run -- mirrors the old tool's CommandExecutionLog, which is exactly what a
    monitoring page reads there today (confirmed live: 200K+ rows, actively queried for recent
    runs and failure rates). ``sync_brand`` is null for a company-wide run that covers every
    enabled brand in one pass; set for a single manual "sync now" on one brand.
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="shopmonkey_sync_executions"
    )
    sync_brand = django_db_models.ForeignKey(
        ShopMonkeySyncBrand,
        on_delete=django_db_models.CASCADE,
        related_name="sync_executions",
        null=True,
        blank=True,
    )

    # See src.enums.ShopMonkeySyncExecutionStatus.
    status = django_db_models.CharField(max_length=16)
    message = django_db_models.TextField(null=True, blank=True)
    metadata = django_db_models.JSONField(default=dict)

    # The space whose shop-system connection this run belongs to; ``save()`` fills the main space when unset.
    space = django_db_models.ForeignKey(
        Space, on_delete=django_db_models.PROTECT, related_name="shopmonkey_sync_executions"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "shopmonkey_sync_execution"
        indexes = [
            django_db_models.Index(fields=["company", "-created_at"], name="smse_company_created_idx"),
        ]


class PaceCatalogPart(django_db_models.Model):
    """
    One row per part pulled from AAM/PACE's public Algolia "parts" search index -- a shared
    catalog reference (brand, part number, description, price, fitment) used across every
    PACE-powered distributor site, not scoped to any one distributor. Seeded via
    ``import_pace_catalog_from_algolia`` (a one-off local import, not scheduled -- see that
    command's own docstring for why).

    Deliberately excludes the per-distributor sub-objects the index also carries (each AAM
    member's own live inventory count, e.g. "TSE" for Tri-State) -- only the shared catalog
    fields below are ever requested from Algolia (via an explicit ``attributesToRetrieve``
    allowlist), so that data is never even received, let alone stored here.
    """

    object_id = django_db_models.CharField(max_length=64, unique=True)  # Algolia objectID, e.g. "BBCG-57589"
    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)
    part_number = django_db_models.CharField(max_length=64, db_index=True)

    name = django_db_models.TextField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)
    series = django_db_models.CharField(max_length=255, null=True, blank=True)

    # Alternate part number spellings/prefixes this index matches it against (its own "did you
    # mean" aliases), e.g. ["AIR57589", "AIR-57589", "ALC57589", ...].
    part_search = django_db_models.JSONField(default=list, blank=True)

    # The "pace" and "aw" sub-objects as Algolia returns them: {brand, name, image, slug} each --
    # PACE-site and Aftermarket-Websites versions of the same listing respectively.
    pace_brand = django_db_models.CharField(max_length=255, null=True, blank=True)
    pace_name = django_db_models.TextField(null=True, blank=True)
    pace_image = django_db_models.TextField(null=True, blank=True)
    pace_slug = django_db_models.TextField(null=True, blank=True)
    aw_brand = django_db_models.CharField(max_length=255, null=True, blank=True)
    aw_name = django_db_models.TextField(null=True, blank=True)
    aw_image = django_db_models.TextField(null=True, blank=True)
    aw_slug = django_db_models.TextField(null=True, blank=True)

    # Raw ACES-style vehicle-fitment IDs (opaque numeric references into AAM's own vehicle
    # database -- we don't have that lookup table, so these aren't decodable to Year/Make/Model
    # on our side yet). Stored as one JSON blob rather than ~30 mostly-zero/empty columns; only
    # the non-zero/non-empty ones a part actually has are kept. Keys match Algolia's own
    # attribute names verbatim (e.g. "BaseVehicleID", "SubModelID", "EngineBaseID", ...).
    fitment = django_db_models.JSONField(default=dict, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_catalog"


class TriStatePart(django_db_models.Model):
    """
    Tri-State Enterprises' own catalog, scoped from AAM/PACE's shared Algolia "parts" index by
    reading only the "TSE" (Tri-State's member code) sub-object each record carries alongside the
    shared catalog fields -- unlike ``PaceCatalogPart``, which deliberately never requests ANY
    per-distributor sub-object, this model exists specifically to hold Tri-State's own slice
    (their own inventory count, category placement, product_id), still via an explicit
    ``attributesToRetrieve`` allowlist so no OTHER distributor's data is ever requested either.

    Seeded via ``import_tristate_parts_from_algolia`` (one-off, not scheduled -- same reasoning
    as PaceCatalogPart's own import command). This is the catalog-discovery half of the Tri-State
    integration; live pricing/stock for ordering still goes through the real PACE Customer API
    (ShopMonkeySync-style sync service), never this table.
    """

    object_id = django_db_models.CharField(max_length=64, unique=True)  # Algolia objectID, e.g. "BBCG-57589"
    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)
    part_number = django_db_models.CharField(max_length=64, db_index=True)

    name = django_db_models.TextField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    part_search = django_db_models.JSONField(default=list, blank=True)

    pace_brand = django_db_models.CharField(max_length=255, null=True, blank=True)
    pace_name = django_db_models.TextField(null=True, blank=True)
    pace_image = django_db_models.TextField(null=True, blank=True)
    pace_slug = django_db_models.TextField(null=True, blank=True)
    aw_brand = django_db_models.CharField(max_length=255, null=True, blank=True)
    aw_name = django_db_models.TextField(null=True, blank=True)
    aw_image = django_db_models.TextField(null=True, blank=True)
    aw_slug = django_db_models.TextField(null=True, blank=True)

    # Tri-State's own catalog placement/stock -- the "TSE" sub-object, not the generic top-level
    # category/subcategory/series (confirmed those can differ per distributor for the same part).
    tse_inventory = django_db_models.IntegerField(null=True, blank=True)
    tse_category = django_db_models.CharField(max_length=255, null=True, blank=True)
    tse_subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)
    tse_series = django_db_models.CharField(max_length=255, null=True, blank=True)
    tse_product_id = django_db_models.BigIntegerField(null=True, blank=True)
    tse_slug = django_db_models.TextField(null=True, blank=True)

    # Raw ACES-style vehicle-fitment IDs -- see PaceCatalogPart.fitment's own docstring.
    fitment = django_db_models.JSONField(default=dict, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tristate_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part_number"], name="tsp_brand_part_idx"),
        ]


class CustomIntegrationRequest(django_db_models.Model):
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="custom_integration_requests"
    )
    distributor_name = django_db_models.CharField(max_length=255)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "custom_integration_requests"
        unique_together = ["company", "distributor_name"]


class Brands(django_db_models.Model):
    name = django_db_models.CharField(max_length=255)
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True)

    data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brands"
        unique_together = ["name"]


class BrandProviders(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="providers")
    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.CASCADE, related_name="providers")

    # Precomputed count of ProviderPart rows for this (provider, brand) pair -- refreshed
    # periodically by refresh_brand_provider_part_counts, not computed live. NULL until that
    # command has run at least once for this row. Added specifically so
    # src.integrations.services.shopmonkey_sync.available_brands_for_company (ShopMonkey's
    # brand picker) doesn't GROUP BY the multi-million-row ProviderPart table on every request --
    # confirmed live 2026-10-14 that doing so times out at Trident's real scale (4.59M rows
    # across their 15 connected providers). This table was already the right size to answer
    # "which brands does this provider carry" (7,567 rows platform-wide at the time, one row per
    # pair that has ever existed, not per part) -- this field is the only piece it was missing.
    part_count = django_db_models.IntegerField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_providers"
        unique_together = ["brand", "provider"]


class CompanyDestinationPartsPreferences(django_db_models.Model):
    company_destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="parts_preferences"
    )
    preferences = django_db_models.JSONField()

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_destination_parts_preferences"
        unique_together = ["company_destination"]


class CompanyDestinationParts(django_db_models.Model):
    company_destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="parts"
    )
    part_unique_key = django_db_models.CharField(max_length=255)
    source_data = django_db_models.JSONField()
    source_external_id = django_db_models.TextField()
    destination_data = django_db_models.JSONField(null=True)
    destination_external_id = django_db_models.TextField(null=True)
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="parts")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_destination_parts"
        # unique_together = ["company_destination"]


class UserProfile(django_db_models.Model):
    user = django_db_models.OneToOneField(auth_models.User, on_delete=django_db_models.CASCADE, related_name="profile")
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="user_profiles",
        null=True,
        blank=True,
    )
    is_company_admin = django_db_models.BooleanField(default=False)
    # Job function within the company (owner, parts_manager, service_advisor, technician, other).
    # Free CharField; allowed values enforced at the schema layer (see onboarding.USER_ROLES).
    role = django_db_models.CharField(max_length=32, null=True, blank=True)
    # Plan-limit suspension (see src.api.services.plan_lifecycle): NOT NULL means the member is
    # suspended -- can still log in, but every other /api route answers "account needs upgrade"
    # (authentication.middleware.SuspendedMemberMiddleware). Never deleted; an upgrade clears it.
    suspended_at = django_db_models.DateTimeField(null=True, blank=True)
    suspended_reason = django_db_models.CharField(max_length=32, null=True, blank=True)  # "plan_limit"

    # CRM mirror (FreshSales) -- one contact per user, attached to the company's sales account.
    # See Company.freshsales_account_id for why these are nullable and nothing reads them.
    freshsales_contact_id = django_db_models.TextField(null=True, blank=True)
    freshsales_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    freshsales_last_error = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "auth_user_profile"


class Turn14Brand(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    dropship = django_db_models.BooleanField(default=False)
    price_groups = django_db_models.JSONField(null=True)
    logo = django_db_models.TextField(null=True)
    aaia_code = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_brands"
        unique_together = ["external_id"]


class Turn14Location(django_db_models.Model):
    """Turn14 warehouse locations from GET /v1/locations API."""

    external_id = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255)
    street = django_db_models.CharField(max_length=255, blank=True)
    city = django_db_models.CharField(max_length=255, blank=True)
    state = django_db_models.CharField(max_length=64, blank=True)
    country = django_db_models.CharField(max_length=64, blank=True)
    zip_code = django_db_models.CharField(max_length=32, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_locations"
        unique_together = ["external_id"]


class MeyerLocation(django_db_models.Model):
    """Meyer warehouse locations from the Order API's GET /Warehouses (see
    fetch_and_save_meyer_locations) — decodes a shipping quote's bare warehouse code
    (e.g. "053") into a human-readable place, the same role Turn14Location plays for Turn14.
    Meyer's Warehouses response is narrower than Turn14's locations (no name/street/zip), just
    LocationCode/City/State/Country."""

    external_id = django_db_models.CharField(max_length=32)  # Meyer's "LocationCode"
    city = django_db_models.CharField(max_length=255, blank=True)
    state = django_db_models.CharField(max_length=64, blank=True)
    country = django_db_models.CharField(max_length=64, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "meyer_locations"
        unique_together = ["external_id"]


class WheelProsWarehouse(django_db_models.Model):
    """Wheel Pros warehouses from the Orders API's GET /warehouses/v1 — decodes a tracking/order
    response's bare warehouseCode into a human-readable ship-from location, the same role
    Turn14Location/MeyerLocation play for their distributors."""

    external_id = django_db_models.CharField(max_length=32)  # Wheel Pros' "id"
    name = django_db_models.CharField(max_length=255, blank=True)
    city = django_db_models.CharField(max_length=255, blank=True)
    state = django_db_models.CharField(max_length=64, blank=True)
    country = django_db_models.CharField(max_length=64, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_warehouses"
        unique_together = ["external_id"]


class CompanyBrands(django_db_models.Model):
    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="brands")
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="brands")
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_brands"
        unique_together = ["company", "brand"]


class CompanyBrandDestination(django_db_models.Model):
    company_brand = django_db_models.ForeignKey(
        CompanyBrands, on_delete=django_db_models.CASCADE, related_name="destinations"
    )
    destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="company_brands"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_brand_destination"
        unique_together = ["company_brand", "destination"]


class CompanyDestinationExecutionRun(django_db_models.Model):
    company_brand_destination = django_db_models.ForeignKey(
        CompanyBrandDestination, on_delete=django_db_models.CASCADE, related_name="execution_runs"
    )
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)
    products_processed = django_db_models.IntegerField(default=0)
    products_created = django_db_models.IntegerField(default=0)
    products_updated = django_db_models.IntegerField(default=0)
    products_failed = django_db_models.IntegerField(default=0)
    error_message = django_db_models.TextField(null=True)
    message = django_db_models.TextField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)
    completed_at = django_db_models.DateTimeField(null=True)

    class Meta:
        db_table = "company_destination_execution_run"


class CompanyDestinationPartsHistory(django_db_models.Model):
    destination_part = django_db_models.ForeignKey(
        CompanyDestinationParts, on_delete=django_db_models.CASCADE, related_name="history"
    )
    execution_run = django_db_models.ForeignKey(
        CompanyDestinationExecutionRun, on_delete=django_db_models.CASCADE, related_name="history_records", null=True
    )
    data = django_db_models.JSONField()
    changes = django_db_models.JSONField(null=True)
    synced = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "company_destination_parts_history"
        # unique_together = ["company_destination"]


class BrandTurn14BrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="turn14_brand_mappings"
    )
    turn14_brand = django_db_models.ForeignKey(
        Turn14Brand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_turn14_brand_mapping"
        unique_together = ["brand", "turn14_brand"]


class Turn14Items(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(Turn14Brand, on_delete=django_db_models.CASCADE, related_name="items")
    product_name = django_db_models.CharField(max_length=255, null=True)
    part_number = django_db_models.CharField(max_length=255, null=True)
    mfr_part_number = django_db_models.CharField(max_length=255, null=True)
    part_description = django_db_models.TextField(null=True)
    category = django_db_models.CharField(max_length=255, null=True)
    subcategory = django_db_models.CharField(max_length=255, null=True)
    external_brand_id = django_db_models.IntegerField(null=True)
    brand_name = django_db_models.CharField(max_length=255, null=True)
    price_group_id = django_db_models.IntegerField(null=True)
    price_group = django_db_models.CharField(max_length=255, null=True)
    active = django_db_models.BooleanField(default=False)
    born_on_date = django_db_models.DateField(null=True)
    regular_stock = django_db_models.BooleanField(default=False)
    powersports_indicator = django_db_models.BooleanField(default=False)
    dropship_controller_id = django_db_models.IntegerField(null=True)
    air_freight_prohibited = django_db_models.BooleanField(default=False)
    not_carb_approved = django_db_models.BooleanField(default=False)
    carb_acknowledgement_required = django_db_models.BooleanField(default=False)
    ltl_freight_required = django_db_models.BooleanField(default=False)
    prop_65 = django_db_models.CharField(max_length=255, null=True)
    epa = django_db_models.CharField(max_length=255, null=True)
    units_per_sku = django_db_models.IntegerField(null=True)
    clearance_item = django_db_models.BooleanField(default=False)
    thumbnail = django_db_models.TextField(null=True)
    barcode = django_db_models.CharField(max_length=255, null=True)
    dimensions = django_db_models.JSONField(null=True)
    warehouse_availability = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_items"
        unique_together = ["external_id"]


class Turn14BrandData(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(Turn14Brand, on_delete=django_db_models.CASCADE, related_name="brand_data")
    type = django_db_models.CharField(max_length=255, null=True)
    files = django_db_models.JSONField(null=True)
    descriptions = django_db_models.JSONField(null=True)
    relationships = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_brand_data"
        unique_together = ["external_id"]


class Turn14BrandPricing(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(Turn14Brand, on_delete=django_db_models.CASCADE, related_name="brand_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="turn14_brand_pricing"
    )
    type = django_db_models.CharField(max_length=255, null=True)
    purchase_cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    has_map = django_db_models.BooleanField(default=False)
    can_purchase = django_db_models.BooleanField(default=False)
    pricelists = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_brand_pricing"
        unique_together = ["company", "external_id"]


class Turn14BrandInventory(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(
        Turn14Brand, on_delete=django_db_models.CASCADE, related_name="brand_inventory", null=True
    )
    type = django_db_models.CharField(max_length=255, null=True)
    inventory = django_db_models.JSONField(null=True)
    manufacturer = django_db_models.JSONField(null=True)
    eta = django_db_models.JSONField(null=True)
    relationships = django_db_models.JSONField(null=True)
    total_inventory = django_db_models.IntegerField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_brand_inventory"
        unique_together = ["external_id"]


class Turn14ItemFitment(django_db_models.Model):
    """
    Raw per-part/per-vehicle fitment pairs from GET /v1/items/fitment/brand/{brand_id}.
    vehicle_id is Turn14's own vehicle config id, not yet resolved to year/make/model —
    that mapping requires a VCDB dataset we don't have yet. Kept as a flat (item, vehicle_id)
    pair for now; each row is one id pulled out of the response's nested vehicle_ids arrays.
    """

    item_external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(Turn14Brand, on_delete=django_db_models.CASCADE, related_name="item_fitments")
    vehicle_id = django_db_models.PositiveIntegerField(db_index=True)
    late_models_only = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_item_fitments"
        unique_together = ["item_external_id", "vehicle_id"]


class VcdbVehicle(django_db_models.Model):
    """
    Flattened Auto Care Association VCdb vehicle reference data: VehicleID joined against
    BaseVehicle/Make/Model/SubModel into a single year/make/model/submodel row. Populated by
    the `import_vcdb_vehicles` management command from the AutoCare VCdb JSON dataset.
    Standalone lookup table — not wired into Turn14ItemFitment or any other model.

    ``engine``/``drive_type`` are filled in only when VCdb's VehicleToEngineConfig/
    VehicleToDriveType join has exactly one option for this VehicleID — left blank ("") when a
    vehicle has multiple engine/drivetrain options, since a bare VehicleID can't disambiguate
    which one applies (real ACES fitment data pins that down with extra qualifier IDs on the
    `<App>` row, not the VehicleID alone). Roughly 76% of VCdb vehicles have an unambiguous
    engine and 89% an unambiguous drive type.
    """

    vehicle_id = django_db_models.PositiveIntegerField(unique=True)
    base_vehicle_id = django_db_models.PositiveIntegerField(db_index=True)
    year = django_db_models.PositiveSmallIntegerField(db_index=True)
    make = django_db_models.CharField(max_length=128, db_index=True)
    model = django_db_models.CharField(max_length=128, db_index=True)
    submodel = django_db_models.CharField(max_length=255, blank=True, default="")
    region_id = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    engine = django_db_models.CharField(max_length=255, blank=True, default="")
    drive_type = django_db_models.CharField(max_length=64, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "vcdb_vehicles"
        indexes = [
            django_db_models.Index(fields=["year", "make", "model"], name="vcdb_veh_ymm_idx"),
        ]

    def __str__(self):
        return f"{self.year} {self.make} {self.model} {self.submodel}".strip()


class BigCommerceParts(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    sku = django_db_models.TextField(max_length=255)
    raw_data = django_db_models.JSONField(null=True)
    external_brand_id = django_db_models.CharField(max_length=255, null=True)
    company_destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="bigcommerce_parts"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "bigcommerce_parts"
        unique_together = ["external_id", "sku", "company_destination"]


class BigCommerceBrands(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.TextField(max_length=255)
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="bigcommerce_brands")
    company_destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="bigcommerce_brands"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "bigcommerce_brands"
        unique_together = ["external_id", "brand", "company_destination"]


class BigCommerceCategories(django_db_models.Model):
    external_id = django_db_models.IntegerField()
    name = django_db_models.CharField(max_length=255)
    parent_id = django_db_models.IntegerField(default=0)
    tree_id = django_db_models.IntegerField(default=1)
    company_destination = django_db_models.ForeignKey(
        CompanyDestinations, on_delete=django_db_models.CASCADE, related_name="bigcommerce_categories"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "bigcommerce_categories"
        unique_together = ["external_id", "company_destination", "tree_id"]


class SDCBrands(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.TextField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sdc_brands"
        unique_together = ["external_id", "name"]


class SDCPartFitment(django_db_models.Model):
    sku = django_db_models.TextField(max_length=255)
    brand = django_db_models.ForeignKey(SDCBrands, on_delete=django_db_models.CASCADE, related_name="fitment_brands")
    year = django_db_models.IntegerField()
    make = django_db_models.TextField(max_length=255)
    model = django_db_models.TextField(max_length=255)
    category_pcdb = django_db_models.CharField(max_length=255, null=True)
    subcategory_pcdb = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sdc_part_fitment"
        unique_together = ["sku", "brand", "year", "make", "model"]


class BrandSDCBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="sdc_brand_mappings")
    sdc_brand = django_db_models.ForeignKey(
        SDCBrands, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_sdc_brand_mapping"
        unique_together = ["brand", "sdc_brand"]


class SDCParts(django_db_models.Model):
    part_number = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(SDCBrands, on_delete=django_db_models.CASCADE, related_name="parts")
    brand_label = django_db_models.CharField(max_length=255, null=True)
    gtin = django_db_models.CharField(max_length=255, null=True)
    category_pcdb = django_db_models.CharField(max_length=255, null=True)
    life_cycle_status = django_db_models.CharField(max_length=255, null=True)
    country_of_origin = django_db_models.CharField(max_length=255, null=True)
    warranty = django_db_models.TextField(null=True)
    long_description = django_db_models.TextField(null=True)
    extended_description = django_db_models.TextField(null=True)
    application_summary = django_db_models.TextField(null=True)
    features_and_benefits = django_db_models.TextField(null=True)
    marketing_description = django_db_models.TextField(null=True)
    title = django_db_models.CharField(max_length=255, null=True)
    keywords = django_db_models.TextField(null=True)
    product_attributes = django_db_models.TextField(null=True)
    jobber_usd = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    retail_usd = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    map_usd = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    unilateral_usd = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    primary_image = django_db_models.TextField(null=True)
    additional_image = django_db_models.TextField(null=True)
    installation_instructions = django_db_models.TextField(null=True)
    logo = django_db_models.TextField(null=True)
    video_random = django_db_models.TextField(null=True)
    video_installation = django_db_models.TextField(null=True)
    length_for_case = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    width_for_case = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    height_for_case = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    weight_for_case = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    inventory = django_db_models.IntegerField(null=True)
    external_brand_id = django_db_models.CharField(max_length=255, null=True)
    part_terminology_label = django_db_models.CharField(max_length=255, null=True)
    quantity_per_application = django_db_models.CharField(max_length=255, null=True)
    hazardous_material = django_db_models.CharField(max_length=255, null=True)
    condition = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sdc_parts"
        unique_together = ["part_number", "brand"]


class KeystoneBrand(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "keystone_brands"
        unique_together = [["external_id"]]


class BrandKeystoneBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="keystone_brand_mappings"
    )
    keystone_brand = django_db_models.ForeignKey(
        KeystoneBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_keystone_brand_mapping"
        unique_together = ["brand", "keystone_brand"]


class KeystoneParts(django_db_models.Model):
    vcpn = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(KeystoneBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    vendor_code = django_db_models.CharField(max_length=255, null=True)
    part_number = django_db_models.CharField(max_length=255, null=True)
    manufacturer_part_no = django_db_models.CharField(max_length=255, null=True)
    long_description = django_db_models.TextField(null=True)
    jobber_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    upsable = django_db_models.BooleanField(default=False)
    core_charge = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    case_qty = django_db_models.IntegerField(null=True)
    is_non_returnable = django_db_models.BooleanField(default=False)
    prop65_toxicity = django_db_models.CharField(max_length=255, null=True)
    upc_code = django_db_models.CharField(max_length=255, null=True)
    weight = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    length = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    aaia_code = django_db_models.CharField(max_length=255, null=True)
    is_hazmat = django_db_models.BooleanField(default=False)
    is_chemical = django_db_models.BooleanField(default=False)
    ups_ground_assessorial = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    us_ltl = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    east_qty = django_db_models.IntegerField(null=True)
    midwest_qty = django_db_models.IntegerField(null=True)
    california_qty = django_db_models.IntegerField(null=True)
    southeast_qty = django_db_models.IntegerField(null=True)
    pacific_nw_qty = django_db_models.IntegerField(null=True)
    texas_qty = django_db_models.IntegerField(null=True)
    great_lakes_qty = django_db_models.IntegerField(null=True)
    florida_qty = django_db_models.IntegerField(null=True)
    total_qty = django_db_models.IntegerField(null=True)
    kit_components = django_db_models.TextField(null=True)
    is_kit = django_db_models.BooleanField(default=False)
    raw_data = django_db_models.JSONField(null=True)

    # Keystone's own feed has no status column at all -- this is inferred, not read off a row.
    # Every VCPN actually present in a given catalog fetch gets upserted with this False (see
    # keystone.py's KEYSTONE_PARTS_UPDATE_FIELDS); after the fetch completes, any existing row
    # NOT touched this run (updated_at still before the run started) gets flipped True -- it
    # dropped out of Keystone's current feed. Flips back to False automatically if the VCPN
    # ever reappears in a later feed. Named "special order" rather than "discontinued" since
    # Keystone's feed can't actually distinguish the two -- both look identical to us (simply
    # absent from today's file) -- see ProviderPart.is_special_order, which this propagates to.
    is_special_order = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "keystone_parts"
        unique_together = ["vcpn", "brand"]


class KeystoneCompanyPricing(django_db_models.Model):
    """
    Per-company Keystone FTP pricing for a catalog row (KeystoneParts).
    Catalog fields live on KeystoneParts; cost/jobber/core come from each company's inventory file.
    """

    part = django_db_models.ForeignKey(
        KeystoneParts, on_delete=django_db_models.CASCADE, related_name="company_pricing"
    )
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="keystone_company_pricing"
    )
    jobber_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    core_charge = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "keystone_company_pricing"
        unique_together = ["part", "company"]


class PremierBrand(django_db_models.Model):
    """Brand / manufacturer from the Premier Performance data feed (Brand column)."""

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    line_code = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "premier_brands"
        unique_together = [["external_id"]]


class BrandPremierBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        "Brands", on_delete=django_db_models.CASCADE, related_name="premier_brand_mappings"
    )
    premier_brand = django_db_models.ForeignKey(
        PremierBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_premier_brand_mapping"
        unique_together = ["brand", "premier_brand"]


class PremierParts(django_db_models.Model):
    """Catalog row from the Premier Performance master data feed."""

    premier_part_number = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(PremierBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    mfg_part_number = django_db_models.CharField(max_length=255, null=True)
    long_description = django_db_models.TextField(null=True)
    external_long_description = django_db_models.TextField(null=True)
    length = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True)
    weight = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True)
    upc_code = django_db_models.CharField(max_length=255, null=True)
    usa_item_availability = django_db_models.IntegerField(null=True)
    core_charge = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    jobber_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    map_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    retail_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    inventory_status = django_db_models.CharField(max_length=64, null=True)
    nv_qty = django_db_models.IntegerField(null=True)
    ky_qty = django_db_models.IntegerField(null=True)
    mfg_qty = django_db_models.IntegerField(null=True)
    wa_qty = django_db_models.IntegerField(null=True)
    image_url = django_db_models.TextField(null=True)
    ships_ltl = django_db_models.BooleanField(default=False)
    item_with_cores = django_db_models.BooleanField(default=False)
    prop65_carcinogen = django_db_models.BooleanField(default=False)
    prop65_reproductive_harm = django_db_models.BooleanField(default=False)
    approved_line = django_db_models.BooleanField(default=False)
    california_legal = django_db_models.BooleanField(default=False)
    line_code = django_db_models.CharField(max_length=64, null=True)
    pies_ems_code = django_db_models.CharField(max_length=64, null=True)
    drop_ship_fee = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    canada_map = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    canada_msrp = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    canada_jobber = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    part_category = django_db_models.CharField(max_length=255, null=True)
    part_subcategory = django_db_models.CharField(max_length=255, null=True)
    part_terminology = django_db_models.CharField(max_length=255, null=True)
    freight_cost = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True)
    minimum_order_qty = django_db_models.IntegerField(null=True)
    drop_shippable_from_mfg = django_db_models.BooleanField(default=False)
    vendor_enhanced_emissions_code = django_db_models.CharField(max_length=255, null=True)
    is_kit = django_db_models.BooleanField(default=False)
    kit_component_list = django_db_models.TextField(null=True)
    raw_data = django_db_models.JSONField(null=True)

    # Per-PART brand correction, distinct from the per-feed-brand BrandPremierBrandMapping --
    # confirmed live that Premier's own feed lumps many real manufacturers (Nitto, Falken, Moto
    # Metal, Niche, American Racing, Toyo, Performance Replicas, ...) under one vendor-name
    # PremierBrand ("Wheel Pros", the wholesaler Premier resells through), rather than the true
    # manufacturer. When set, this OVERRIDES the brand a BrandPremierBrandMapping would otherwise
    # give this specific row (see premier.resolve_wheelpros_bucket_brands, which derives it from
    # this row's own long_description, and master_parts._ingest_premier_parts_for_mapped_brands,
    # which prefers it over the feed-brand-level mapping).
    brand_override = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="premier_brand_overrides",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "premier_parts"
        unique_together = ["premier_part_number", "brand"]


class PremierCompanyPricing(django_db_models.Model):
    """
    Per-company Premier FTP pricing for a catalog row (PremierParts).
    Catalog fields live on PremierParts; cost/jobber/map/core come from each company's feed.
    """

    part = django_db_models.ForeignKey(PremierParts, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="premier_company_pricing"
    )
    customer_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    jobber_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    map_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    core_charge = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)
    customer_cad_price = django_db_models.DecimalField(max_digits=10, decimal_places=4, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "premier_company_pricing"
        unique_together = ["part", "company"]


class MeyerBrand(django_db_models.Model):
    """Manufacturer / brand label from Meyer pricing feed (MFG column)."""

    external_id = django_db_models.CharField(max_length=512)
    name = django_db_models.CharField(max_length=512)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "meyer_brands"
        unique_together = [["external_id"]]


class BrandMeyerBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="meyer_brand_mappings")
    meyer_brand = django_db_models.ForeignKey(
        MeyerBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_meyer_brand_mapping"
        unique_together = ["brand", "meyer_brand"]


class MeyerParts(django_db_models.Model):
    """
    Meyer catalog row: pricing from Meyer Pricing file; availability from Meyer Inventory
    (joined on Meyer Part / Item Number per brand).
    """

    brand = django_db_models.ForeignKey(MeyerBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    meyer_part = django_db_models.CharField(max_length=255)
    mfg_item_number = django_db_models.CharField(max_length=255, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    jobber_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    core_charge = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    upc = django_db_models.CharField(max_length=64, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    length = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    weight = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    sub_category = django_db_models.CharField(max_length=255, null=True, blank=True)
    is_ltl = django_db_models.BooleanField(default=False)
    is_discontinued = django_db_models.BooleanField(default=False)
    is_oversize = django_db_models.BooleanField(default=False)
    addtl_handling_charge = django_db_models.BooleanField(default=False)
    available_qty = django_db_models.DecimalField(max_digits=14, decimal_places=2, null=True, blank=True)
    mfg_qty_available = django_db_models.IntegerField(null=True, blank=True)
    inventory_ltl = django_db_models.IntegerField(null=True, blank=True)
    is_stocking = django_db_models.BooleanField(default=False)
    is_special_order = django_db_models.BooleanField(default=False)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "meyer_parts"
        unique_together = ["meyer_part", "brand"]


class MeyerCompanyPricing(django_db_models.Model):
    """
    Per-company Meyer pricing for a catalog row (MeyerParts).
    Catalog/non-price fields live on MeyerParts; prices come from each company's SFTP pricing file.
    """

    part = django_db_models.ForeignKey(
        MeyerParts,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="meyer_company_pricing",
    )
    jobber_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    core_charge = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "meyer_company_pricing"
        unique_together = [["part", "company"]]


class TSEBrand(django_db_models.Model):
    """
    Tri-State Enterprises (TSE) brand, keyed by the generic AAIA brand code (e.g. "BBCG" for Air
    Lift) rather than a Tri-State-issued numeric id -- there's no Tri-State-native id worth
    keying on even though get_brands now works (see below). Rows themselves are still seeded
    one-time from the bundled tristate_brand_codes.json (146 brands Tri-State actually carries,
    scraped from their own public catalog/Algolia data -- see
    src.management.commands.seed_tse_brands), not created from the API. ``warehouse_code`` is
    the real PACE API's own brand code (e.g. "AIR" for Air Lift) needed to call
    get_inventory_and_pricing -- distinct from aaia_code, and NOT present anywhere in the public
    Algolia catalog data (confirmed by exhaustive grep). Two ways it gets filled in:
    get_brands was ACL-restricted for our App-Id at first, then granted after following up with
    Tri-State's rep (confirmed live 2026-10-15) -- it returns the full real brand list with both
    codes per entry, so src.integrations.services.tristate.refresh_tse_brands_from_api is now
    the authoritative, one-call way to backfill this for every known brand at once. Separately,
    get_inventory_and_pricing's own ``aliasing=true`` option ALSO resolves an AAIA code against
    the real warehouse code directly (confirmed live), so
    src.integrations.services.tristate.fetch_tristate_inventory_and_pricing_for_company always
    passes aliasing and backfills this field from the resolved ``brand_code`` the first time a
    brand's items come back matched -- a safety net for any brand refresh_tse_brands_from_api
    hasn't (yet) resolved, e.g. one added to our curated set after the last brand refresh.
    """

    aaia_code = django_db_models.CharField(max_length=16, unique=True)
    name = django_db_models.CharField(max_length=255)
    warehouse_code = django_db_models.CharField(max_length=32, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tse_brands"


class BrandTSEBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="tse_brand_mappings")
    tse_brand = django_db_models.ForeignKey(TSEBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_tse_brand_mapping"
        unique_together = ["brand", "tse_brand"]


class TSEParts(django_db_models.Model):
    """
    Tri-State catalog row, keyed by (brand, part_number) -- no separate internal SKU distinct
    from part_number (same single-key shape as DlgParts), since the source is TriStatePart's own
    Algolia-derived catalog slice (see sync_master_parts_from_tristate, which populates this
    table from ``tristate_parts`` rather than a live distributor feed -- Tri-State's real PACE
    API has no bulk catalog dump, only a per-(brand_code, part_number) pricing/inventory lookup).
    ``description``/``image_url`` are carried here for display.

    ``quantity_available``/``orderable``/``warehouse_availability`` live HERE, not on
    TSECompanyPricing -- confirmed live that ``inventory``/``inventory_locations`` from
    get_inventory_and_pricing are Tri-State's actual physical warehouse stock, the same
    regardless of which account's credentials ask (only ``account_price`` is genuinely
    account-specific) -- same split as every other distributor's shared catalog table carrying
    quantity (KeystoneParts.total_qty, MeyerParts.available_qty) while *CompanyPricing carries
    price only. Refreshed from whichever company's connection happens to call the API (right
    now, only Trident/the primary connection has real credentials) via
    src.integrations.services.tristate.fetch_tristate_inventory_and_pricing_for_company.
    ``warehouse_availability`` mirrors ProviderPartInventory's own field: a dict of
    ``{location_name: quantity}`` built from the response's ``inventory_locations`` list.
    """

    brand = django_db_models.ForeignKey(TSEBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    part_number = django_db_models.CharField(max_length=255)
    description = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)

    quantity_available = django_db_models.IntegerField(null=True, blank=True)
    orderable = django_db_models.BooleanField(default=True)
    warehouse_availability = django_db_models.JSONField(null=True, blank=True)
    inventory_synced_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tse_parts"
        unique_together = ["brand", "part_number"]


class TSECompanyPricing(django_db_models.Model):
    """
    Per-company Tri-State PRICING for a catalog row (TSEParts), fetched live from the real PACE
    Customer API's get_inventory_and_pricing (not a feed file) -- unlike every other
    distributor's *CompanyPricing table, a row here is only ever as fresh as its last on-demand
    API call, since Tri-State's API returns account-specific pricing directly rather than
    publishing a dealer-wide feed. Quantity/availability is NOT here -- see TSEParts' own
    docstring for why that's shared/catalog-level instead.
    """

    part = django_db_models.ForeignKey(TSEParts, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="tse_company_pricing"
    )
    # account_price from get_inventory_and_pricing -- what THIS company's account actually pays.
    cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    # list_price from the same response -- Tri-State's own MSRP/list, not a separate dealer tier
    # (the real API has no distinct "jobber" price -- account_price IS the dealer price).
    list_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tse_company_pricing"
        unique_together = ["part", "company"]


class AllProBrand(django_db_models.Model):
    """
    AllPro Distributing brand, keyed by AAIA code -- seeded from their own FTP account's
    ``APDLineCodes.txt`` (``LineCode|Brand|AAIA``, see src.integrations.services.allpro). AAIA
    code is the natural key here, NOT line_code: confirmed live that one line_code can carry
    several unrelated brands (e.g. "ACI" -> ACCESS, LOMAX, and ADARAC, three different AAIA
    codes) -- ``APDInventory.txt`` carries AAIA directly per catalog row anyway, so line_code is
    only kept here for reference/debugging, never used to resolve a brand. Many line-code rows
    have a placeholder AAIA ("0" + 3 chars, e.g. "0171") for non-automotive lines (firearms,
    ammo, outdoor gear) AllPro also carries -- those stay unmapped to Brands, same as any
    AllProBrand whose real AAIA code has no match in our Brands table.
    """

    line_code = django_db_models.CharField(max_length=16)
    aaia_code = django_db_models.CharField(max_length=16, unique=True)
    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "allpro_brands"


class BrandAllProBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="allpro_brand_mappings"
    )
    allpro_brand = django_db_models.ForeignKey(
        AllProBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_allpro_brand_mapping"
        unique_together = ["brand", "allpro_brand"]


class AllProParts(django_db_models.Model):
    """
    AllPro catalog + inventory row from ``APDInventory.txt`` (shared -- see
    src.integrations.services.allpro; this is a genuine bulk feed, unlike Tri-State's per-item
    API). ``full_part_number`` is AllPro's own "APD Full Part Number" column (confirmed live:
    LineCode + VendorPartNumber concatenated, e.g. "DAY"+"KJ71051BK" -> "DAYKJ71051BK") and is
    the real natural key AllPro itself treats as globally unique -- used here directly rather
    than a derived composite key. Per-warehouse quantity columns are AllPro's own three named
    warehouses (confirmed live: "600 VA", "800 FL", "900 AL" -- Virginia/Florida/Alabama by
    their codes); ``total_qty`` is their own "Total QOH" column, not a computed sum, so it's kept
    verbatim even though it should equal the three added together.

    ``description``/``image_url``/``category``/``subcategory``/``series`` are NOT in AllPro's own
    feed at all -- they're backfilled separately from the shared Algolia catalog (see
    enrich_allpro_parts_from_algolia), matched by (aaia_code, part_number). Per explicit
    instruction, ``image_url`` here is for this table only -- master_parts.py's AllPro ingest
    must never copy it onto MasterPart/ProviderPart.
    """

    brand = django_db_models.ForeignKey(AllProBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    full_part_number = django_db_models.CharField(max_length=255, unique=True)
    part_number = django_db_models.CharField(max_length=255, db_index=True)
    line_code = django_db_models.CharField(max_length=16, blank=True)

    length = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    weight = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    upc = django_db_models.CharField(max_length=64, null=True, blank=True)

    warehouse_va_qty = django_db_models.IntegerField(null=True, blank=True)
    warehouse_fl_qty = django_db_models.IntegerField(null=True, blank=True)
    warehouse_al_qty = django_db_models.IntegerField(null=True, blank=True)
    total_qty = django_db_models.IntegerField(null=True, blank=True)

    # Backfilled from Algolia -- see this model's own docstring.
    description = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)
    series = django_db_models.CharField(max_length=255, null=True, blank=True)
    enriched_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "allpro_parts"
        indexes = [
            django_db_models.Index(fields=["brand", "part_number"], name="allpro_brand_part_idx"),
        ]


class AllProCompanyPricing(django_db_models.Model):
    """
    Per-company AllPro cost for a catalog row (AllProParts), from that company's own
    ``MASTER_PRICEFILE.CSV`` download (``"Unique APD Part Number","Brand Name","Cost"``). Joined
    to AllProParts via that file's part-number column with its ``:`` separator stripped, matched
    against ``full_part_number`` -- confirmed live this only resolves a real subset of pricing
    rows (not every priced item currently appears in the inventory feed, or vice versa); unjoined
    rows are skipped and logged rather than failing the whole import, same as every other
    distributor's real-world data-quality gaps in this codebase. Only ``cost`` is available --
    AllPro's feed has no separate jobber/map/list tier.
    """

    part = django_db_models.ForeignKey(AllProParts, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="allpro_company_pricing"
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "allpro_company_pricing"
        unique_together = ["part", "company"]


class AtechBrand(django_db_models.Model):
    """Distributor brand for A-Tech (linked from SKU prefix via AtechPrefixBrand)."""

    external_id = django_db_models.CharField(max_length=512)
    name = django_db_models.CharField(max_length=512)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atech_brands"
        unique_together = [["external_id"]]


class BrandAtechBrandMapping(django_db_models.Model):
    """Links catalog ``Brands`` to ``AtechBrand`` (for master parts and company pricing fan-out)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="atech_brand_mappings",
    )
    atech_brand = django_db_models.ForeignKey(
        AtechBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_atech_brand_mapping"
        unique_together = [["brand", "atech_brand"]]


class AtechPrefixBrand(django_db_models.Model):
    """
    Manual mapping: SKU prefix (part number segment before '-', stored uppercase) -> AtechBrand.
    Example: prefix ACC for ACC-35370 -> AtechBrand whose ``name`` is the catalog label you want.
    """

    prefix = django_db_models.CharField(max_length=64)
    atech_brand = django_db_models.ForeignKey(
        AtechBrand,
        on_delete=django_db_models.CASCADE,
        related_name="prefix_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        self.prefix = (self.prefix or "").strip().upper()
        super().save(*args, **kwargs)

    class Meta:
        db_table = "atech_prefix_brand"
        unique_together = [["prefix"]]


class AtechParts(django_db_models.Model):
    """
    Row from A-Tech combined relay feed: pricing, per-DC amounts, fees, GTIN.
    ``feed_part_number`` is the full distributor line (e.g. ACC-35370); ``part_number`` and
    ``mfr_part_number`` store the suffix after the known prefix and hyphen (e.g. 35370).
    ``brand`` may be null when no ``AtechPrefixBrand`` mapping exists yet; ``brand_prefix`` is
    always the token before the first hyphen in the feed line (e.g. ACC).
    """

    brand = django_db_models.ForeignKey(
        AtechBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
        null=True,
        blank=True,
    )
    brand_prefix = django_db_models.CharField(max_length=64, blank=True, default="")
    feed_part_number = django_db_models.CharField(max_length=255)
    part_number = django_db_models.CharField(max_length=255)
    mfr_part_number = django_db_models.CharField(max_length=255, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    jobber_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    qty_tallmadge = django_db_models.IntegerField(null=True, blank=True)
    qty_sparks = django_db_models.IntegerField(null=True, blank=True)
    qty_mcdonough = django_db_models.IntegerField(null=True, blank=True)
    qty_arlington = django_db_models.IntegerField(null=True, blank=True)
    core_charge = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_hazmat = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_truck_us = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_handling_ground = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_handling_air = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    gtin = django_db_models.CharField(max_length=64, null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atech_parts"
        unique_together = [["feed_part_number"]]


class AtechCompanyPricing(django_db_models.Model):
    """
    Per-company A-Tech prices for an ``AtechParts`` row (same column layout as the SFTP feed).
    Catalog / inventory columns remain on ``AtechParts``; amounts here come from each company's feed pull.
    """

    part = django_db_models.ForeignKey(
        AtechParts,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="atech_company_pricing",
    )
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    jobber_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    core_charge = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_hazmat = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_truck_us = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_handling_ground = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    fee_handling_air = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atech_company_pricing"
        unique_together = [["part", "company"]]


class DlgBrand(django_db_models.Model):
    """Feed brand label from DLG ``dlg_inventory.csv`` (``Brand`` column)."""

    external_id = django_db_models.CharField(max_length=512)
    name = django_db_models.CharField(max_length=512)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "dlg_brands"
        unique_together = [["external_id"]]


class BrandDlgBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="dlg_brand_mappings",
    )
    dlg_brand = django_db_models.ForeignKey(
        DlgBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_dlg_brand_mapping"
        unique_together = [["brand", "dlg_brand"]]


class DlgParts(django_db_models.Model):
    """
    Row from ``dlg_inventory.csv``: ``Name`` = part / SKU, ``Display Name`` = description,
    ``Available On Hand`` = qty, ``Units`` = sell unit, ``Base Price`` = list/base price.
    """

    brand = django_db_models.ForeignKey(
        DlgBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    part_number = django_db_models.CharField(max_length=255)
    display_name = django_db_models.TextField(null=True, blank=True)
    available_on_hand = django_db_models.IntegerField(null=True, blank=True)
    units = django_db_models.CharField(max_length=64, null=True, blank=True)
    base_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "dlg_parts"
        unique_together = [["part_number", "brand"]]


class DlgCompanyPricing(django_db_models.Model):
    """
    Per-company DLG pricing for a ``DlgParts`` row (from that company’s ``dlg_inventory.csv``).
    Catalog/inventory fields stay on ``DlgParts``; ``base_price`` here is the company-specific amount.
    """

    part = django_db_models.ForeignKey(
        DlgParts,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="dlg_company_pricing",
    )
    base_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "dlg_company_pricing"
        unique_together = [["part", "company"]]


class WheelProsBrand(django_db_models.Model):
    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_brands"
        unique_together = [["external_id"]]


class BrandWheelProsBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="wheelpros_brand_mappings",
    )
    wheelpros_brand = django_db_models.ForeignKey(
        WheelProsBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_wheelpros_brand_mapping"
        unique_together = [["brand", "wheelpros_brand"]]


class WheelProsPart(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        WheelProsBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    feed_type = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        help_text="Which SFTP feed last wrote this row: wheel, tire, or accessories.",
    )
    part_number = django_db_models.CharField(max_length=255)
    part_description = django_db_models.TextField(null=True, blank=True)
    display_style_no = django_db_models.CharField(max_length=255, null=True, blank=True)
    finish = django_db_models.CharField(max_length=255, null=True, blank=True)
    size = django_db_models.CharField(max_length=255, null=True, blank=True)
    bolt_pattern = django_db_models.CharField(max_length=255, null=True, blank=True)
    offset = django_db_models.CharField(max_length=255, null=True, blank=True)
    center_bore = django_db_models.CharField(max_length=255, null=True, blank=True)
    load_rating = django_db_models.CharField(max_length=255, null=True, blank=True)
    shipping_weight = django_db_models.DecimalField(max_digits=12, decimal_places=5, null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    inv_order_type = django_db_models.CharField(max_length=255, null=True, blank=True)
    style = django_db_models.CharField(max_length=255, null=True, blank=True)
    total_qoh = django_db_models.IntegerField(null=True, blank=True)
    msrp_usd = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_usd = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    run_date = django_db_models.DateTimeField(null=True, blank=True)
    warehouse_availability = django_db_models.JSONField(null=True, blank=True)
    raw_data = django_db_models.JSONField(
        null=True,
        blank=True,
        help_text=(
            "The SFTP CSV row verbatim, warehouse-code columns included. Source-specific: API "
            "data goes to api_data, never here. NULL means this row was never seen in a CSV feed "
            "-- i.e. it came from the Product API only (see api_data)."
        ),
    )

    # -- Product API enrichment ---------------------------------------------------------------
    # Filled by the `fetch_wheelpros_products` command from GET /products/v1/search/{wheel,tire,
    # accessory}. Deliberately a separate blob from raw_data: the two sources have different key
    # spaces and different refresh cadences, so merging them would make it ambiguous which source
    # a key came from -- and the next CSV sync would clobber the API keys.
    api_data = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text=(
            "The Product API search row verbatim: upc, title, brand, inventory, properties, "
            "prices (msrp/map/nip) and the full images list with all four size variants. "
            "Re-derive columns from here; never re-crawl."
        ),
    )
    api_synced_at = django_db_models.DateTimeField(
        null=True,
        blank=True,
        db_index=True,
        help_text="When api_data was last refreshed. NULL means the API has never matched this row.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_parts"
        indexes = [
            # Every join into this table is by part number alone -- provider_parts links via
            # split_part(provider_external_id, '_', 2) with no brand in hand -- and the
            # UNIQUE(brand_id, part_number) index cannot serve a lookup that does not know
            # its leading column.
            django_db_models.Index(fields=["part_number"], name="wheelpros_parts_part_no_idx"),
        ]
        unique_together = [["brand", "part_number"]]


class WheelProsCompanyPricing(django_db_models.Model):
    """
    Per-company Wheel Pros pricing for a catalog row (WheelProsPart).
    MSRP/MAP come from each company's SFTP feed; ``cost_usd`` is derived from MSRP and optional
    credential fields ``wheel_markup`` / ``tire_markup`` / ``accessories_markup`` (percent off list).
    """

    part = django_db_models.ForeignKey(
        WheelProsPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="wheelpros_company_pricing",
    )
    msrp_usd = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_usd = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cost_usd = django_db_models.DecimalField(
        max_digits=12,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="Dealer cost derived from MSRP and company wheel/tire/accessories discount % in credentials.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_company_pricing"
        unique_together = [["part", "company"]]


class RoughCountryBrand(django_db_models.Model):
    """Single brand from Rough Country feed (e.g. manufacturer 'Rough Country')."""

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "rough_country_brands"
        unique_together = [["external_id"]]


class RoughCountryPart(django_db_models.Model):
    """Part from Rough Country feed (General tab)."""

    brand = django_db_models.ForeignKey(
        RoughCountryBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    sku = django_db_models.CharField(max_length=255)
    title = django_db_models.CharField(max_length=512, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    sale_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cnd_map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cnd_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    availability = django_db_models.CharField(max_length=255, null=True, blank=True)
    nv_stock = django_db_models.IntegerField(null=True, blank=True)
    tn_stock = django_db_models.IntegerField(null=True, blank=True)
    link = django_db_models.TextField(null=True, blank=True)
    image_1 = django_db_models.TextField(null=True, blank=True)
    image_2 = django_db_models.TextField(null=True, blank=True)
    image_3 = django_db_models.TextField(null=True, blank=True)
    image_4 = django_db_models.TextField(null=True, blank=True)
    image_5 = django_db_models.TextField(null=True, blank=True)
    image_6 = django_db_models.TextField(null=True, blank=True)
    video = django_db_models.TextField(null=True, blank=True)
    features = django_db_models.TextField(null=True, blank=True)
    notes = django_db_models.TextField(null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    manufacturer = django_db_models.CharField(max_length=255, null=True, blank=True)
    upc = django_db_models.CharField(max_length=255, null=True, blank=True)
    weight = django_db_models.CharField(max_length=64, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    length = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    added_date = django_db_models.DateField(null=True, blank=True)
    is_discontinued = django_db_models.BooleanField(default=False)
    discontinued_date = django_db_models.DateTimeField(null=True, blank=True)
    replacement_sku = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "rough_country_parts"
        unique_together = [["brand", "sku"]]


class RoughCountryCompanyPricing(django_db_models.Model):
    """
    Per-company Rough Country pricing for a catalog row (RoughCountryPart).
    Catalog/non-price fields live on RoughCountryPart; feed prices are stored per company
    so ProviderPartCompanyPricing sync keys off (part, company) like other providers.
    """

    part = django_db_models.ForeignKey(
        RoughCountryPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="rough_country_company_pricing",
    )
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    sale_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cnd_map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cnd_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "rough_country_company_pricing"
        unique_together = [["part", "company"]]


class RoughCountryFitment(django_db_models.Model):
    """Vehicle fitment from Rough Country feed (Vehicle Fitment tab)."""

    part = django_db_models.ForeignKey(
        RoughCountryPart,
        on_delete=django_db_models.CASCADE,
        related_name="fitments",
    )
    start_year = django_db_models.IntegerField(null=True, blank=True)
    end_year = django_db_models.IntegerField(null=True, blank=True)
    make = django_db_models.CharField(max_length=128, null=True, blank=True)
    model = django_db_models.CharField(max_length=128, null=True, blank=True)
    submodel = django_db_models.CharField(max_length=255, null=True, blank=True)
    drive = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "rough_country_fitment"
        unique_together = [["part", "start_year", "end_year", "make", "model", "submodel", "drive"]]


class BrandRoughCountryBrandMapping(django_db_models.Model):
    """Maps our Brands to RoughCountryBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="rough_country_brand_mappings",
    )
    rough_country_brand = django_db_models.ForeignKey(
        RoughCountryBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_rough_country_brand_mapping"
        unique_together = ["brand", "rough_country_brand"]


class QuadratecBrand(django_db_models.Model):
    """Single brand from the Quadratec feed (feed 'Brand' column, stored uppercase)."""

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "quadratec_brands"
        unique_together = [["external_id"]]


class QuadratecPart(django_db_models.Model):
    """
    Part from the Quadratec feeds (catalog + distributor-wide inventory; not per-company --
    see QuadratecCompanyPricing for per-company price). ``sku`` is Quadratec's own part number
    (Quadratec PN); ``mpn`` is the manufacturer part number (MPN / Part No). Warehouse stock
    columns come from the wholesale feed and are Quadratec-wide, like RoughCountryPart's
    nv_stock/tn_stock. Prices live per company on QuadratecCompanyPricing.
    """

    brand = django_db_models.ForeignKey(
        QuadratecBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    sku = django_db_models.CharField(max_length=255)
    mpn = django_db_models.CharField(max_length=255, null=True, blank=True)
    title = django_db_models.CharField(max_length=512, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    upc = django_db_models.CharField(max_length=255, null=True, blank=True)
    inv_pa1 = django_db_models.IntegerField(null=True, blank=True)
    inv_pa2 = django_db_models.IntegerField(null=True, blank=True)
    inv_nv1 = django_db_models.IntegerField(null=True, blank=True)
    inv_total = django_db_models.IntegerField(null=True, blank=True)
    shipping_surcharge = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "quadratec_parts"
        unique_together = [["brand", "sku"]]


class QuadratecCompanyPricing(django_db_models.Model):
    """
    Per-company Quadratec pricing for a catalog row (QuadratecPart). Catalog/non-price fields
    live on QuadratecPart; feed prices are stored per company so ProviderPartCompanyPricing sync
    keys off (part, company) like other providers. ``cost`` is the dealer cost from the wholesale
    feed; ``retail_price``/``map`` are MSRP/MAP; ``wholesale_price`` is the pricing-sheet wholesale.
    """

    part = django_db_models.ForeignKey(
        QuadratecPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="quadratec_company_pricing",
    )
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    wholesale_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "quadratec_company_pricing"
        unique_together = [["part", "company"]]


class BrandQuadratecBrandMapping(django_db_models.Model):
    """Maps our Brands to QuadratecBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="quadratec_brand_mappings",
    )
    quadratec_brand = django_db_models.ForeignKey(
        QuadratecBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_quadratec_brand_mapping"
        unique_together = ["brand", "quadratec_brand"]


class VossenBrand(django_db_models.Model):
    """Single brand from the Vossen feed — always one row, "VOSSEN" (Vossen is brand=distributor)."""

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "vossen_brands"
        unique_together = [["external_id"]]


class VossenPart(django_db_models.Model):
    """
    Part from Vossen's AfterMarket.aspx CSV feed (catalog + manufacturer-wide stock; not
    per-company — see VossenCompanyPricing for per-company price). Wheel-spec columns
    (diameter/width/offset/bolt_pattern/center_bore) are stored as CharField like
    WheelProsPart's equivalents since raw feed formats vary and non-wheel rows (caps, lug nuts)
    carry "0"/blank placeholders rather than real dimensions.
    """

    brand = django_db_models.ForeignKey(
        VossenBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    sku = django_db_models.CharField(max_length=255)
    description = django_db_models.TextField(null=True, blank=True)
    available = django_db_models.IntegerField(null=True, blank=True)
    diameter = django_db_models.CharField(max_length=64, null=True, blank=True)
    width = django_db_models.CharField(max_length=64, null=True, blank=True)
    offset = django_db_models.CharField(max_length=64, null=True, blank=True)
    bolt_pattern = django_db_models.CharField(max_length=64, null=True, blank=True)
    center_bore = django_db_models.CharField(max_length=64, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "vossen_parts"
        unique_together = [["brand", "sku"]]


class VossenCompanyPricing(django_db_models.Model):
    """
    Per-company Vossen pricing for a catalog row (VossenPart), read from that company's own
    feed_url — mirrors RoughCountryCompanyPricing's split (catalog/stock on the Part, price
    per company) so ProviderPartCompanyPricing sync keys off (part, company) like other providers.
    """

    part = django_db_models.ForeignKey(
        VossenPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="vossen_company_pricing",
    )
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "vossen_company_pricing"
        unique_together = [["part", "company"]]


class BrandVossenBrandMapping(django_db_models.Model):
    """Maps our Brands to VossenBrand (for master parts sync). Always a single row in practice."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="vossen_brand_mappings",
    )
    vossen_brand = django_db_models.ForeignKey(
        VossenBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_vossen_brand_mapping"
        unique_together = ["brand", "vossen_brand"]


class TireRackBrand(django_db_models.Model):
    """
    Manufacturer label from TireRack's feed (``Manufacturer Name`` column, e.g. "Bridgestone") --
    unlike VossenBrand (always one row, since Vossen itself is the brand), TireRack's single feed
    covers many tire manufacturers, one row per distinct name. The feed has no numeric/external
    id for a brand, so ``name`` is the natural key.
    """

    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tirerack_brands"
        unique_together = [["name"]]


class BrandTireRackBrandMapping(django_db_models.Model):
    """Maps our Brands to TireRackBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="tirerack_brand_mappings",
    )
    tirerack_brand = django_db_models.ForeignKey(
        TireRackBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_tirerack_brand_mapping"
        unique_together = [["brand", "tirerack_brand"]]


class TireRackParts(django_db_models.Model):
    """
    Row from TireRack's SFTP CSV feed. Each company has its own TireRack dealer account/feed
    (same pattern as DlgParts/DlgCompanyPricing) -- catalog/inventory fields here come from the
    PRIMARY connection's own feed only (shared catalog, mirrors DLG); company-specific cost
    lives on TireRackCompanyPricing, sourced from each company's own SFTP pull (see
    tirerack.sync_tirerack_company_pricing_for_company_provider).
    """

    brand = django_db_models.ForeignKey(
        TireRackBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    part_number = django_db_models.CharField(max_length=255)
    description = django_db_models.TextField(null=True, blank=True)
    quantity = django_db_models.IntegerField(null=True, blank=True)
    country_of_origin = django_db_models.CharField(max_length=255, null=True, blank=True)
    fet = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    base_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    total_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    road_hazard_warranty = django_db_models.CharField(max_length=255, null=True, blank=True)
    treadlife_warranty_1 = django_db_models.CharField(max_length=255, null=True, blank=True)
    treadlife_warranty_2 = django_db_models.CharField(max_length=255, null=True, blank=True)
    treadlife_warranty_3 = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tirerack_parts"
        unique_together = [["part_number", "brand"]]


class TireRackCompanyPricing(django_db_models.Model):
    """
    Per-company TireRack pricing for a TireRackParts row (from that company's own SFTP feed --
    each company has its own TireRack dealer account/credentials, same as DlgCompanyPricing).
    Catalog/inventory fields stay on TireRackParts (shared, from the primary connection);
    total_price here is the company-specific amount.
    """

    part = django_db_models.ForeignKey(
        TireRackParts,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="tirerack_company_pricing",
    )
    total_price = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tirerack_company_pricing"
        unique_together = [["part", "company"]]


class NtwBrand(django_db_models.Model):
    """
    Tire manufacturer label from NTW's feed (column 12, e.g. "Michelin"). NTW is TBC
    Corporation's wholesale arm and resells many manufacturers through one feed, so this is the
    many-rows case like TireRackBrand rather than the single-row case like VossenBrand. The feed
    carries no numeric brand id, so ``name`` is the natural key.

    The feed's product id (column 14) is ``<PREFIX>-<part number>`` where the prefix is a short
    code for the brand ("MICH-87266", "SAIL-5540843"). That prefix is NOT used as the key: 58 of
    3,533 rows in the first live file do not follow the pattern, and the same prefix is not
    guaranteed stable across TBC's own systems. Match on the spelled-out name.
    """

    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "ntw_brands"
        unique_together = [["name"]]


class BrandNtwBrandMapping(django_db_models.Model):
    """Maps our Brands to NtwBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="ntw_brand_mappings",
    )
    ntw_brand = django_db_models.ForeignKey(
        NtwBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_ntw_brand_mapping"
        unique_together = [["brand", "ntw_brand"]]


class NtwLocation(django_db_models.Model):
    """
    TBC branch/warehouse decoded from a bare ``locationId``, the same role MeyerLocation plays
    for Meyer -- so a product page can say "Miami Gardens, FL" instead of "3269".

    Unlike every other location table here, there is no endpoint to load it from: TBC publishes
    no locations API (``/v2/locations`` 404s). What they do give is the full address inline on
    every ``availableSource`` of an inventory response, and a location object with a real
    ``name`` on an order status. So this table is filled opportunistically from traffic we were
    making anyway -- see ``src.integrations.services.ntw.record_ntw_locations``.

    Two consequences of that, both deliberate:

    * It is incomplete by construction. A branch nobody has queried yet is simply absent, and
      callers fall back to showing the raw id rather than hiding the stock.
    * ``name`` is usually empty. Inventory responses carry an address but no name; only order
      statuses carry one ("RIVIERA BEACH FL2"). The display label therefore prefers ``name``
      when we have it and falls back to "CITY, ST".
    """

    external_id = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255, blank=True)
    street = django_db_models.CharField(max_length=255, blank=True)
    city = django_db_models.CharField(max_length=255, blank=True)
    state = django_db_models.CharField(max_length=64, blank=True)
    country = django_db_models.CharField(max_length=64, blank=True)
    zip_code = django_db_models.CharField(max_length=32, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "ntw_locations"
        unique_together = ["external_id"]

    def label(self) -> str:
        """Human-readable form, falling back through name -> "CITY, ST" -> the bare id."""
        if self.name:
            return self.name
        place = ", ".join(p for p in (self.city, self.state) if p)
        return place or self.external_id


class NtwParts(django_db_models.Model):
    """
    Row from NTW's MOVEit CSV feed. The file is **headerless** -- 14 positional columns, verified
    against the first live file (DELTI_0037746990_20261026230053.csv, 3,533 rows):

        1 account number (zero-padded to 10)      8 size component 2
        2 location/warehouse id                   9 size component 3 (rim diameter)
        3 description (brand + model + use)      10 cost
        4 size description (sidewall string)     11 model name
        5 quantity (decimal-formatted)           12 brand name
        6 category                               13 part number
        7 size component 1                       14 product id ("<PREFIX>-<part number>")

    Columns 7-9 are positional and their meaning depends on the notation: for metric they are
    section width / aspect ratio / rim, but for a numeric size like "11X4.00-5" column 7 is the
    overall diameter, not a width. They are stored verbatim as ``size_component_*`` and are
    **never** read as dimensions -- ``src.domain.tire_size`` parses ``size_description`` instead,
    which is the source of truth for every tire in this codebase (see TireSpec's docstring).

    **The file lists in-stock items only.** Not one of those 3,533 rows had a zero quantity, so a
    tire that sells out does not arrive with qty 0 -- it simply stops appearing. Catalog rows are
    therefore kept and zeroed rather than deleted when they fall out of a file; see
    ``src.integrations.services.ntw.zero_out_absent_ntw_parts``, which is the reconciliation pass
    an upsert alone cannot provide.

    ``quantity`` and ``cost`` here come from the PRIMARY connection's feed only, and are
    warehouse-specific to whichever branch serves that dealer (3289 for the first account we
    connected) -- so for other dealers they are indicative, not authoritative. Per-company cost
    lives on NtwCompanyPricing, pulled from that company's own feed. Same split as TireRack and
    DLG.
    """

    brand = django_db_models.ForeignKey(
        NtwBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    part_number = django_db_models.CharField(max_length=255)
    product_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    model_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    size_description = django_db_models.CharField(max_length=255, null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    size_component_1 = django_db_models.CharField(max_length=32, null=True, blank=True)
    size_component_2 = django_db_models.CharField(max_length=32, null=True, blank=True)
    size_component_3 = django_db_models.CharField(max_length=32, null=True, blank=True)
    quantity = django_db_models.IntegerField(null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    location_id = django_db_models.CharField(max_length=64, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "ntw_parts"
        unique_together = [["part_number", "brand"]]


class NtwCompanyPricing(django_db_models.Model):
    """
    Per-company NTW cost and on-hand quantity for an NtwParts row, from that company's own MOVEit
    feed. Unlike TireRackCompanyPricing this carries ``quantity`` as well as ``cost``: NTW's file
    is per-dealer-warehouse, so two dealers on different branches legitimately see different
    quantities for the same tire, and the global ProviderPartInventory row (fed from the primary
    connection) cannot represent both. The per-company number is the accurate one for that
    company; the global one is what search and the catalog show.
    """

    part = django_db_models.ForeignKey(
        NtwParts,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="ntw_company_pricing",
    )
    cost = django_db_models.DecimalField(max_digits=14, decimal_places=5, null=True, blank=True)
    quantity = django_db_models.IntegerField(null=True, blank=True)
    location_id = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "ntw_company_pricing"
        unique_together = [["part", "company"]]


class SbBrand(django_db_models.Model):
    """
    Brand label from the S&B dealer workbooks (stored uppercase). S&B ship more than one line
    through the same files: ``S&B`` and ``JLT`` in the pricing master's ``brand`` column, plus
    ``J&L`` in the Shopify export's ``Vendor`` column (JLT's earlier name, still on some older
    products). Each gets its own row so BrandSbBrandMapping can point them at different
    ``Brands`` -- an S&B intake and a JLT intake are not the same brand to a dealer.
    """

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sb_brands"
        unique_together = [["external_id"]]


class BrandSbBrandMapping(django_db_models.Model):
    """Maps our Brands to SbBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="sb_brand_mappings",
    )
    sb_brand = django_db_models.ForeignKey(
        SbBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_sb_brand_mapping"
        unique_together = ["brand", "sb_brand"]


class SbPart(django_db_models.Model):
    """
    One S&B/JLT SKU, assembled from both of S&B's shared dealer workbooks (see the S&B block in
    ``src/constants.py`` for what each one is):

      * the pricing master's ``All Product Info`` tab is the authoritative catalog -- it decides
        which SKUs exist, and carries pricing, dimensions, compliance text and the install links.
      * the Shopify export adds what a dealer actually needs to merchandise the part: the HTML
        description and the product imagery. It is matched in by SKU and only ever fills fields
        the pricing master doesn't have, so a SKU missing from Shopify is still a complete part.

    **Prices here are S&B's published numbers, identical for every dealer** -- including both
    dealer levels, because the sheet lists both and which one applies is a fact about the dealer
    rather than the part. The per-company resolution of that lives in SbCompanyPricing.

    Stock is deliberately **not** on this model: it is the one thing not in either workbook, it
    arrives by a completely different route (a dealer emails S&B, forwards the reply, support drops
    it on the relay) and on its own cadence, so it lives in ``SbInventory``. A part with no
    ``SbInventory`` row has never been quoted a stock figure, which is a different statement from
    being out of stock -- see that model.
    """

    brand = django_db_models.ForeignKey(
        SbBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    sku = django_db_models.CharField(max_length=255)
    upc = django_db_models.CharField(max_length=255, null=True, blank=True)
    title = django_db_models.CharField(max_length=512, null=True, blank=True)
    # HTML, from the Shopify export's "Body (HTML)" column; NULL for SKUs not in that workbook.
    description = django_db_models.TextField(null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    # S&B's own filter media ("Cotton", "Dry", "Dry Cleanable") and application ("Gas", "Diesel",
    # "UTV", "Van") vocabularies. The sheet writes "-" for not-applicable; that is normalized to
    # NULL on ingest so a missing value never reads as a real one.
    filter_type = django_db_models.CharField(max_length=64, null=True, blank=True)
    vehicle_type = django_db_models.CharField(max_length=64, null=True, blank=True)
    # Shopify's own product type, a second and coarser category vocabulary than S&B's above.
    shopify_product_type = django_db_models.CharField(max_length=255, null=True, blank=True)
    shopify_product_id = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Published prices, the same for every dealer. level_1/level_2 are dealer cost; level_2 needs
    # $5,000+ in annual purchases (S&B's note on the sheet) -- see SbCompanyPricing.
    us_retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    canadian_retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    level_1_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    level_2_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    weight = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    shipping_width = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    shipping_height = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    shipping_length = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)

    # Compliance / legal, all straight from the sheet. Worth keeping verbatim rather than
    # summarising: prop_65_warning is the exact text a dealer is required to reproduce, and the
    # CARB fields decide whether a part may be sold in California at all.
    prop_65_warning = django_db_models.TextField(null=True, blank=True)
    warning_label_letter = django_db_models.CharField(max_length=8, null=True, blank=True)
    emissions_code = django_db_models.CharField(max_length=16, null=True, blank=True)
    carb_exempt_id = django_db_models.CharField(max_length=128, null=True, blank=True)
    # "Yes" / "No" / "Pending" in the sheet -- tri-state, so NullBooleanField would lose
    # "Pending" (a part mid-certification, which a dealer must not treat as either).
    fifty_state_street_legal = django_db_models.CharField(max_length=16, null=True, blank=True)
    tune_required = django_db_models.CharField(max_length=16, null=True, blank=True)

    iso5011_test_results = django_db_models.TextField(null=True, blank=True)
    install_video_url = django_db_models.TextField(null=True, blank=True)
    installation_instructions_url = django_db_models.TextField(null=True, blank=True)
    quantity_of_oil = django_db_models.CharField(max_length=64, null=True, blank=True)
    quantity_of_oil_power_stack = django_db_models.CharField(max_length=64, null=True, blank=True)

    # image_1..image_6 mirror RoughCountryPart's shape so master_part_enrichment can read S&B the
    # same way it reads Rough Country; ``images`` keeps the full list for the parts that have more
    # than six (S&B's richest products carry 20+).
    image_1 = django_db_models.TextField(null=True, blank=True)
    image_2 = django_db_models.TextField(null=True, blank=True)
    image_3 = django_db_models.TextField(null=True, blank=True)
    image_4 = django_db_models.TextField(null=True, blank=True)
    image_5 = django_db_models.TextField(null=True, blank=True)
    image_6 = django_db_models.TextField(null=True, blank=True)
    images = django_db_models.JSONField(null=True, blank=True)
    video = django_db_models.TextField(null=True, blank=True)

    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sb_parts"
        unique_together = [["brand", "sku"]]
        indexes = [
            django_db_models.Index(fields=["sku"], name="sb_parts_sku_idx"),
        ]


class SbInventory(django_db_models.Model):
    """
    Live stock for one SbPart.

    Its own table rather than a column on SbPart because the data has nothing in common with the
    catalog: it is not in either of S&B's workbooks, it arrives by a different route entirely (a
    dealer emails S&B with "Live Inventory" in the subject, forwards the reply to support, and
    support drops the attachment on that company's relay folder -- see
    ``src.integrations.clients.sb.relay``), and it changes on its own cadence. Keeping it separate
    means the nightly catalog ingest and the inventory sweep never write the same row, and
    "we have no stock figure for this part" is the absence of a row rather than a NULL that has to
    be told apart from a real zero.

    **One row per part, not per company.** S&B send each dealer their own file, but everything else
    about SbPart is shared across the network, and ProviderPartInventory itself is per
    provider-part rather than per company -- so a per-company figure here could not propagate
    anywhere. ``source_company`` records whose forwarded file a figure came from, so the sharing is
    auditable instead of invisible; revisit the shape if real files from two dealers ever turn out
    to disagree.

    ``available_qty`` of 0 is a real statement ("S&B told us this is out of stock") and is synced
    through to ProviderPartInventory as such. No row at all is the "never told" case.
    """

    part = django_db_models.OneToOneField(
        SbPart,
        on_delete=django_db_models.CASCADE,
        related_name="inventory",
    )
    available_qty = django_db_models.IntegerField(null=True, blank=True)
    # Whose forwarded file this figure came from -- SET_NULL so losing the company that supplied
    # it never deletes a stock figure the rest of the network is still reading.
    source_company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="sb_inventory_contributions",
    )
    # The basename of the relay file, kept for support: "which file said 7?" is the first question
    # when a dealer disputes a quantity.
    source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    last_synced_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sb_inventory"


class SbCompanyPricing(django_db_models.Model):
    """
    Per-company resolution of S&B's published prices for one SbPart.

    S&B publish one file for the whole dealer network, so unlike Rough Country or DLG there is no
    per-company feed to read -- this table exists because the *same* published numbers resolve
    differently per dealer. Two inputs, both from CompanyProviders.credentials["feed"]:
    ``pricing_level`` picks ``cost`` from the part's level_1_price or level_2_price, and
    ``price_region`` picks ``retail_price`` from its US or Canadian column.

    Keeping it as a table rather than computing it on the fly in
    ``sync_provider_pricing_from_sb_for_company`` buys one real thing: every other provider's
    pricing job reads a per-company table, so S&B's job is the same shape as all of them, and a
    dealer's effective cost is inspectable in SQL when they query an invoice.
    """

    part = django_db_models.ForeignKey(
        SbPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="sb_company_pricing",
    )
    # The level actually applied, stored alongside the amount: when a dealer disputes a cost the
    # first question is which level we had them on at the time.
    pricing_level = django_db_models.IntegerField(null=True, blank=True)
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sb_company_pricing"
        unique_together = [["part", "company"]]


class SbFitment(django_db_models.Model):
    """
    Vehicle fitment for an SbPart, normalized from the three different spellings S&B ship it in
    (see ``src.integrations.services.sb`` for the parsers):

      * the pricing master's ``Fitment`` tab -- ``sku | Year | Make | Model | Engine``, where Year
        is anything from ``2015`` to ``1990 - 1991, 1993 - 1996``.
      * the Shopify export's ``convermax.fitment`` metafield -- ``2015-2026|Ford|F-150|3.5L
        Ecoboost, Gas``, newline-separated on one tab and a JSON array on the other.
      * the pricing master's ``miva export`` tab -- ``2022>Toyota>Tundra>3.5L, Gas``, one row per
        SKU with every vehicle pipe-joined. A legacy storefront dump, and by far the widest
        coverage: it carries fitment for thousands of older SKUs the Fitment tab has dropped.

    ``source`` records which one produced the row. All three feed the same unique key, so a
    vehicle listed in two of them is one row, not two; ingest prefers the richest source for a
    given vehicle and ``source`` names the winner.

    Year ranges are stored as a range, matching MasterPartFitment -- a ``1990 - 1991, 1993 - 1996``
    cell becomes two rows rather than one row spanning 1990-1996, because the gap years are
    genuinely not covered and flattening them would invent fitment.
    """

    part = django_db_models.ForeignKey(
        SbPart,
        on_delete=django_db_models.CASCADE,
        related_name="fitments",
    )
    start_year = django_db_models.IntegerField(null=True, blank=True)
    end_year = django_db_models.IntegerField(null=True, blank=True)
    make = django_db_models.CharField(max_length=128, null=True, blank=True)
    model = django_db_models.CharField(max_length=128, null=True, blank=True)
    # blank=True, default="" rather than null: Postgres treats each NULL as distinct for
    # uniqueness, which would break pgbulk.upsert dedup on unique_together below. Same reason
    # MasterPartFitment does it.
    submodel = django_db_models.CharField(max_length=255, blank=True, default="")
    engine = django_db_models.CharField(max_length=255, blank=True, default="")
    source = django_db_models.CharField(max_length=32, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "sb_fitment"
        unique_together = [["part", "start_year", "end_year", "make", "model", "submodel", "engine"]]


class MasterPart(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="master_parts")
    part_number = django_db_models.CharField(max_length=255)
    sku = django_db_models.CharField(max_length=255, null=True)
    description = django_db_models.TextField(null=True)
    aaia_code = django_db_models.CharField(max_length=255, null=True)
    image_url = django_db_models.TextField(null=True)
    gtin = django_db_models.CharField(max_length=255, null=True, blank=True)
    overview_category = django_db_models.CharField(max_length=255, null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    # wheel / tire / part -- see src.enums.ProductType and the rules in
    # src.integrations.utils.product_type. NULL means "not classified yet", never "part":
    # 1.65M master parts reach us only through distributors that ship no type signal at all
    # (A-Tech, Keystone, Motor State, Quadratec, DLG), and guessing on those would bury the gap.
    product_type = django_db_models.CharField(max_length=16, null=True, blank=True, db_index=True)
    # AutoCare PCdb PartTerminologyID -- see PcdbTerminologyFlat for the terminology table and
    # ProductLineTerminologyMap for the group-level classification this is propagated from.
    # Not a Django FK to PcdbTerminologyFlat, matching how the Pcdb* tables avoid FKs to each
    # other (see src/models.py's Pcdb* section) -- validated by application code instead, so a
    # PCdb reload/migration never has to touch every classified MasterPart row's constraint.
    # NULL means "not classified yet" -- same never-guess convention as product_type above.
    part_terminology_id = django_db_models.IntegerField(null=True, blank=True, db_index=True)
    # Which rule produced product_type, e.g. "wheelpros:feed_type", "turn14:category",
    # "pcdb:7644", "keyword:tirerack-tire-size". Provenance is what makes a
    # 3.2M-row classification auditable and selectively re-runnable -- the inferential tiers
    # (brand:, keyword:) can be reverted on their own with a single DELETE-shaped UPDATE without
    # touching anything a distributor actually told us.
    product_type_source = django_db_models.CharField(max_length=64, null=True, blank=True)
    # Extra spellings of this part's number that a customer might type, indexed as a searchable
    # attribute alongside part_number (see src.search.meilisearch_client.SEARCHABLE_ATTRIBUTES).
    #
    # Populated from the PACE catalog's own search-key expansion (pace_parts.part_search) by
    # backfill_master_part_aliases_from_pace. These are NOT interchange or superseded numbers:
    # PACE generates them from the part's own number -- punctuation stripped, then each form
    # prefixed with the AAM member's line code, with and without a hyphen. So '71822-00-88'
    # carries ['718220088', 'COV718220088', 'COV-718220088', 'COV71822-00-88',
    # 'COV-71822-00-88']. Indexing them means a search for any of those forms lands on the part.
    #
    # Typo tolerance is disabled on this attribute: one character off a part number is a
    # different part, not a near miss.
    part_aliases = django_db_models.JSONField(default=list, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "master_parts"
        unique_together = [["brand", "part_number"]]
        indexes = [
            django_db_models.Index(fields=["brand", "sku"], name="master_parts_brand_sku_idx"),
        ]


class ProviderPart(django_db_models.Model):
    master_part = django_db_models.ForeignKey(
        MasterPart, on_delete=django_db_models.CASCADE, related_name="provider_parts"
    )
    provider = django_db_models.ForeignKey(Providers, on_delete=django_db_models.CASCADE, related_name="provider_parts")
    provider_external_id = django_db_models.CharField(max_length=255)
    distributor_refreshed_at = django_db_models.DateTimeField(
        null=True,
        blank=True,
        help_text="Last refresh time from the distributor part row (source updated_at) when master parts sync ran.",
    )
    overview_category = django_db_models.CharField(max_length=255, null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)
    product_details = django_db_models.JSONField(null=True)
    is_discontinued = django_db_models.BooleanField(default=False)
    # Distinct from is_discontinued above: for a distributor whose feed has no explicit status
    # of its own (e.g. Keystone), a part simply going absent from the current feed can't be told
    # apart from "temporarily special-order only" vs. "discontinued for good" -- this flag is
    # that inferred "not in the current feed" signal, kept separate from is_discontinued (which
    # a distributor's own explicit discontinued flag still sets, where one exists) rather than
    # overloading one field with two different confidence levels. See KeystoneParts.is_special_order
    # for how it's computed on the feed side.
    is_special_order = django_db_models.BooleanField(default=False)
    # True when the distributor's own feed flags this as a kit (e.g. Keystone's IsKit) --
    # denormalized here so cart/quote code can check kit-ness without joining
    # kit_components. See ProviderPartKitComponent for the actual component breakdown; this
    # flag can be True with zero linked components if the feed's component VCPNs haven't
    # resolved to a ProviderPart yet (not yet synced, or a raw-data quality issue).
    is_kit = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "provider_parts"
        unique_together = [["master_part", "provider"]]
        indexes = [
            django_db_models.Index(fields=["category"], name="pp_category_idx"),
            django_db_models.Index(fields=["overview_category"], name="pp_overview_category_idx"),
        ]


class ProviderPartKitComponent(django_db_models.Model):
    """
    One component line of a kit ProviderPart (kit_part.is_kit=True) -- decoded from the
    distributor's own kit-components feed field into real FKs against the same provider's
    normal catalog rows, not just raw part-number strings. Lives on ProviderPart generically
    (not a Keystone-only table): Premier's PremierParts has the same is_kit/kit_component_list
    *concept*, populated into this same table by sync_premier_kit_components -- but NOT the
    identical raw format an earlier version of this docstring assumed. Confirmed live against
    real rows of each:
      - Keystone's KitComponents: hyphen-joined pairs, pipe-separated ("B94GNRC823-1|
        B94GNRM1123-1|") -- safe to split on each token's trailing hyphen since Keystone's own
        VCPN format never contains one (see master_parts._parse_keystone_kit_components).
      - Premier's Kit Component List: alternating pipe-delimited tokens, not hyphen-joined
        ("SYN8863-10|1|SYN8855-02|1|...") -- Premier part numbers routinely contain hyphens
        themselves (e.g. "SYN8863-10"), which is exactly why Keystone's hyphen-split approach
        would be ambiguous here (see master_parts._parse_premier_kit_components).
    Each distributor's own sync function owns decoding its own raw format into this shared
    table; don't assume a new distributor's kit-components field matches either shape without
    checking real rows first.

    The whole point of resolving real ProviderPart rows here (not just storing part-number
    text) is that "add a kit to cart" can add its components directly -- see
    purchase_orders_services.add_cart_item, which is already provider-agnostic and needs no
    per-distributor changes -- instead of ever sending the kit's own item number to a
    distributor's order API. Keystone's own API cannot place a kit order at all: confirmed live
    that GetShippingOptionsMultiplePartsPerWarehouse rejects a kit VCPN outright at quote time,
    and ShipOrderDropShipMultipleParts silently explodes one into components server-side at
    submit time with no way to reconcile that back to our own line items (see
    src.integrations.orders.keystone's module docstring). Premier's own order API's kit
    behavior is untested/undocumented (no confirmed failure, unlike Keystone) -- treated as
    unverified and risky by default rather than assumed safe. Expanding into components
    ourselves, before either distributor's order API is ever called, sidesteps both cases.
    """

    kit_part = django_db_models.ForeignKey(
        ProviderPart, on_delete=django_db_models.CASCADE, related_name="kit_components"
    )
    component_part = django_db_models.ForeignKey(
        ProviderPart, on_delete=django_db_models.PROTECT, related_name="kit_of"
    )
    quantity = django_db_models.PositiveIntegerField()

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "provider_part_kit_components"
        unique_together = [["kit_part", "component_part"]]


class ProviderPartInventory(django_db_models.Model):
    provider_part = django_db_models.OneToOneField(
        ProviderPart, on_delete=django_db_models.CASCADE, related_name="inventory"
    )
    warehouse_total_qty = django_db_models.IntegerField(default=0)
    manufacturer_inventory = django_db_models.IntegerField(null=True)
    manufacturer_esd = django_db_models.DateField(null=True)
    warehouse_availability = django_db_models.JSONField(null=True)
    last_synced_at = django_db_models.DateTimeField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "provider_part_inventory"


class ProviderPartCompanyPricing(django_db_models.Model):
    provider_part = django_db_models.ForeignKey(
        ProviderPart, on_delete=django_db_models.CASCADE, related_name="company_pricing"
    )
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="provider_part_pricing"
    )
    cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    jobber_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    map_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    msrp = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    retail_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    last_synced_at = django_db_models.DateTimeField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "provider_part_company_pricing"
        unique_together = [["provider_part", "company"]]


class AsapBrand(django_db_models.Model):
    """
    Raw ASAP Network brand catalog (GET /webapi/brands). ``brand`` is resolved directly on this
    row (no separate ``Brand<X>BrandMapping`` join table) since ASAP is an enrichment-only data
    catalog, not a distributor a company connects to.
    """

    external_id = django_db_models.CharField(max_length=64, unique=True)
    term_name = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="asap_brands"
    )
    last_synced_at = django_db_models.DateTimeField(
        null=True,
        blank=True,
        help_text="Set once a full product sync for this brand completes; skipped on future runs unless --force (ASAP is a paid API).",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "asap_brands"


class MasterPartData(django_db_models.Model):
    """
    Source-agnostic enrichment data for a MasterPart (images, description, specs, etc.),
    populated by catalog sources such as ASAP Network. Fields are filled-in only when currently
    blank, so different sources can enrich different brands (or different fields of the same
    part) without clobbering each other.
    """

    master_part = django_db_models.OneToOneField(MasterPart, on_delete=django_db_models.CASCADE, related_name="data")
    images = django_db_models.JSONField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    color = django_db_models.CharField(max_length=255, null=True, blank=True)
    material = django_db_models.CharField(max_length=255, null=True, blank=True)
    series = django_db_models.CharField(max_length=255, null=True, blank=True)
    warranty = django_db_models.CharField(max_length=255, null=True, blank=True)
    vehicle_type = django_db_models.JSONField(null=True, blank=True)
    field_specs = django_db_models.JSONField(null=True, blank=True)
    youtube_video = django_db_models.CharField(max_length=500, null=True, blank=True)
    installation_instructions = django_db_models.JSONField(null=True, blank=True)
    source_provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="master_part_data"
    )
    source_external_id = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "master_part_data"


class MasterPartFitment(django_db_models.Model):
    """
    Canonical vehicle fitment for a MasterPart. Year ranges are stored as-is (not exploded into
    per-year rows) since Postgres isn't the query layer for YMM search; per-year expansion only
    happens when building Meilisearch documents.
    """

    master_part = django_db_models.ForeignKey(MasterPart, on_delete=django_db_models.CASCADE, related_name="fitments")
    year_start = django_db_models.IntegerField()
    year_end = django_db_models.IntegerField()
    make = django_db_models.CharField(max_length=128)
    model = django_db_models.CharField(max_length=128)
    # blank=True, default="" (not null=True): Postgres treats each NULL as distinct for
    # uniqueness, which would break pgbulk.upsert dedup on unique_together below.
    submodel = django_db_models.CharField(max_length=255, blank=True, default="")
    engine = django_db_models.CharField(max_length=255, blank=True, default="")
    drive_type = django_db_models.CharField(max_length=64, blank=True, default="")
    source_provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="fitments"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "master_part_fitments"
        unique_together = [
            ["master_part", "year_start", "year_end", "make", "model", "submodel", "engine", "drive_type"]
        ]


class DirectBrand(django_db_models.Model):
    """
    Configuration of a direct brand (a Providers row whose catalog entry is flagged ``direct_brand``): the house
    company that holds its feed relay folder and shared dealer price rows, the brand's own company (its users
    approve shops), and where purchase orders and inbound files come from.
    """

    provider = django_db_models.OneToOneField(
        Providers, on_delete=django_db_models.PROTECT, related_name="direct_brand_config"
    )
    house_company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.PROTECT, related_name="direct_brands_housed"
    )
    brand_company = django_db_models.OneToOneField(
        Company,
        on_delete=django_db_models.PROTECT,
        null=True,
        blank=True,
        related_name="direct_brand_as_brand",
    )
    order_email = django_db_models.CharField(max_length=255, null=True, blank=True)
    inbound_sender_emails = django_db_models.JSONField(default=list, blank=True)
    ingest_state = django_db_models.JSONField(default=dict, blank=True)
    # ShippingPolicy (see the API contract); missing keys are filled by direct_brands.shipping_policy_payload.
    shipping_policy = django_db_models.JSONField(default=dict, blank=True)
    # Resale certificates: the states the brand wants one for (empty: the states the shop has locations in), and
    # whether one multistate certificate (MTC/SST) may cover several states.
    needed_states = django_db_models.JSONField(default=list, blank=True)
    accepts_multistate = django_db_models.BooleanField(default=True)
    # Lanyard a shop needs before it can ask for access: 0 none, 1 submitted, 2 Verified business. Only new requests
    # are checked; shops already approved keep their access.
    lanyard_min_level = django_db_models.PositiveSmallIntegerField(default=0)
    settings_updated_by = django_db_models.ForeignKey(
        auth_models.User, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "direct_brands"


class DirectBrandPart(django_db_models.Model):
    """Raw rows of a direct brand's price list (one per SKU), plus its stock snapshot."""

    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="direct_brand_parts"
    )
    line = django_db_models.CharField(max_length=32)  # the file's Brand column, title-cased ("Demon", "Rugged")
    sku = django_db_models.CharField(max_length=255)
    upc = django_db_models.TextField(null=True, blank=True)
    category = django_db_models.TextField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    dealer_price = django_db_models.DecimalField(max_digits=10, decimal_places=2)
    msrp = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    weight = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True, blank=True)
    length = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=3, null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    bullet_features = django_db_models.TextField(null=True, blank=True)
    long_description = django_db_models.TextField(null=True, blank=True)
    one_line_fitment = django_db_models.TextField(null=True, blank=True)
    raw_data = django_db_models.JSONField(default=dict, blank=True)
    # False = dropped from the latest applied price list.
    active = django_db_models.BooleanField(default=True)
    # NULL until the first stock file is applied; afterwards a full snapshot (0 when the file does not name the SKU).
    stock_qty = django_db_models.IntegerField(null=True, blank=True)
    # {warehouse label: qty} from the same stock file when it has warehouse columns (stock_qty is their sum), else {}.
    stock_by_warehouse = django_db_models.JSONField(default=dict, blank=True)
    stock_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    stock_source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    # MasterPart.id when this ingest created the master (purge marker); plain integer, no FK.
    created_master_part_id = django_db_models.BigIntegerField(null=True, blank=True)
    source_filename = django_db_models.CharField(max_length=255, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "direct_brand_parts"
        unique_together = [["provider", "sku"]]


class DirectBrandFitment(django_db_models.Model):
    """
    Raw fitment rows of a direct brand, keyed by SKU. No unique key: a file's rows are replaced in one transaction.
    """

    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="direct_brand_fitments"
    )
    sku = django_db_models.CharField(max_length=255)
    year_start = django_db_models.IntegerField(null=True, blank=True)
    year_end = django_db_models.IntegerField(null=True, blank=True)
    all_years = django_db_models.BooleanField(default=False)
    make = django_db_models.CharField(max_length=255, blank=True, default="")
    model_group = django_db_models.CharField(max_length=255, blank=True, default="")
    model = django_db_models.CharField(max_length=255, blank=True, default="")
    submodel = django_db_models.CharField(max_length=255, blank=True, default="")
    vehicle_type = django_db_models.CharField(max_length=255, blank=True, default="")
    position = django_db_models.CharField(max_length=255, blank=True, default="")
    note = django_db_models.TextField(blank=True, default="")
    engine_base_id = django_db_models.CharField(max_length=255, blank=True, default="")
    source_file = django_db_models.CharField(max_length=32)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "direct_brand_fitments"
        indexes = [django_db_models.Index(fields=["provider", "sku"], name="dbf_provider_sku_idx")]


class DirectBrandFitmentOwner(django_db_models.Model):
    """
    A MasterPart whose fitment a direct brand owns: other sources' MasterPartFitment writes for it are skipped.
    Written only by the direct-brand reconcile.
    """

    master_part = django_db_models.OneToOneField(
        MasterPart, on_delete=django_db_models.CASCADE, primary_key=True, related_name="direct_brand_fitment_owner"
    )
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="direct_brand_fitment_owners"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "direct_brand_fitment_owners"


class CategoryMapping(django_db_models.Model):
    """
    Map a distributor or feed ``source_category`` string to normalized ``category`` and ``overview_category``.
    """

    source_category = django_db_models.CharField(max_length=255, db_index=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    overview_category = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "category_mappings"


class IntegrationPricingSyncJob(django_db_models.Model):
    """
    Queue row processed by a cron management command: after integration credentials
    are saved, enqueue one job per CompanyProviders to pull distributor company
    pricing and fan out ProviderPartCompanyPricing for that company.
    """

    company_provider = django_db_models.ForeignKey(
        CompanyProviders,
        on_delete=django_db_models.CASCADE,
        related_name="pricing_sync_jobs",
    )
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=64)
    message = django_db_models.TextField(null=True, blank=True)
    error_message = django_db_models.TextField(null=True, blank=True)

    # When True the job skips the raw distributor data fetch (API / SFTP / CSV download)
    # and only runs the master-parts pricing sync layer.  Leave False (default) for
    # on-demand jobs triggered by new-company onboarding/reconnect so the full fetch + sync
    # cycle runs. NOTE: the nightly ingest_all_providers pipeline does NOT actually set this
    # True today — per-company pricing is never fetched in Phase 1, so there's nothing to
    # skip; see use_delta_fetch below for how the recurring cycle avoids a full re-fetch.
    skip_raw_fetch = django_db_models.BooleanField(default=False)

    # When True (currently only meaningful for Turn 14), the raw fetch uses the distributor's
    # pricing-changes endpoint scoped to the brands with recent changes, instead of paging
    # through every mapped brand's full pricing. Set by the recurring ingest_all_providers
    # cycle; left False for the initial connect/reconnect sync, which still wants a full fetch.
    use_delta_fetch = django_db_models.BooleanField(default=False)

    # Earliest time this job may be claimed. Set when a run is cut short by a distributor's
    # hard rate budget (see src.integrations.rate_limit.RateBudgetExhausted): the job goes back
    # to OPEN rather than FAILED, deferred until the budget window rolls over. Without this the
    # processing loop would immediately re-claim the same job and burn the retry against a
    # budget that is, by definition, already spent. Null means "claimable now".
    not_before = django_db_models.DateTimeField(null=True, blank=True, db_index=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)
    started_at = django_db_models.DateTimeField(null=True, blank=True)
    completed_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "integration_pricing_sync_job"
        ordering = ["id"]


class ScheduledTaskExecution(django_db_models.Model):
    """
    Audit table for scheduled task / cron executions (e.g. Turn 14 items updates,
    inventory updates). Reusable for any named task run on a schedule.
    """

    name = django_db_models.CharField(max_length=255)
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=255)
    message = django_db_models.TextField(null=True, blank=True)
    error_message = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)
    completed_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "scheduled_task_execution"
        ordering = ["-created_at"]


class PartRequestAudit(django_db_models.Model):
    """
    Audit log for part search and part detail API requests.
    Used to track company/user request volume (e.g. how many searches or detail views per company/user).
    """

    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="part_request_audits",
    )
    user = django_db_models.ForeignKey(
        auth_models.User,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="part_request_audits",
    )
    action = django_db_models.CharField(max_length=32)  # 'search' | 'detail'
    search_query = django_db_models.CharField(max_length=512, null=True, blank=True)
    master_part_id = django_db_models.PositiveIntegerField(null=True, blank=True)
    # Providers.id of the direct brand the viewed part belongs to; plain integer (no FK, no index) so the add stays
    # a metadata-only change on this large table.
    direct_brand_provider_id = django_db_models.IntegerField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "part_request_audit"
        ordering = ["-created_at"]
        indexes = [
            django_db_models.Index(
                fields=["company", "action", "user", "created_at"],
                name="pra_co_act_usr_crt_idx",
            ),
            django_db_models.Index(
                fields=["company", "action", "created_at"],
                name="pra_co_act_crt_idx",
            ),
        ]


class SupportTicket(django_db_models.Model):
    STATUS_OPEN = "open"
    STATUS_IN_PROGRESS = "in_progress"
    STATUS_RESOLVED = "resolved"
    STATUS_CLOSED = "closed"

    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="support_tickets",
    )
    user = django_db_models.ForeignKey(
        auth_models.User,
        on_delete=django_db_models.CASCADE,
        related_name="support_tickets",
    )
    subject = django_db_models.CharField(max_length=100)
    message = django_db_models.TextField()
    status = django_db_models.CharField(max_length=20, default=STATUS_OPEN)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "support_tickets"
        ordering = ["-created_at"]
        indexes = [
            django_db_models.Index(fields=["company"], name="st_company_idx"),
            django_db_models.Index(fields=["user"], name="st_user_idx"),
        ]


class USZipCode(django_db_models.Model):
    zip_code = django_db_models.CharField(max_length=10, unique=True)
    city = django_db_models.CharField(max_length=128)
    state = django_db_models.CharField(max_length=2)
    county = django_db_models.CharField(max_length=128, null=True, blank=True)
    latitude = django_db_models.DecimalField(max_digits=9, decimal_places=6, null=True, blank=True)
    longitude = django_db_models.DecimalField(max_digits=9, decimal_places=6, null=True, blank=True)
    population = django_db_models.IntegerField(null=True, blank=True)
    is_major_city = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "us_zip_code"
        indexes = [
            django_db_models.Index(fields=["state"], name="uszip_state_idx"),
            django_db_models.Index(fields=["state", "city"], name="uszip_state_city_idx"),
            django_db_models.Index(fields=["is_major_city"], name="uszip_major_idx"),
        ]

    def __str__(self):
        return f"{self.zip_code} - {self.city}, {self.state}"


class Lead(django_db_models.Model):
    class Status(django_db_models.IntegerChoices):
        PENDING = 0, "Pending"
        CONTACTED = 1, "Contacted"
        QUALIFIED = 2, "Qualified"
        DISQUALIFIED = 3, "Disqualified"
        CONVERTED = 4, "Converted"

    # Identity
    place_id = django_db_models.CharField(max_length=255, unique=True)
    name = django_db_models.CharField(max_length=512)

    # Location
    address = django_db_models.TextField(null=True, blank=True)
    city = django_db_models.CharField(max_length=128, null=True, blank=True)
    state = django_db_models.CharField(max_length=64, null=True, blank=True)
    zip_code = django_db_models.CharField(max_length=10, null=True, blank=True)
    latitude = django_db_models.DecimalField(max_digits=9, decimal_places=6, null=True, blank=True)
    longitude = django_db_models.DecimalField(max_digits=9, decimal_places=6, null=True, blank=True)

    # Contact
    phone = django_db_models.CharField(max_length=64, null=True, blank=True)
    website = django_db_models.URLField(max_length=512, null=True, blank=True)
    website_not_found = django_db_models.BooleanField(
        default=False, blank=True
    )  # True = Tavily+Claude couldn't find one
    website_live = django_db_models.BooleanField(null=True, blank=True)  # None = not checked yet
    emails_not_found = django_db_models.BooleanField(
        default=False, blank=True
    )  # True = enrichment tried, nothing found
    # When the web-search hunt (search_lead_emails) last ran. Distinct from emails_not_found,
    # which the site scrape sets: a scraped-and-empty row and a searched-and-empty row look
    # identical without this, and re-searching costs metered Tavily credits.
    email_search_at = django_db_models.DateTimeField(null=True, blank=True)
    email = django_db_models.EmailField(max_length=255, null=True, blank=True)
    emails = django_db_models.JSONField(default=list, blank=True)

    # Google Places data
    rating = django_db_models.DecimalField(max_digits=3, decimal_places=1, null=True, blank=True)
    review_count = django_db_models.IntegerField(null=True, blank=True)
    google_maps_url = django_db_models.URLField(max_length=512, null=True, blank=True)
    business_status = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Search metadata
    search_query = django_db_models.CharField(max_length=255, null=True, blank=True)
    source_zip = django_db_models.CharField(max_length=10, null=True, blank=True)
    category = django_db_models.CharField(max_length=128, null=True, blank=True)

    # AI qualification
    is_qualified = django_db_models.BooleanField(null=True, blank=True)
    business_typology = django_db_models.CharField(max_length=64, null=True, blank=True)
    confidence_score = django_db_models.IntegerField(null=True, blank=True)
    brands_mentioned = django_db_models.JSONField(default=list, blank=True)
    ai_reasoning = django_db_models.TextField(null=True, blank=True)
    ai_skip_reason = django_db_models.CharField(max_length=255, null=True, blank=True)
    ai_qualified_at = django_db_models.DateTimeField(null=True, blank=True)

    # CRM status
    status = django_db_models.IntegerField(choices=Status.choices, default=Status.PENDING)
    importance = django_db_models.IntegerField(null=True, blank=True)  # 1–5 score
    notes = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "lead"
        indexes = [
            django_db_models.Index(fields=["state", "city"], name="lead_state_city_idx"),
            django_db_models.Index(fields=["category"], name="lead_category_idx"),
            django_db_models.Index(fields=["status"], name="lead_status_idx"),
            django_db_models.Index(fields=["rating"], name="lead_rating_idx"),
        ]

    def __str__(self):
        return f"{self.name} ({self.city}, {self.state})"


class LeadEmail(django_db_models.Model):
    """One row per email address found on a qualified lead's website — with Reoon verification results."""

    lead = django_db_models.ForeignKey(Lead, on_delete=django_db_models.CASCADE, related_name="verified_emails")
    email = django_db_models.EmailField(max_length=255)

    # Claude AI pre-screening
    ai_valid = django_db_models.BooleanField(null=True, blank=True)  # None = not checked yet

    # Reoon verification results
    status = django_db_models.CharField(
        max_length=32, null=True, blank=True
    )  # valid, invalid, disposable, unknown, etc.
    is_valid = django_db_models.BooleanField(null=True, blank=True)
    is_disposable = django_db_models.BooleanField(null=True, blank=True)
    is_free_email = django_db_models.BooleanField(null=True, blank=True)
    is_role_based = django_db_models.BooleanField(null=True, blank=True)
    mx_found = django_db_models.BooleanField(null=True, blank=True)

    verified_at = django_db_models.DateTimeField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "lead_email"
        unique_together = [("lead", "email")]
        indexes = [
            django_db_models.Index(fields=["email"], name="lead_email_email_idx"),
            django_db_models.Index(fields=["status"], name="lead_email_status_idx"),
            django_db_models.Index(fields=["is_valid"], name="lead_email_valid_idx"),
        ]

    def __str__(self):
        return f"{self.email} ({self.status})"


class RealTruckLead(django_db_models.Model):
    """
    Dealers scraped from RealTruck's dealer locator. The table is populated by the scraper
    outside of Django (hence the text primary key coming straight from RealTruck), so the
    columns below mirror what already exists in ``realtruck_leads``.
    """

    id = django_db_models.TextField(primary_key=True)  # RealTruck's own dealer id
    name = django_db_models.TextField()

    phone = django_db_models.TextField(null=True, blank=True)
    website = django_db_models.TextField(null=True, blank=True)
    # True = Tavily+Claude searched and genuinely found nothing. Only set on a search that ran --
    # a failed search leaves this alone so the lead can be retried.
    website_not_found = django_db_models.BooleanField(default=False, blank=True)
    website_live = django_db_models.BooleanField(null=True, blank=True)  # None = not checked yet
    website_checked_at = django_db_models.DateTimeField(null=True, blank=True)
    email = django_db_models.EmailField(max_length=255, null=True, blank=True)
    emails = django_db_models.JSONField(default=list, blank=True)
    emails_not_found = django_db_models.BooleanField(default=False, blank=True)  # scraped, nothing there
    # When search_lead_emails last searched the web for this shop's address. See Lead.email_search_at.
    email_search_at = django_db_models.DateTimeField(null=True, blank=True)

    address = django_db_models.TextField(null=True, blank=True)
    city = django_db_models.TextField(null=True, blank=True)
    state = django_db_models.TextField(null=True, blank=True)
    zipcode = django_db_models.TextField(null=True, blank=True)
    country = django_db_models.TextField(null=True, blank=True)
    full_address = django_db_models.TextField(null=True, blank=True)
    lat = django_db_models.FloatField(null=True, blank=True)
    lng = django_db_models.FloatField(null=True, blank=True)

    # RealTruck dealer badges
    is_preferred = django_db_models.BooleanField(default=False)
    is_double_warranty = django_db_models.BooleanField(default=False)
    is_next_gen = django_db_models.BooleanField(default=False)
    is_real_pro = django_db_models.BooleanField(default=False)
    is_international = django_db_models.BooleanField(default=False)

    sort_order = django_db_models.IntegerField(null=True, blank=True)
    brand_count = django_db_models.IntegerField(null=True, blank=True)
    preferred_brands = django_db_models.TextField(null=True, blank=True)
    all_brands = django_db_models.TextField(null=True, blank=True)
    brands = django_db_models.JSONField(null=True, blank=True)

    # Outreach prioritisation — which qualified shops to contact first.
    # outreach_priority is a 0-100 composite of the LLM's read of the site and hard signals
    # (locations, RealTruck dealer tier, brand count); tier is just its A/B/C bucketing.
    outreach_priority = django_db_models.IntegerField(null=True, blank=True)
    priority_tier = django_db_models.CharField(max_length=1, null=True, blank=True)
    website_quality = django_db_models.IntegerField(null=True, blank=True)  # LLM 0-100
    location_count = django_db_models.IntegerField(null=True, blank=True)  # sites sharing this domain
    priority_signals = django_db_models.JSONField(default=dict, blank=True)  # what drove the score
    priority_reasoning = django_db_models.TextField(null=True, blank=True)
    prioritized_at = django_db_models.DateTimeField(null=True, blank=True)

    # AI qualification — same shape as Lead, so both sources report identically
    is_qualified = django_db_models.BooleanField(null=True, blank=True)
    business_typology = django_db_models.CharField(max_length=64, null=True, blank=True)
    confidence_score = django_db_models.IntegerField(null=True, blank=True)
    brands_mentioned = django_db_models.JSONField(default=list, blank=True)
    ai_reasoning = django_db_models.TextField(null=True, blank=True)
    ai_skip_reason = django_db_models.CharField(max_length=255, null=True, blank=True)
    ai_qualified_at = django_db_models.DateTimeField(null=True, blank=True)

    # Business-level dedupe. One dealer runs several locations, each a row here, so counting rows
    # overstates the prospect list: 6,495 leads are 4,937 businesses. business_key is the group a
    # row belongs to (shared registrable domain, or a normalised name when there is no site), and
    # exactly one row per group carries is_primary_location, so "one row per business" is a filter
    # rather than a delete -- the sibling rows still hold each branch's own address, phone and
    # brands. Written by the dedupe_realtruck_businesses command; null until it has run.
    business_key = django_db_models.TextField(null=True, blank=True)
    is_primary_location = django_db_models.BooleanField(default=False)

    # Scrape metadata
    found_via = django_db_models.TextField(null=True, blank=True)  # the search location that surfaced it
    distance_mi = django_db_models.FloatField(null=True, blank=True)
    first_seen_at = django_db_models.DateTimeField(default=timezone.now)
    last_seen_at = django_db_models.DateTimeField(default=timezone.now)

    class Meta:
        db_table = "realtruck_leads"
        indexes = [
            django_db_models.Index(fields=["state"], name="realtruck_leads_state_idx"),
            django_db_models.Index(fields=["is_preferred"], name="realtruck_leads_preferred_idx"),
            django_db_models.Index(fields=["business_key"], name="realtruck_leads_bizkey_idx"),
            django_db_models.Index(fields=["is_primary_location"], name="realtruck_leads_primary_idx"),
        ]

    def __str__(self):
        return f"{self.name} ({self.city}, {self.state})"


class RealTruckLeadEmail(django_db_models.Model):
    """
    One row per email found on a qualified RealTruck dealer's site, with Reoon results.

    A separate table rather than a nullable FK on LeadEmail: that model's ``lead`` is non-null and
    existing code dereferences it freely, so rows with no ``lead`` would break those paths.
    """

    lead = django_db_models.ForeignKey(
        RealTruckLead, on_delete=django_db_models.CASCADE, related_name="verified_emails"
    )
    email = django_db_models.EmailField(max_length=255)

    # Reoon verification results
    status = django_db_models.CharField(max_length=32, null=True, blank=True)
    is_valid = django_db_models.BooleanField(null=True, blank=True)
    is_disposable = django_db_models.BooleanField(null=True, blank=True)
    is_free_email = django_db_models.BooleanField(null=True, blank=True)
    is_role_based = django_db_models.BooleanField(null=True, blank=True)
    mx_found = django_db_models.BooleanField(null=True, blank=True)

    verified_at = django_db_models.DateTimeField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "realtruck_lead_email"
        unique_together = [("lead", "email")]
        indexes = [
            django_db_models.Index(fields=["email"], name="rt_lead_email_email_idx"),
            django_db_models.Index(fields=["status"], name="rt_lead_email_status_idx"),
            django_db_models.Index(fields=["is_valid"], name="rt_lead_email_valid_idx"),
        ]

    def __str__(self):
        return f"{self.email} ({self.status})"


class LeerLead(django_db_models.Model):
    """
    Dealers scraped from LEER's dealer locator. Like RealTruckLead the table is populated outside
    Django, so the first block mirrors what already exists in ``leer_leads``.

    Unlike RealTruck, LEER's locator publishes no website at all -- not in a column and not in the
    ``raw`` payload -- so ``website`` starts empty for every row and has to be discovered
    (``find_missing_websites --source leer``) before the liveness and qualification steps have
    anything to work with.
    """

    location_id = django_db_models.TextField(primary_key=True)  # LEER's own location id
    name = django_db_models.TextField()

    phone = django_db_models.TextField(null=True, blank=True)
    phone_digits = django_db_models.TextField(null=True, blank=True)
    address = django_db_models.TextField(null=True, blank=True)
    city = django_db_models.TextField(null=True, blank=True)
    state = django_db_models.TextField(null=True, blank=True)
    zipcode = django_db_models.TextField(null=True, blank=True)
    full_address = django_db_models.TextField(null=True, blank=True)
    lat = django_db_models.FloatField(null=True, blank=True)
    lng = django_db_models.FloatField(null=True, blank=True)
    company_id = django_db_models.TextField(null=True, blank=True)

    # Scrape metadata
    found_via = django_db_models.TextField(null=True, blank=True)
    distance_mi = django_db_models.FloatField(null=True, blank=True)
    raw = django_db_models.JSONField(null=True, blank=True)
    first_seen_at = django_db_models.DateTimeField(default=timezone.now)
    last_seen_at = django_db_models.DateTimeField(default=timezone.now)

    # Discovered contact details — none of this ships with the locator data
    website = django_db_models.TextField(null=True, blank=True)
    website_not_found = django_db_models.BooleanField(default=False, blank=True)
    website_live = django_db_models.BooleanField(null=True, blank=True)
    website_checked_at = django_db_models.DateTimeField(null=True, blank=True)
    email = django_db_models.EmailField(max_length=255, null=True, blank=True)
    emails = django_db_models.JSONField(default=list, blank=True)

    # AI qualification — same shape as Lead and RealTruckLead
    is_qualified = django_db_models.BooleanField(null=True, blank=True)
    business_typology = django_db_models.CharField(max_length=64, null=True, blank=True)
    confidence_score = django_db_models.IntegerField(null=True, blank=True)
    brands_mentioned = django_db_models.JSONField(default=list, blank=True)
    ai_reasoning = django_db_models.TextField(null=True, blank=True)
    ai_skip_reason = django_db_models.CharField(max_length=255, null=True, blank=True)
    ai_qualified_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "leer_leads"
        indexes = [
            django_db_models.Index(fields=["state"], name="leer_leads_state_idx"),
            django_db_models.Index(fields=["zipcode"], name="leer_leads_zipcode_idx"),
        ]

    def __str__(self):
        return f"{self.name} ({self.city}, {self.state})"


class InstantlyReply(django_db_models.Model):
    """
    One row per reply received in Instantly, plus what we pushed to FreshSales for it.

    The row is the whole idempotency story. ``instantly_email_id`` is Instantly's own UUID, so
    re-reading the overlap window on the next run cannot create a second row, and each
    ``freshsales_*_id`` is written the moment the vendor returns it -- a run killed between the
    contact upsert and the note resumes instead of creating the contact twice.

    There is no watermark table: the next run reads from ``max(instantly_created_at)`` minus an
    overlap (see ``instantly_freshsales_sync.watermark``). A half-committed run therefore heals
    itself on the next tick rather than leaving a stored cursor ahead of the rows it describes.

    ``lead_payload`` is Instantly's custom-variable bag for the lead, which is the same City /
    State / Zip / Tier / Typology / Locations we uploaded from ``scripts/export_instantly_list.py``.
    It is stored rather than re-fetched so the FreshSales push never depends on a second live call,
    and so what the CRM record was built from stays visible after the fact.
    """

    class Interest(django_db_models.IntegerChoices):
        """
        Instantly's own scale, used unchanged -- ``i_status`` on an email and
        ``lt_interest_status`` on a lead are the same numbers. Verified equal on every address in
        the live account, so the email's value is trusted on ingest and only refreshed later.
        """

        LOST = -3, "Lost"
        WRONG_PERSON = -2, "Wrong Person"
        NOT_INTERESTED = -1, "Not Interested"
        OUT_OF_OFFICE = 0, "Out of Office"
        INTERESTED = 1, "Interested"
        MEETING_BOOKED = 2, "Meeting Booked"
        MEETING_COMPLETED = 3, "Meeting Completed"
        CLOSED = 4, "Closed"

    # NO_SHOW is documented as -4 but is absent from IntegerChoices above because Instantly's own
    # docs disagree with themselves on it; POSITIVE_INTEREST below is what actually gates a deal,
    # and any unrecognised value is stored as-is and treated as non-positive.
    POSITIVE_INTEREST = (1, 2, 3, 4)

    instantly_email_id = django_db_models.TextField(unique=True)
    thread_id = django_db_models.TextField(null=True, blank=True)
    campaign_id = django_db_models.TextField(null=True, blank=True, db_index=True)
    campaign_name = django_db_models.TextField(null=True, blank=True)

    lead_email = django_db_models.EmailField(max_length=255, db_index=True)
    from_name = django_db_models.TextField(null=True, blank=True)  # from_address_json[0].name
    eaccount = django_db_models.TextField(null=True, blank=True)  # which of our mailboxes answered
    subject = django_db_models.TextField(null=True, blank=True)
    body_text = django_db_models.TextField(null=True, blank=True)

    email_timestamp = django_db_models.DateTimeField(null=True, blank=True, db_index=True)
    instantly_created_at = django_db_models.DateTimeField(null=True, blank=True, db_index=True)

    interest_status = django_db_models.IntegerField(
        choices=Interest.choices, null=True, blank=True
    )  # None = Instantly has not labelled the thread yet
    interest_checked_at = django_db_models.DateTimeField(null=True, blank=True)
    is_positive = django_db_models.BooleanField(default=False)
    # Instantly's documented is_auto_reply field is never actually returned, so this is derived
    # from interest_status == OUT_OF_OFFICE plus an "Out of office" subject. See
    # instantly_freshsales_sync.derive_is_auto_reply.
    is_auto_reply = django_db_models.BooleanField(default=False)
    lead_payload = django_db_models.JSONField(default=dict, blank=True)

    freshsales_account_id = django_db_models.TextField(null=True, blank=True)
    freshsales_contact_id = django_db_models.TextField(null=True, blank=True)
    freshsales_note_id = django_db_models.TextField(null=True, blank=True)
    freshsales_deal_id = django_db_models.TextField(null=True, blank=True)
    # Set once this reply has been posted as its own note onto a deal -- whether that deal was
    # just created for it, already open from an earlier reply, or created by hand in FreshSales.
    # Lets push_contacts (every reply) and create_deals (positive replies only) share one open-deal
    # note path without double-posting the same reply twice across the two passes.
    freshsales_deal_note_id = django_db_models.TextField(null=True, blank=True)
    contact_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    deal_created_at = django_db_models.DateTimeField(null=True, blank=True)

    # The AftermarketScout account auto-provisioned for this reply's company the moment its deal
    # is created (see instantly_freshsales_sync.provision_platform_account_for_reply) -- "Day 0:
    # create their account" from cf_next_step, automated rather than done by hand. Null means not
    # attempted yet, or the email already belonged to an existing platform account (a genuine
    # signup beat the rescue process to it -- see platform_crm_sync.is_platform_contact, checked
    # first so this never creates a duplicate Company for someone already on the platform).
    # No password column: the generated password is relayed once as a FreshSales deal note
    # (create_company_for_admin's own plaintext-once convention) and never stored a second place.
    platform_company_id = django_db_models.IntegerField(null=True, blank=True)
    platform_user_id = django_db_models.IntegerField(null=True, blank=True)
    platform_account_created_at = django_db_models.DateTimeField(null=True, blank=True)

    sync_attempts = django_db_models.IntegerField(default=0)
    last_error = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "instantly_reply"
        ordering = ["-email_timestamp"]
        indexes = [
            # The two queue scans: "needs a contact" and "needs an interest re-check".
            django_db_models.Index(fields=["contact_synced_at"], name="instantly_reply_synced_idx"),
            django_db_models.Index(fields=["is_positive", "deal_created_at"], name="instantly_reply_deal_idx"),
        ]

    def __str__(self):
        return "{} ({})".format(self.lead_email, self.get_interest_status_display() or "unlabelled")


class NotificationEmailLog(django_db_models.Model):
    """
    Audit log of transactional notification emails sent via Resend (e.g. the
    "first sync completed" email). One row per send attempt, success or failure.
    """

    email_type = django_db_models.PositiveSmallIntegerField()
    email_type_name = django_db_models.CharField(max_length=64)

    to_email = django_db_models.EmailField(max_length=255)
    from_email = django_db_models.EmailField(max_length=255)
    subject = django_db_models.CharField(max_length=255)

    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.SET_NULL,
        related_name="notification_email_logs",
        null=True,
        blank=True,
    )
    company_provider = django_db_models.ForeignKey(
        CompanyProviders,
        on_delete=django_db_models.SET_NULL,
        related_name="notification_email_logs",
        null=True,
        blank=True,
    )

    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)
    provider_message_id = django_db_models.CharField(max_length=255, null=True, blank=True)
    error_message = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "notification_email_log"


class InboundEmail(django_db_models.Model):
    """
    One received email (Resend ``email.received`` webhook event) addressed to a direct brand's inbound address.
    The webhook only records the event; a command fetches the message, checks it and stores the attachments.
    """

    STATUS_RECEIVED = "received"
    STATUS_PROCESSING = "processing"
    STATUS_FAILED = "failed"
    STATUS_FAILED_FINAL = "failed_final"
    STATUS_STORED = "stored"
    STATUS_IGNORED_UNKNOWN_SENDER = "ignored_unknown_sender"
    STATUS_IGNORED_AUTH_FAILED = "ignored_auth_failed"
    STATUS_IGNORED_NO_SPREADSHEET = "ignored_no_spreadsheet"
    STATUS_IGNORED_REJECTED_ATTACHMENT = "ignored_rejected_attachment"
    STATUS_IGNORED_WRONG_RECIPIENT = "ignored_wrong_recipient"
    FINAL_STATUSES = (
        STATUS_STORED,
        STATUS_FAILED_FINAL,
        STATUS_IGNORED_UNKNOWN_SENDER,
        STATUS_IGNORED_AUTH_FAILED,
        STATUS_IGNORED_NO_SPREADSHEET,
        STATUS_IGNORED_REJECTED_ATTACHMENT,
        STATUS_IGNORED_WRONG_RECIPIENT,
    )

    event_id = django_db_models.CharField(max_length=255, unique=True)
    email_id = django_db_models.CharField(max_length=255, blank=True, default="")
    from_email = django_db_models.CharField(max_length=255, blank=True, default="")
    to_emails = django_db_models.JSONField(default=list, blank=True)
    subject = django_db_models.CharField(max_length=998, blank=True, default="")
    direct_brand = django_db_models.ForeignKey(
        DirectBrand,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="inbound_emails",
    )
    status = django_db_models.CharField(max_length=32, default=STATUS_RECEIVED)
    attempts = django_db_models.IntegerField(default=0)
    next_attempt_at = django_db_models.DateTimeField(null=True, blank=True)
    processing_started_at = django_db_models.DateTimeField(null=True, blank=True)
    # One dict per attachment: name, size, verdict, stored path.
    attachments = django_db_models.JSONField(default=list, blank=True)
    error = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "inbound_emails"
        indexes = [django_db_models.Index(fields=["status", "next_attempt_at"], name="inbound_status_next_idx")]


class PurchaseOrderGroup(django_db_models.Model):
    """
    Groups sibling PurchaseOrders created from one cross-distributor checkout (a shop's
    cart can span several distributors, each becoming its own PurchaseOrder). Purely
    organisational — distributors never see this, only the internal "review & quote"
    and PO-history screens do.
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="purchase_order_groups"
    )
    created_by = django_db_models.ForeignKey(
        UserProfile,
        on_delete=django_db_models.SET_NULL,
        related_name="po_groups_created",
        null=True,
        blank=True,
    )
    reference = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "purchase_order_groups"


class PurchaseOrder(django_db_models.Model):
    """
    A distributor-agnostic internal purchase order. See src.enums.PurchaseOrderStatus.

    A DRAFT/QUOTED row doubles as the per-distributor "Add to PO" cart: requesting a quote
    does not turn a cart into a real order by itself, it only attaches quote data to the same
    row (see src.api.services.purchase_orders._cart_queryset) — it still shows up in the cart,
    is still fully editable (editing reverts it back to DRAFT since the quote no longer
    matches), and is still invisible to order history. Only submit_order() moves a PO out of
    cart territory for good. At most one open cart (DRAFT or QUOTED) may exist per
    (company, company_provider) at a time (enforced below); "Add to PO" always finds-or-creates
    this row rather than ever risking a second concurrent draft.
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="purchase_orders")
    company_provider = django_db_models.ForeignKey(
        CompanyProviders, on_delete=django_db_models.PROTECT, related_name="purchase_orders"
    )
    # Which of company_provider's order accounts this PO is placed through — see
    # CompanyProviderOrderAccount's docstring. Null resolves to that connection's is_default
    # account at order/quote time (see src.integrations.credentials.get_order_credentials),
    # which is what every PO means today for the overwhelming majority of connections (a single
    # account, always the default); only set explicitly when a company has configured more than
    # one named account and chose a non-default one at add-to-cart time (see
    # purchase_orders_services.add_cart_item). Decided once, at cart-creation time, and never
    # re-resolved implicitly afterward — requote/submit must keep using whatever account the
    # cart was actually built against.
    order_account = django_db_models.ForeignKey(
        CompanyProviderOrderAccount,
        on_delete=django_db_models.PROTECT,
        related_name="purchase_orders",
        null=True,
        blank=True,
    )
    # The space this PO belongs to (see Space); save() fills the company's main space when unset.
    space = django_db_models.ForeignKey("Space", on_delete=django_db_models.PROTECT, related_name="purchase_orders")
    # The space's prefix, taken on every submit attempt and frozen once submitted; null for the main
    # space, every PO that existed before spaces and every unflagged company (see resolve_po_number).
    po_prefix = django_db_models.CharField(max_length=16, null=True, blank=True)
    group = django_db_models.ForeignKey(
        PurchaseOrderGroup,
        on_delete=django_db_models.SET_NULL,
        related_name="purchase_orders",
        null=True,
        blank=True,
    )

    # Our own PO number, sent to distributors that accept one (Meyer's CustPO,
    # Keystone's PONumber, Turn 14's po_number). Assigned when the cart is reviewed/quoted,
    # not when the draft is first created.
    po_number = django_db_models.CharField(max_length=64, unique=True, null=True, blank=True)

    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    source = django_db_models.PositiveSmallIntegerField()
    source_name = django_db_models.CharField(max_length=32)
    # Free-text external reference for non-staff sources (e.g. a future SMS repair-order id).
    source_reference = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_by = django_db_models.ForeignKey(
        UserProfile,
        on_delete=django_db_models.SET_NULL,
        related_name="purchase_orders_created",
        null=True,
        blank=True,
    )

    # Ship-to snapshot. Company has no address/ship-to model today, so this is captured
    # directly on the PO rather than inherited. Null while still a DRAFT cart.
    ship_to_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_attention = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_address1 = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_address2 = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_city = django_db_models.CharField(max_length=128, null=True, blank=True)
    ship_to_state = django_db_models.CharField(max_length=64, null=True, blank=True)
    ship_to_postal_code = django_db_models.CharField(max_length=32, null=True, blank=True)
    ship_to_country = django_db_models.CharField(max_length=64, null=True, blank=True)
    ship_to_phone = django_db_models.CharField(max_length=32, null=True, blank=True)
    # Set from the FE's review-cart request ({"ship_to": {..., "ship_to_my_shop": true}}).
    # Distinguishes "ship to the shop's own address" from "drop-ship to an end customer" —
    # passed straight through to Turn14 as recipient.is_shop_address (see turn_14.py's
    # _build_recipient). Defaults False (drop-ship) to match the field's prior hardcoded value
    # before this flag existed, so an FE that doesn't send it yet sees no behavior change.
    ship_to_is_shop_address = django_db_models.BooleanField(default=False)
    # Which answer from POST /api/address/validate/ the user chose to proceed with -- see
    # src.enums.AddressValidationStatus. NULL is not a fourth status: it means validation
    # never ran for this PO (ship-to came from a saved location or "ship to my shop", or the
    # request came from a client that predates the validation step), which is deliberately
    # distinguishable from UNVERIFIED ("we asked the provider and it could not confirm it").
    # Recorded rather than enforced -- a user is always allowed through -- so that a delivery
    # dispute can be traced back to what we knew about the address at quote time.
    ship_to_validation_status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    ship_method = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Quote snapshot from the distributor adapter's get_shipping_quote(), before submit.
    quote_raw_response = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    quoted_at = django_db_models.DateTimeField(null=True, blank=True)

    # Normalized (distributor-agnostic), PO-level breakdown of the last quote's shipments —
    # one entry per distinct (warehouse, status) group, built once here rather than duplicated
    # inside every line item's own shipments (see PurchaseOrderLineItem.shipments, which now
    # only holds a lightweight {shipment_id, quantity_confirmed, quantity_backordered}
    # reference into this list):
    # [{id, warehouse_code, warehouse_name, status,
    #   items: [{line_item_id, provider_external_id, quantity, unit_price, line_total}],
    #   ship_options: [{id, code, name, verbose_eta, days_in_transit, cost, estimated_delivery_date}],
    #   selected_ship_option_id}].
    # `status` is one of "in_stock"/"backordered"/"not_orderable"/"transfer" — see
    # purchase_order_jobs._shipment_status. Distinguishes Keystone's four ShipFlag outcomes
    # (only two of which — in_stock/backordered — Turn14 can ever report) instead of collapsing
    # "not orderable" and "transfer" into a bare in-stock-or-not boolean.
    # `ship_options[].id` is the distributor's own per-option identifier (base.ShipOption.
    # quote_option_id) — what submit_order actually sends to select that option, not
    # service_level_code (which can recur across shipments/quotes). `selected_ship_option_id`
    # defaults at quote time (match po.ship_method's code if set, else cheapest) and can be
    # overridden per shipment via POST .../shipments/select/ before submitting.
    shipments = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    subtotal = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    estimated_shipping = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    # Distributor's own quoted grand total (gross, before any shipping method is selected) —
    # display-only, informational comparison against our own `total` above, which stays
    # authoritative for billing (see base.ShippingQuoteResult.distributor_total).
    distributor_quoted_total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    # Order-level fees from the last quote that aren't tied to any specific line item (e.g.
    # Turn14's dropship fee): [{fee_type, description, amount}]. Display-only, same reasoning
    # as distributor_quoted_total — not folded into subtotal/estimated_shipping/total.
    fees = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    error_message = django_db_models.TextField(null=True, blank=True)
    notes = django_db_models.TextField(null=True, blank=True)
    # Customer-supplied PO name/reference, optionally set at submit time (POST .../submit/
    # body: {po_name}) — sent to the distributor as ITS po_number field instead of our own
    # po_number below, when set. po_number itself is never overridden: it's unique and is what
    # every adapter uses as the lookup key for post-submit status-check/cancel (Premier and
    # Keystone especially, which have no other order identifier) — swapping it out post-hoc
    # would break those lookups. See base.resolve_po_number — every adapter reads this.
    po_name = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)
    submitted_at = django_db_models.DateTimeField(null=True, blank=True)
    # Last time refresh_confirmed_purchase_orders (a distinct, lighter-weight cadence than the
    # general STATUS_CHECK job) actually polled the distributor for this PO's raw order data.
    # Drives that command's "check often right after submission, then once a day" rule — see
    # its own module docstring for the exact policy.
    distributor_status_checked_at = django_db_models.DateTimeField(null=True, blank=True)

    # Order tracking (see src.domain.tracking_state). Every column is nullable with no default so code from before
    # the feature can still insert rows. Rollup of the order's delivery state, recomputed on every tracking write;
    # null = unknown (never processed). has_backorder null reads as False, tracking_summary null as empty.
    tracking_state = django_db_models.CharField(max_length=24, null=True, blank=True)
    has_backorder = django_db_models.BooleanField(null=True, blank=True)
    tracking_eta = django_db_models.DateField(null=True, blank=True)
    tracking_delivered_at = django_db_models.DateTimeField(null=True, blank=True)
    tracking_summary = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    tracking_updated_at = django_db_models.DateTimeField(null=True, blank=True)
    # Polling control for refresh_confirmed_purchase_orders: resolved = stop asking the distributor; next_check/
    # failure_count implement the failure backoff.
    tracking_resolved_at = django_db_models.DateTimeField(null=True, blank=True)
    tracking_next_check_at = django_db_models.DateTimeField(null=True, blank=True)
    tracking_failure_count = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    # Set by correct_purchase_order_status: the sync stops moving this PO's status (it still records events,
    # packages and lines). fulfilled_at is set by the update that reaches FULFILLED (14-day delivered-signal rule).
    status_corrected_at = django_db_models.DateTimeField(null=True, blank=True)
    fulfilled_at = django_db_models.DateTimeField(null=True, blank=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "purchase_orders"
        indexes = [
            django_db_models.Index(fields=["company", "status"], name="po_company_status_idx"),
            django_db_models.Index(fields=["company", "tracking_state"], name="po_company_tracking_state_idx"),
            django_db_models.Index(fields=["company_provider", "status"], name="po_company_provider_status_idx"),
        ]
        constraints = [
            # At most one open cart (DRAFT=1 or QUOTED=2, see src.enums.PurchaseOrderStatus)
            # per distributor connection *and order account* at a time — "Add to PO" always
            # finds-or-creates this row. A quote-failed cart (status=FAILED) isn't covered here
            # since that requires a subquery a partial index can't express; the application layer
            # (_get_or_create_draft) is responsible for finding and reusing that row too.
            #
            # Split into two constraints (rather than one over
            # ["company", "company_provider", "order_account"]) because Postgres treats every
            # NULL as distinct from every other NULL in a unique index — a single constraint
            # including the nullable order_account column would let two open drafts for the
            # *default* account (order_account=None, still the overwhelming majority of
            # connections) coexist silently, which is exactly the bug this constraint exists to
            # prevent. The two conditions partition every PO into exactly one of them.
            # Per space as well: two spaces of one company may each have an open cart on the same
            # connection and account (a company with one space is unchanged).
            django_db_models.UniqueConstraint(
                fields=["company", "space", "company_provider"],
                condition=django_db_models.Q(status__in=[1, 2], order_account__isnull=True),
                name="po_one_open_draft_per_space_company_provider",
            ),
            django_db_models.UniqueConstraint(
                fields=["company", "space", "company_provider", "order_account"],
                condition=django_db_models.Q(status__in=[1, 2], order_account__isnull=False),
                name="po_one_open_draft_per_space_company_provider_order_account",
            ),
        ]


class PurchaseOrderLineItem(django_db_models.Model):
    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, related_name="line_items"
    )
    provider_part = django_db_models.ForeignKey(
        ProviderPart, on_delete=django_db_models.PROTECT, related_name="po_line_items"
    )
    # Set only when this line was created by expanding a kit ProviderPart into its components
    # (see purchase_orders_services.add_cart_item / ProviderPartKitComponent) -- the kit itself
    # is never added as its own line item, so this is purely traceability: lets the cart UI
    # group/label "these N lines came from kit X" instead of showing unrelated-looking parts.
    kit_source_provider_part = django_db_models.ForeignKey(
        ProviderPart,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="expanded_kit_line_items",
    )

    quantity = django_db_models.PositiveIntegerField()

    # Frozen at add-to-cart time from ProviderPartCompanyPricing, since that changes over time.
    unit_cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    line_total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    # Distributor-side per-line detail, filled in after quote/submit. A single line item can be
    # fulfilled from more than one distributor shipment/warehouse at quote time (e.g. Turn14
    # splitting a qty=4 request into 1@warehouse-59 + 2@warehouse-02 + 1 backordered@warehouse-01)
    # — these fields are the AGGREGATE across every shipment (summed confirmed/backordered/
    # not_orderable, earliest ESD, warehouse_code only when there's exactly one shipment). The
    # per-shipment breakdown itself lives in ``shipments`` below; these aggregates exist so
    # callers that don't care about the split (e.g. a simple "x of y available" badge) don't
    # have to compute it.
    distributor_line_status_code = django_db_models.CharField(max_length=64, null=True, blank=True)
    distributor_line_status_message = django_db_models.TextField(null=True, blank=True)
    quantity_confirmed = django_db_models.PositiveIntegerField(null=True, blank=True)
    # Genuinely backordered — will still ship (and be billed) once the distributor restocks;
    # distinct from quantity_not_orderable below. Only ever set from shipment-splits whose
    # purchase_order_jobs._shipment_status() is "backordered" (Keystone ShipFlag B, Turn14
    # out_of_stock) — "not_orderable"/"transfer" splits are excluded and counted separately, so
    # this field can't silently mix "will ship later" with "will never ship" the way it used to.
    quantity_backordered = django_db_models.PositiveIntegerField(null=True, blank=True)
    # Cancelled outright — Keystone ShipFlag X ("not orderable"), never ships and is never
    # billed (see keystone.py/_billable_quantity). Previously lumped into quantity_backordered,
    # which made a fully-cancelled quantity look like it would eventually arrive.
    quantity_not_orderable = django_db_models.PositiveIntegerField(null=True, blank=True)
    manufacturer_esd = django_db_models.DateField(null=True, blank=True)
    warehouse_code = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Lightweight references into PurchaseOrder.shipments (the full, deduplicated shipment
    # records — items + priced ship_options — now live there once, not copied per line item):
    # [{shipment_id, status, quantity_confirmed, quantity_backordered, manufacturer_esd}].
    # ``status`` is copied in from that same PurchaseOrder.shipments entry (rather than making
    # the FE cross-reference by shipment_id) so a given split's quantity_backordered can be read
    # correctly on its own — it means "cancelled, will never ship" when status is
    # "not_orderable", vs. "will ship once restocked" when status is "backordered". Almost
    # always a single-entry list; more than one entry means the distributor is fulfilling this
    # line from multiple shipments — see the aggregate fields above for the common case.
    shipments = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # Distributor-applied discounts on this line from the last quote (e.g. Turn14's per-item
    # pricing promos): [{description, amount}]. Already netted into the distributor's own price
    # in quote_raw_response; subtracted from distributor_line_total below to produce
    # distributor_net_line_total, which IS what feeds po.subtotal (see
    # purchase_order_jobs.compute_totals) — never fed back into unit_cost/line_total
    # themselves, which stay our frozen catalog price regardless. Empty/null for distributors
    # that don't have this concept.
    promotions = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # Distributor's own quoted pricing for this item from the last quote (gross, before
    # promotions). distributor_line_total is the sum of every shipment-split's line total for
    # this item; distributor_net_line_total is that total minus the promotions above — THIS is
    # the authoritative price fed into po.subtotal once a quote has returned one (see
    # purchase_order_jobs.compute_totals/effective_line_total), since a quote is exactly the
    # distributor telling us what they will actually charge. Falling back to unit_cost/line_total
    # (our frozen catalog price, left untouched by these fields) only happens for distributors
    # whose adapter doesn't return per-item pricing at quote time yet.
    distributor_unit_price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    distributor_line_total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    distributor_net_line_total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    # Whether the distributor flagged this item as subject to a California Prop 65 warning on
    # the last quote (e.g. Turn14's top-level "prop_65" array) — display-only.
    is_prop_65 = django_db_models.BooleanField(default=False)

    # Which distributor-side order slice this line ended up on. Nullable because a PO can
    # fan out across several distributor orders (Meyer's Orders array, Keystone/Turn14
    # multi-warehouse) — set once submit_order() resolves it.
    distributor_order = django_db_models.ForeignKey(
        "PurchaseOrderDistributorOrder",
        on_delete=django_db_models.SET_NULL,
        related_name="line_items",
        null=True,
        blank=True,
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "purchase_order_line_items"
        unique_together = [["purchase_order", "provider_part"]]
        indexes = [
            django_db_models.Index(fields=["purchase_order"], name="po_line_items_po_idx"),
        ]


class PurchaseOrderDistributorOrder(django_db_models.Model):
    """
    One distributor-side order/shipment slice for a PurchaseOrder. A single PurchaseOrder
    can map to several of these (Meyer's Orders array of genuinely separate order numbers;
    Keystone/Turn14's multi-warehouse fan-out within one order).
    """

    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, related_name="distributor_orders"
    )

    distributor_order_number = django_db_models.CharField(max_length=128)
    warehouse_code = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Captured up front at submit time from the distributor's raw response (see
    # turn_14.extract_po_reference) so later refreshes (confirmed_purchase_order_sync) don't
    # need to re-derive it from a raw_response shape that can change between distributor
    # endpoints.
    po_number = django_db_models.CharField(max_length=128, null=True, blank=True)

    # The distributor's own Turn14-internal order id (attributes.order_number from the
    # orders/po/{ref} lookup, e.g. "16958747") -- a different, unrelated numbering from both
    # distributor_order_number (our website_order_number match key) and po_number. Only
    # populated once a refresh (confirmed_purchase_order_sync) has actually looked this order up.
    distributor_internal_order_number = django_db_models.CharField(max_length=128, null=True, blank=True)

    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)

    # The distributor's own raw order status (see src.enums.DistributorOrderRawStatus) --
    # distinct from status/status_name above, which is our internal fulfillment lifecycle. Only
    # populated once a refresh has looked this order up; currently only Turn14 is translated.
    distributor_order_status = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    distributor_order_status_name = django_db_models.CharField(max_length=16, null=True, blank=True)

    tracking_numbers = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)
    carrier = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Populated only where the distributor's status/tracking response actually says so (see
    # base.DistributorOrderStatus) — null for distributors/status-checks that don't carry this.
    ship_date = django_db_models.DateField(null=True, blank=True)
    estimated_delivery_date = django_db_models.DateField(null=True, blank=True)
    delivery_status = django_db_models.CharField(max_length=32, null=True, blank=True)

    raw_response = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # A human-readable, one-row-per-line-item distillation of raw_response's full transaction
    # history (see keystone.decode_and_merge_order_history) -- e.g. Keystone's GetOrderHistory
    # returns one row per (line item, status transition) pair, so a 2-line PO that's reached
    # INVOICE has 10 raw rows; this collapses each line item's rows down to a single merged
    # entry carrying its current status/timestamp plus every other field's most recent non-null
    # value across all of that line item's stages (e.g. tracking_number, only ever populated on
    # the PACKAGE-stage row, still shows up here even though the final/INVOICE-stage row is what
    # supplies status/invoice_number). Only populated once a refresh has looked this order up;
    # currently only Keystone is decoded this way.
    processed_order = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # Order tracking (nullable, no default). The latest full set of fulfilment lines the distributor reported
    # ([{part_key, part_number, quantity, quantity_shipped, quantity_backordered, quantity_cancelled,
    # estimated_ship_date, status, matched}]); a fetch with no lines never replaces it.
    fulfillment_lines = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    estimated_ship_date = django_db_models.DateField(null=True, blank=True)
    delivered_at = django_db_models.DateTimeField(null=True, blank=True)
    # Turn 14: when the one-time GET /v1/orders/{id} lookup of an invoice-only order ran.
    detail_fetched_at = django_db_models.DateTimeField(null=True, blank=True)
    invoiced_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "purchase_order_distributor_orders"
        unique_together = [["purchase_order", "distributor_order_number"]]


class PurchaseOrderInvoice(django_db_models.Model):
    """
    A distributor-issued invoice for (part of) a PurchaseOrder — created once items actually
    ship, not at order-placement time (see base.DistributorInvoice), so a single PO commonly
    accumulates more than one of these over its lifetime (e.g. an immediate shipment plus a
    later backorder release — confirmed against Turn14's own invoice dashboard, which lists
    multiple invoice numbers under the same P.O. #). Fetched during the same status-check job
    that already polls order status (see purchase_order_jobs._run_status_check), for
    distributors where supports_invoices() is True.
    """

    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, related_name="invoices"
    )

    invoice_number = django_db_models.CharField(max_length=128)
    invoice_date = django_db_models.DateField(null=True, blank=True)
    # The distributor's own order id this invoice was billed against (Turn14's relationships[].
    # order.order_id) — informational only, not a FK to PurchaseOrderDistributorOrder: nothing
    # here depends on that row already existing, or on ids lining up cleanly across the two.
    distributor_order_number = django_db_models.CharField(max_length=128, null=True, blank=True)
    website_order_number = django_db_models.CharField(max_length=128, null=True, blank=True)

    total_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    freight = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    discount_amount = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    paid_amount = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    amount_due = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    # [{ship_method, tracking_number}] — one entry per package; an invoice commonly ships as
    # more than one package/tracking number.
    tracking = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)
    # [{part_number, description, quantity, unit_price, total_price, warehouse_code}] — see
    # base.InvoiceLineItem. Empty for adapters whose invoice data is header-only (Keystone's
    # synthesized invoice) rather than itemized.
    line_items = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)
    comments = django_db_models.TextField(null=True, blank=True)

    raw_response = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "purchase_order_invoices"
        unique_together = [["purchase_order", "invoice_number"]]


class OrderPackage(django_db_models.Model):
    """
    One box of an order (app-placed PurchaseOrder or ExternalPurchaseOrder), keyed by tracking number, or
    `truck:<distributor order number>` for a distributor truck delivery that has none. Carrier is normalized by
    src.domain.carriers; carrier_raw keeps the distributor's own spelling. Exactly one of purchase_order /
    external_purchase_order is set. See docs/plans/order-tracking.md (Data model).
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="order_packages")
    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="packages"
    )
    external_purchase_order = django_db_models.ForeignKey(
        "ExternalPurchaseOrder", on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="packages"
    )
    distributor_order = django_db_models.ForeignKey(
        PurchaseOrderDistributorOrder,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="packages",
    )

    package_key = django_db_models.CharField(max_length=128)
    tracking_number = django_db_models.CharField(max_length=64, null=True, blank=True)
    carrier_code = django_db_models.CharField(max_length=24)
    carrier_raw = django_db_models.CharField(max_length=128, null=True, blank=True)
    service = django_db_models.CharField(max_length=64, null=True, blank=True)
    ship_date = django_db_models.DateField(null=True, blank=True)
    # [{part_number, quantity}] where the distributor says what is in the box.
    items = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)
    # The distributor's own word for this box (internal; never shown) and when it said delivered.
    distributor_status = django_db_models.CharField(max_length=64, null=True, blank=True)
    distributor_delivered_at = django_db_models.DateTimeField(null=True, blank=True)

    # Live carrier tracking (UPS / FedEx; src.integrations.services.carrier_tracking). All nullable. carrier_status is
    # label_created | in_transit | out_for_delivery | delivered | exception | not_found. carrier_tracking_raw keeps the
    # latest trimmed response only (no secrets, no addresses); carrier_raw above is the distributor's own spelling.
    # carrier_stopped_reason is delivered | expired | not_found | invalid | not_in_plan.
    carrier_tracking_provider = django_db_models.CharField(max_length=24, null=True, blank=True)
    carrier_status = django_db_models.CharField(max_length=24, null=True, blank=True)
    carrier_status_detail = django_db_models.CharField(max_length=255, null=True, blank=True)
    carrier_eta = django_db_models.DateField(null=True, blank=True)
    carrier_delivered_at = django_db_models.DateTimeField(null=True, blank=True)
    carrier_last_event = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    carrier_checked_at = django_db_models.DateTimeField(null=True, blank=True)
    # Set when a carrier answer changed the box and cleared once the order's rollup was recomputed; a value left over
    # means the recompute did not complete and the next poller run retries it.
    carrier_changed_at = django_db_models.DateTimeField(null=True, blank=True)
    carrier_next_check_at = django_db_models.DateTimeField(null=True, blank=True)
    carrier_not_found_count = django_db_models.SmallIntegerField(null=True, blank=True)
    carrier_stopped_at = django_db_models.DateTimeField(null=True, blank=True)
    carrier_stopped_reason = django_db_models.CharField(max_length=32, null=True, blank=True)
    carrier_tracking_raw = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "order_packages"
        indexes = [
            django_db_models.Index(fields=["carrier_code", "tracking_number"], name="order_pkg_carrier_number_idx"),
            django_db_models.Index(
                fields=["carrier_next_check_at"],
                condition=django_db_models.Q(carrier_stopped_at__isnull=True),
                name="order_pkg_carrier_due_idx",
            ),
        ]
        constraints = [
            django_db_models.CheckConstraint(
                check=(
                    django_db_models.Q(purchase_order__isnull=False, external_purchase_order__isnull=True)
                    | django_db_models.Q(purchase_order__isnull=True, external_purchase_order__isnull=False)
                ),
                name="order_pkg_exactly_one_order",
            ),
            django_db_models.UniqueConstraint(
                fields=["purchase_order", "package_key"],
                condition=django_db_models.Q(purchase_order__isnull=False),
                name="order_pkg_po_key_uniq",
            ),
            django_db_models.UniqueConstraint(
                fields=["external_purchase_order", "package_key"],
                condition=django_db_models.Q(external_purchase_order__isnull=False),
                name="order_pkg_ext_po_key_uniq",
            ),
        ]


class OrderEvent(django_db_models.Model):
    """
    One thing that happened on an order, for the timeline (src.enums.OrderEventKind). occurred_at is the time the
    distributor or carrier reported (time_basis utc | local | date) or, when none was reported, the first time we saw
    the fact (seen=True, seen_at). sort_at (naive UTC) orders the timeline. dedup_key makes writes idempotent: it
    leaves the time out for `seen` events so they never repeat. Exactly one of purchase_order /
    external_purchase_order is set.
    """

    company = django_db_models.ForeignKey(Company, on_delete=django_db_models.CASCADE, related_name="order_events")
    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="events"
    )
    external_purchase_order = django_db_models.ForeignKey(
        "ExternalPurchaseOrder", on_delete=django_db_models.CASCADE, null=True, blank=True, related_name="events"
    )
    distributor_order = django_db_models.ForeignKey(
        PurchaseOrderDistributorOrder,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="events",
    )
    package = django_db_models.ForeignKey(
        OrderPackage, on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="events"
    )

    kind = django_db_models.PositiveSmallIntegerField()
    kind_name = django_db_models.CharField(max_length=32)
    # src.enums.OrderEventSource; source_name is the distributor or carrier name shown next to the event.
    source = django_db_models.PositiveSmallIntegerField()
    source_name = django_db_models.CharField(max_length=128, null=True, blank=True)
    label = django_db_models.CharField(max_length=64)
    detail = django_db_models.TextField(null=True, blank=True)

    occurred_at = django_db_models.DateTimeField()
    time_basis = django_db_models.CharField(max_length=8)
    sort_at = django_db_models.DateTimeField()
    seen = django_db_models.BooleanField(default=False)
    seen_at = django_db_models.DateTimeField(null=True, blank=True)

    dedup_key = django_db_models.CharField(max_length=255)
    data = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "order_events"
        indexes = [
            django_db_models.Index(fields=["purchase_order", "sort_at"], name="order_event_po_sort_idx"),
            django_db_models.Index(fields=["external_purchase_order", "sort_at"], name="order_event_ext_po_sort_idx"),
        ]
        constraints = [
            django_db_models.CheckConstraint(
                check=(
                    django_db_models.Q(purchase_order__isnull=False, external_purchase_order__isnull=True)
                    | django_db_models.Q(purchase_order__isnull=True, external_purchase_order__isnull=False)
                ),
                name="order_event_exactly_one_order",
            ),
            django_db_models.UniqueConstraint(
                fields=["purchase_order", "dedup_key"],
                condition=django_db_models.Q(purchase_order__isnull=False),
                name="order_event_po_dedup_uniq",
            ),
            django_db_models.UniqueConstraint(
                fields=["external_purchase_order", "dedup_key"],
                condition=django_db_models.Q(external_purchase_order__isnull=False),
                name="order_event_ext_po_dedup_uniq",
            ),
        ]


class PurchaseOrderSubmissionAttempt(django_db_models.Model):
    """
    Audit log of every quote/submit/status-check/cancel call made to a distributor's order
    API for a PurchaseOrder — one row per attempt (success or failure), not a mutable field,
    since submission is retried and each attempt's raw payload matters for diagnosing
    distributor rejections. Mirrors NotificationEmailLog's one-row-per-event style.
    """

    purchase_order = django_db_models.ForeignKey(
        PurchaseOrder, on_delete=django_db_models.CASCADE, related_name="submission_attempts"
    )
    operation = django_db_models.PositiveSmallIntegerField()
    operation_name = django_db_models.CharField(max_length=32)
    success = django_db_models.BooleanField()

    # Credentials must be redacted before storing here.
    request_payload = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    response_payload = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    error_message = django_db_models.TextField(null=True, blank=True)
    duration_ms = django_db_models.IntegerField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "purchase_order_submission_attempts"


class PurchaseOrderJob(django_db_models.Model):
    """
    Queue row processed by a cron management command, same shape as
    IntegrationPricingSyncJob but scoped to a single PurchaseOrder + operation
    (see src.enums.PurchaseOrderOperation). Submission is bounded by attempt_count/
    max_attempts since distributor order APIs can rate-limit (e.g. Meyer's "try again in
    15 minutes" response) and must never be retried unboundedly.
    """

    purchase_order = django_db_models.ForeignKey(PurchaseOrder, on_delete=django_db_models.CASCADE, related_name="jobs")
    operation = django_db_models.PositiveSmallIntegerField()
    operation_name = django_db_models.CharField(max_length=32)

    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)
    message = django_db_models.TextField(null=True, blank=True)
    error_message = django_db_models.TextField(null=True, blank=True)

    attempt_count = django_db_models.PositiveSmallIntegerField(default=0)
    max_attempts = django_db_models.PositiveSmallIntegerField(default=3)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)
    started_at = django_db_models.DateTimeField(null=True, blank=True)
    completed_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "purchase_order_jobs"
        ordering = ["id"]


class ExternalPurchaseOrder(django_db_models.Model):
    """
    A distributor-side order WE did not place through this app (phone order, or placed directly
    on the distributor's own website/portal) -- discovered by polling that distributor's own
    order-history API (see src.integrations.services.external_order_sync) and already confirmed,
    at ingest time, not to match anything in purchase_orders/purchase_order_distributor_orders
    (see external_order_sync._is_ours). Deliberately NOT a PurchaseOrder row -- see the Data
    model section of docs/tasks/external-orders/research-be.md for why: PurchaseOrder's id space
    is a write target for cancel/requote/discard/submit, its line items require a resolvable
    ProviderPart, and its CONFIRMED-status sweep (confirmed_purchase_order_sync) would otherwise
    try to status-check an order with no po_number/po_name to look it up by.

    Read-only as far as this app is concerned: there is no submit/cancel/requote action on this
    model at all, by design (see the task's absolute constraint against ever writing to a
    distributor's order API for this feature).
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="external_purchase_orders"
    )
    # Null only for an order found in the company's mailbox (source "email"): no connection reported it.
    company_provider = django_db_models.ForeignKey(
        CompanyProviders,
        on_delete=django_db_models.CASCADE,
        null=True,
        blank=True,
        related_name="external_purchase_orders",
    )
    # Which order account's credentials actually discovered this order -- required (unlike
    # PurchaseOrder.order_account, which is nullable because it defaults to "whichever account
    # is is_default"): every poll is explicitly scoped to one CompanyProviderOrderAccount
    # (Keystone's 3 accounts included), so there is no "default" to fall back to here.
    # Null for an email order.
    order_account = django_db_models.ForeignKey(
        CompanyProviderOrderAccount,
        on_delete=django_db_models.CASCADE,
        null=True,
        blank=True,
        related_name="external_purchase_orders",
    )

    # Order emails (src.api.services.order_emails). source is "email" for an order found only in the company's mailbox
    # (no connection, no account); null means a distributor's order-history API reported it (every row before this).
    # supplier_name is the supplier as its emails name it, supplier_key the sender domain that groups its orders, and
    # email_refs the normalized order, PO and invoice numbers that link later emails to this order.
    SOURCE_EMAIL = "email"
    source = django_db_models.CharField(max_length=8, null=True, blank=True)
    supplier_name = django_db_models.CharField(max_length=128, null=True, blank=True)
    supplier_key = django_db_models.CharField(max_length=128, null=True, blank=True)
    email_refs = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # The distributor's own order/sales-order number, normalized per-distributor (see
    # external_order_sync._normalize_order_number -- e.g. Premier's "SO-0009629695" has its
    # "SO-" prefix stripped before being stored here, to match the bare-digits format
    # PurchaseOrderDistributorOrder.distributor_order_number already stores for OUR Premier
    # orders -- confirmed live, see contract.md's "Premier prefix mismatch is real").
    distributor_order_number = django_db_models.CharField(max_length=128)
    # The customer-PO-like value the distributor echoes back, when it has one (Keystone's
    # EKORD#, Turn14's purchase_order_number, Premier's customerPurchaseOrderNumber) -- NOT
    # necessarily one of our own po_number/po_name values; a phone order's PO field is whatever
    # the distributor's own order-entry rep typed in, if anything. Null when the distributor has
    # no such field, it was left blank on their side, or (Meyer) the listing endpoint used to
    # discover this order doesn't carry one at all (see history_readers/meyer.py).
    customer_po_number = django_db_models.CharField(max_length=128, null=True, blank=True)

    # Why ingestion decided this row is genuinely external, for debugging a dedup false
    # positive/negative after the fact -- see src.enums.ExternalOrderOriginSignal.
    origin_signal = django_db_models.PositiveSmallIntegerField()
    origin_signal_name = django_db_models.CharField(max_length=32)

    # Distributor's own raw order status text, verbatim (e.g. Turn14's "Open"/"Closed", Meyer's
    # "Open"/"Invoiced") -- deliberately NOT translated through our own PurchaseOrderStatus
    # vocabulary, since we don't control this order's lifecycle and have no business implying
    # we do.
    distributor_status = django_db_models.CharField(max_length=64, null=True, blank=True)
    # The distributor's own order/doc date (Meyer's DocDate, Turn14's date, ...) -- no time
    # component on any of the four distributors' fields for this, hence DateField not
    # DateTimeField.
    order_date = django_db_models.DateField(null=True, blank=True)

    # Ship-to, same column shape as PurchaseOrder.ship_to_* (not reusing that model -- this one
    # has no group/cart semantics to inherit). Populated only as far as the discovering call
    # actually returns it -- Turn14's bulk get_orders gives one opaque pre-formatted address
    # string, not structured fields (see history_readers/turn_14.py and the contract's Gotchas),
    # so ship_to_address1 alone is sometimes all that's populated.
    ship_to_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_address1 = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_address2 = django_db_models.CharField(max_length=255, null=True, blank=True)
    ship_to_city = django_db_models.CharField(max_length=128, null=True, blank=True)
    ship_to_state = django_db_models.CharField(max_length=64, null=True, blank=True)
    ship_to_postal_code = django_db_models.CharField(max_length=32, null=True, blank=True)
    ship_to_country = django_db_models.CharField(max_length=64, null=True, blank=True)
    ship_to_phone = django_db_models.CharField(max_length=32, null=True, blank=True)

    subtotal = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    freight = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    total = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    # [{part_number, description, quantity, unit_price, line_total, warehouse_code,
    #   warehouse_name}] -- distributor-verbatim part_number, deliberately NOT a FK to
    # ProviderPart/MasterPart (see the research dossier's Data model section, and its "Not
    # doing"). Same JSON-blob-of-lines shape PurchaseOrderInvoice.line_items already uses for
    # exactly the same reason ("empty for adapters whose invoice data is header-only") -- an
    # external order is header-only-or-itemized in the same uneven way per distributor.
    line_items = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)

    # Everything below brings a discovered order up to parity with what the confirmed-order screen
    # shows for an order we placed ourselves (_serialize_confirmed_distributor_order) -- see
    # docs/tasks/external-orders-full/TASK.md.

    # Distributor invoice numbers, as plain strings. A list because one order can invoice more
    # than once when its lines ship from different warehouses -- Keystone's EKINV#, which repeats
    # per transaction row and is deduplicated on the way in.
    distributor_invoice_numbers = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)

    # [{tracking_number, carrier}] -- carrier is None where the distributor only gives a number.
    # Keystone attaches tracking to PACKAGE/OUT4DLV/DELIVRD rows and never to INVOICE, so this is
    # collected across ALL of an order's rows rather than read off the latest one.
    tracking = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)

    # The distributor's own raw ship-method code, plus a decoded label where we have one.
    # Keystone returns undocumented EKSVIA values (4 and 5 observed live against a published list
    # of 2/3/6/7/8/L), so the code is always stored and the label stays NULL rather than guessed.
    ship_method_code = django_db_models.CharField(max_length=16, null=True, blank=True)
    ship_method = django_db_models.CharField(max_length=64, null=True, blank=True)

    # [{status, occurred_at}] in the distributor's own status vocabulary, oldest first. App-placed
    # orders have no equivalent -- PurchaseOrder carries a single current status -- but Keystone's
    # GetOrderHistory returns one row per stage transition, so the whole dated progression
    # (RCV ORD -> ORDER -> PICK -> PACKAGE -> INVOICE -> OUT4DLV -> DELIVRD) is available and is
    # the richest thing it gives us.
    status_history = django_db_models.JSONField(default=list, blank=True, encoder=DjangoJSONEncoder)

    # When the distributor says the order should arrive. Meyer is the one that reports it today
    # (SalesOrderDetail.DeliveryETA, which is a date, a business-day range, or the literal
    # "Delivered"); NULL everywhere else, and NULL for a Meyer order already delivered, where the
    # arrival is a fact in distributor_status rather than an estimate.
    estimated_delivery_date = django_db_models.DateField(null=True, blank=True)

    raw_response = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)

    # The space this order sits in (see Space); save() fills the company's main space when unset.
    space = django_db_models.ForeignKey(
        "Space", on_delete=django_db_models.PROTECT, related_name="external_purchase_orders"
    )
    # Why it sits there (src.enums.ExternalOrderSpaceReason); null until a flagged sync or a move sets it.
    space_reason = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    space_reason_name = django_db_models.CharField(max_length=16, null=True, blank=True)
    # The prefix that matched, when the reason is PREFIX.
    space_reason_prefix = django_db_models.CharField(max_length=16, null=True, blank=True)
    space_moved_by = django_db_models.ForeignKey(
        "UserProfile", on_delete=django_db_models.SET_NULL, null=True, blank=True, related_name="+"
    )
    space_moved_at = django_db_models.DateTimeField(null=True, blank=True)

    # Order tracking (nullable, no default; same meaning as on PurchaseOrder). fulfillment_state is the fulfilment
    # label derived from the distributor's evidence (confirmed | partially_shipped | shipped | cancelled), null when
    # the evidence is unknown. invoices is written for every plan by the external merge (storage only; null reads as
    # empty). order_date_source is "order" | "invoice": a Turn 14 row found through an invoice carries the invoice
    # date as order_date until the one-time lookup sets the placed date.
    tracking_state = django_db_models.CharField(max_length=24, null=True, blank=True)
    has_backorder = django_db_models.BooleanField(null=True, blank=True)
    tracking_eta = django_db_models.DateField(null=True, blank=True)
    tracking_delivered_at = django_db_models.DateTimeField(null=True, blank=True)
    tracking_summary = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    tracking_updated_at = django_db_models.DateTimeField(null=True, blank=True)
    tracking_resolved_at = django_db_models.DateTimeField(null=True, blank=True)
    fulfillment_state = django_db_models.CharField(max_length=24, null=True, blank=True)
    invoices = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    order_date_source = django_db_models.CharField(max_length=16, null=True, blank=True)
    distributor_detail_fetched_at = django_db_models.DateTimeField(null=True, blank=True)
    distributor_rechecked_at = django_db_models.DateTimeField(null=True, blank=True)

    discovered_at = django_db_models.DateTimeField(auto_now_add=True)
    last_synced_at = django_db_models.DateTimeField(auto_now=True)

    def save(self, *args, **kwargs):
        if self.space_id is None:
            self.space = Space.objects.main_for(self.company_id)
        super().save(*args, **kwargs)

    class Meta:
        db_table = "external_purchase_orders"
        # Scoped to company_provider, not order_account: an order belongs to the CONNECTION, not
        # to whichever credential set happened to find it. This was the other way round, on the
        # theory that a number colliding across two of a company's accounts for one distributor
        # meant two different orders. Trident's data says the opposite -- Keystone hands both its
        # accounts the same customer's history, so all 32 of its orders were stored twice, once
        # per account, and the screen showed every Keystone order as a pair.
        #
        # A collision really is the same order: these numbers are the distributor's own
        # (Keystone's EKKEY#, Meyer's OrderNumber, Premier's salesOrderNumber), issued from one
        # sequence per distributor rather than per customer account. ``order_account`` is still
        # stored, as the account that discovered it.
        unique_together = [["company_provider", "distributor_order_number"]]
        indexes = [
            django_db_models.Index(fields=["company", "order_date"], name="ext_po_company_date_idx"),
            django_db_models.Index(fields=["company", "tracking_state"], name="ext_po_company_tracking_idx"),
        ]
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["company", "supplier_key", "distributor_order_number"],
                condition=django_db_models.Q(source="email"),
                name="ext_po_email_order_uniq",
            ),
        ]


class ExternalOrderSyncWatermark(django_db_models.Model):
    """
    Per-order-account polling checkpoint for sync_external_orders. One row per
    CompanyProviderOrderAccount that has ever been polled for external orders -- NOT every
    account has one (an account whose distributor kind has no registered
    history_registry.OrderHistoryReader, or one that's never been due, simply has no row; see
    history_registry.supports_order_discovery()).

    last_synced_through is OUR clock, not the distributor's -- the timestamp as of which we last
    completed a successful poll of this account, used as next run's window start (minus
    external_order_sync.OVERLAP_DAYS) rather than "the newest order date we saw," since a
    backdated order can appear with an order_date earlier than one we've already ingested.
    """

    order_account = django_db_models.OneToOneField(
        CompanyProviderOrderAccount, on_delete=django_db_models.CASCADE, related_name="external_order_sync_watermark"
    )

    last_synced_through = django_db_models.DateTimeField(null=True, blank=True)
    last_run_at = django_db_models.DateTimeField(null=True, blank=True)
    last_run_ok = django_db_models.BooleanField(default=True)
    last_error = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "external_order_sync_watermarks"


# ---------------------------------------------------------------------------
# Motor State Distributing (kind=MOTOR_STATE_DISTRIBUTING) raw feed tables.
#
# Catalog, stock and per-company pricing all come from the FTP feed -- one CSV
# per dealer account (src/integrations/services/motorstate_feed.py). Brands still
# come from GET /api/Brands.
#
# There was a third table here, MotorStateAvailability, fed by a
# GET /api/ProductAvailabilityChange poll that doubled as a part-number "spine"
# because the API has no bulk product export. The feed removed the need for it --
# brand resolves from the part number's own three-character prefix -- and it was
# dropped in migration 0235 after sitting frozen for two months while still being
# read as though it were current. Stock rides on MotorStateProduct.quantity /
# status_type. The API client stays, for ordering.
# ---------------------------------------------------------------------------
class MotorStateBrand(django_db_models.Model):
    """A Motor State brand from GET /api/Brands. Global — brand catalog is not
    account-specific. ``code`` is Motor State's brand code (e.g. "AAA"), used as
    the ``brand`` filter on the availability endpoint."""

    code = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255, null=True)
    offered = django_db_models.BooleanField(default=False)
    is_inventory_available = django_db_models.BooleanField(default=False)
    # Full raw brand object (description, categories, resources, ...) kept verbatim
    # so downstream work can pull fields without another sync.
    data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "motorstate_brands"
        unique_together = ["code"]


class MotorStateProduct(django_db_models.Model):
    """
    The distributor-wide Motor State catalog row, one per part number. Prices are never here —
    they are per account, on MotorStateCompanyPricing.

    Populated from the FTP feed (``<account>.csv``, see clients/motorstate/feed_spec.py), which
    is the catalog source of record. The columns above ``--- feed catalog ---`` predate the feed
    and came from ``GET /api/Product``; that hydrate is retired for ingest (the API is kept for
    ordering) but the columns stay because the feed fills every one of them and 155k rows
    already carry API-sourced values.

    Everything below ``--- feed catalog ---`` is nullable on purpose. Motor State provisions
    each dealer's file with the columns that dealer is entitled to, so image, categories and
    long description arrive only on enriched accounts — a null here means "this account's feed
    does not carry that column", not "the part has no image". Only the primary connection
    writes these; see ``motorstate.fetch_and_save_motorstate_catalog_from_feed``.
    """

    part_number = django_db_models.CharField(max_length=128, unique=True)
    # The first three characters of part_number are Motor State's brand code (``AAA00004`` ->
    # ``AAA`` -> "A-1 PRODUCTS"), which resolves ~98.5% of feed rows against MotorStateBrand.
    # brand_code mirrors brand.code for join-free filtering.
    brand = django_db_models.ForeignKey(
        MotorStateBrand, on_delete=django_db_models.SET_NULL, null=True, related_name="products"
    )
    brand_code = django_db_models.CharField(max_length=32, null=True)
    found = django_db_models.BooleanField(default=False)

    # Manufacturer part number: the feed's ``ManufacturerPart``. Motor State's own part number
    # is brand-code-prefixed, so this is what MasterPart keys on across distributors.
    vendor_part_number = django_db_models.CharField(max_length=128, null=True)
    supersede_part_number = django_db_models.CharField(max_length=128, null=True)
    # The feed's short ``Description`` (~40 chars, often truncated mid-word).
    short_description = django_db_models.TextField(null=True)
    # Motor State numeric Status code (API-era; the feed's letter code is status_type).
    status = django_db_models.IntegerField(null=True)
    is_stocking = django_db_models.BooleanField(default=False)
    quantity = django_db_models.IntegerField(null=True)

    # Ordering capabilities describe the part itself, so they stay on the catalog row; the
    # per-account fees they imply live on MotorStateCompanyPricing.
    can_special_order = django_db_models.BooleanField(default=False)
    can_drop_ship = django_db_models.BooleanField(default=False)
    can_regular_back_order = django_db_models.BooleanField(default=False)

    # --- feed catalog -----------------------------------------------------
    # Feed ``Status``: S=stocking, O=order-as-needed, X=discontinued.
    status_type = django_db_models.CharField(max_length=8, null=True, blank=True)
    # The API carries no UPC at all; the feed does for ~67% of rows, which is what lets
    # MasterPart.gtin be populated and cross-distributor dedupe work.
    upc = django_db_models.CharField(max_length=64, null=True, blank=True)
    aaia_code = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Enriched-account-only columns (null on plain accounts).
    long_description = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    category_level_1 = django_db_models.CharField(max_length=255, null=True, blank=True)
    category_level_2 = django_db_models.CharField(max_length=255, null=True, blank=True)
    category_level_3 = django_db_models.CharField(max_length=255, null=True, blank=True)

    # Shipping dimensions, in the feed's own units (inches / pounds).
    length = django_db_models.DecimalField(max_digits=12, decimal_places=5, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=12, decimal_places=5, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=12, decimal_places=5, null=True, blank=True)
    weight = django_db_models.DecimalField(max_digits=12, decimal_places=5, null=True, blank=True)

    # Shipping / compliance flags. Null (not False) when the account's feed omits the column,
    # so "not restricted" stays distinguishable from "not told".
    air_restricted = django_db_models.BooleanField(null=True, blank=True)
    state_restricted = django_db_models.CharField(max_length=255, null=True, blank=True)
    truck_freight_only = django_db_models.BooleanField(null=True, blank=True)
    ship_alone = django_db_models.BooleanField(null=True, blank=True)
    canada_restricted = django_db_models.BooleanField(null=True, blank=True)
    emissions_warning = django_db_models.BooleanField(null=True, blank=True)
    oversized = django_db_models.BooleanField(null=True, blank=True)
    notes = django_db_models.TextField(null=True, blank=True)
    acquired_date = django_db_models.DateField(null=True, blank=True)

    # When the feed last supplied this row. Null on rows that only ever came from the API.
    feed_updated_at = django_db_models.DateTimeField(null=True, blank=True)

    # Full raw Product object kept verbatim (notes, duty/tariff, any fields not columned above).
    data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "motorstate_products"
        indexes = [
            django_db_models.Index(fields=["brand"], name="ms_products_brand_idx"),
            django_db_models.Index(fields=["upc"], name="ms_products_upc_idx"),
            django_db_models.Index(fields=["feed_updated_at"], name="ms_products_feed_upd_idx"),
        ]


class MotorStateCompanyPricing(django_db_models.Model):
    """
    Per-company Motor State pricing for a catalog row (MotorStateProduct). Catalog/non-price
    fields live on MotorStateProduct; prices are stored per company so
    ProviderPartCompanyPricing sync keys off (part, company) like every other provider.

    Every account's FTP feed file carries that account's own prices for the whole catalog, so
    each connection pulls its own file and writes only its own rows here — the catalog columns
    on MotorStateProduct are written once, from the primary connection's file.

    Feed column -> field: ``Cost`` -> customer_price (this account's actual buy price),
    ``Jobber`` -> base_price, ``SuggestedRetail`` -> list_price, ``MapPrice`` -> map_price,
    ``VendorMSRP`` -> vendor_msrp.
    """

    product = django_db_models.ForeignKey(
        MotorStateProduct, on_delete=django_db_models.CASCADE, related_name="company_pricing"
    )
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="motorstate_company_pricing"
    )

    customer_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    customer_price_non_promotional = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    base_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    list_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    is_map_restricted = django_db_models.BooleanField(default=False)
    # The feed's ``VendorMSRP`` — the manufacturer's own list, which Motor State reports
    # separately from its ``SuggestedRetail`` and does not always populate.
    vendor_msrp = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    special_order_charge = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    drop_ship_charge = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)

    # When this company's feed file last supplied the row.
    feed_updated_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "motorstate_company_pricing"
        unique_together = ["product", "company"]


# ---------------------------------------------------------------------------
# Western Power Sports (kind=WESTERN_POWER_SPORTS) raw feed tables.
#
# WPS exposes a proper cursor-paginated JSON:API (page[size] + page[cursor], sparse
# fieldsets, filters, includes), so the whole catalog comes down in ~13 calls -- no
# per-part hydrate like Motor State. Catalog, brands and inventory are distributor-wide
# and maintained once from the primary connection; only price is per company (each
# connection reads /items with its own bearer token).
# ---------------------------------------------------------------------------
class WpsBrand(django_db_models.Model):
    """A brand from GET /brands. Global -- the brand catalog is not account-specific."""

    external_id = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_brands"
        unique_together = ["external_id"]


class WpsWarehouse(django_db_models.Model):
    """
    WPS warehouse from GET /warehouses. ``db2_key`` (ID/CA/PA/IN/TX/GA/PA2) is the prefix of the
    matching per-warehouse column on WpsInventory, so this table is what turns a bare
    ``pa2_warehouse`` figure into "Jessup" for display.
    """

    external_id = django_db_models.CharField(max_length=32)
    db2_key = django_db_models.CharField(max_length=16, null=True)
    name = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_warehouses"
        unique_together = ["external_id"]


class WpsProduct(django_db_models.Model):
    """
    Parent product from GET /products -- the marketing record a group of item variants (SKUs)
    hangs off. This is where the long ``description`` lives; individual items carry only a short
    ``name``, so MasterPart descriptions come from here.
    """

    external_id = django_db_models.CharField(max_length=32)
    name = django_db_models.CharField(max_length=255, null=True)
    description = django_db_models.TextField(null=True)
    data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_products"
        unique_together = ["external_id"]


class WpsItem(django_db_models.Model):
    """
    One SKU from GET /items -- WPS's own words: "the simplest form of a Product ... one
    individual variant (specific configuration) or SKU". Distributor-wide catalog; prices
    live per company on WpsCompanyPricing.

    ``sku`` is WPS's own part number (e.g. "020-00010"); ``supplier_product_id`` is the
    manufacturer's part number (e.g. "TC-M6M8") and is what MasterPart keys on, since the
    WPS SKU would never dedupe against another distributor's catalog.
    """

    external_id = django_db_models.CharField(max_length=32)  # WPS item id
    brand = django_db_models.ForeignKey(WpsBrand, on_delete=django_db_models.SET_NULL, null=True, related_name="items")
    sku = django_db_models.CharField(max_length=128, null=True)
    name = django_db_models.CharField(max_length=255, null=True)
    supplier_product_id = django_db_models.CharField(max_length=128, null=True)
    upc = django_db_models.CharField(max_length=64, null=True)
    superseded_sku = django_db_models.CharField(max_length=128, null=True)

    # WPS status: STK stocking, NLA no longer available, NEW, DIR direct-ship, CLO closeout,
    # NA not available, PRE pre-release, SPEC special order, DSC discontinued.
    status = django_db_models.CharField(max_length=16, null=True)
    product_type = django_db_models.CharField(max_length=255, null=True)

    length = django_db_models.FloatField(null=True)
    width = django_db_models.FloatField(null=True)
    height = django_db_models.FloatField(null=True)
    weight = django_db_models.FloatField(null=True)

    has_map_policy = django_db_models.BooleanField(default=False)
    drop_ship_eligible = django_db_models.BooleanField(default=False)
    drop_ship_fee = django_db_models.CharField(max_length=32, null=True)

    # Parent product (GET /products) -- carries the long marketing description.
    product = django_db_models.ForeignKey(
        WpsProduct, on_delete=django_db_models.SET_NULL, null=True, related_name="items"
    )
    # Enrichment pulled from ?include= on /items, since neither joins back to an item id
    # from its own collection endpoint.
    #   image_url  -- first image, assembled as https://{domain}{path}{filename}
    #   images     -- every image for the item, same assembled shape
    #   taxonomy   -- taxonomyterm names (WPS's category tree) for this item
    image_url = django_db_models.TextField(null=True)
    images = django_db_models.JSONField(null=True)
    taxonomy = django_db_models.JSONField(null=True)

    # WPS's own updated_at for the row; high-water mark for filter[updated_at][gt] polling.
    source_updated_at = django_db_models.DateTimeField(null=True)
    # Full raw item object (prop 65, carb, country/product/uom ids, anything not columned).
    data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_items"
        unique_together = ["external_id"]
        indexes = [
            django_db_models.Index(fields=["brand"], name="wps_items_brand_idx"),
            django_db_models.Index(fields=["source_updated_at"], name="wps_items_updated_idx"),
            django_db_models.Index(fields=["sku"], name="wps_items_sku_idx"),
        ]


class WpsInventory(django_db_models.Model):
    """
    Per-warehouse stock from GET /inventory, distributor-wide.

    WPS caps each warehouse figure at 25 ("If we have 25 or more of a particular item, we will
    just show 25 ... so as to avoid disclosing our actual inventory levels"), so ``total`` is a
    floor, not a true count -- fine for availability, wrong for anything that needs real depth.
    """

    item = django_db_models.OneToOneField(WpsItem, on_delete=django_db_models.CASCADE, related_name="inventory")
    external_id = django_db_models.CharField(max_length=32, null=True)  # WPS inventory row id
    sku = django_db_models.CharField(max_length=128, null=True)

    ca_warehouse = django_db_models.IntegerField(default=0)  # Fresno, CA
    ga_warehouse = django_db_models.IntegerField(default=0)  # Midway, GA
    id_warehouse = django_db_models.IntegerField(default=0)  # Boise, ID
    in_warehouse = django_db_models.IntegerField(default=0)  # Ashley, IN
    pa_warehouse = django_db_models.IntegerField(default=0)  # Elizabethtown, PA
    pa2_warehouse = django_db_models.IntegerField(default=0)  # Jessup, PA
    tx_warehouse = django_db_models.IntegerField(default=0)  # Midlothian, TX
    total = django_db_models.IntegerField(default=0)

    source_updated_at = django_db_models.DateTimeField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_inventory"


class WpsCompanyPricing(django_db_models.Model):
    """
    Per-company WPS pricing for a catalog row (WpsItem). WPS has no pricing endpoint -- prices
    come back on /items -- so each connection re-reads /items with its own bearer token and only
    the price columns land here; catalog and inventory stay shared. That re-read is ~13 calls,
    so unlike Motor State this needs no throttling.

    ``dealer_price`` is WPS's standard_dealer_price (cost), ``list_price`` is MSRP, and
    ``map_price`` is mapp_price (meaningful only when has_map_policy is set; WPS returns "0.00"
    for plenty of rows that do carry a policy).
    """

    item = django_db_models.ForeignKey(WpsItem, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="wps_company_pricing"
    )

    list_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    dealer_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    has_map_policy = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wps_company_pricing"
        unique_together = ["item", "company"]


class BrandWpsBrandMapping(django_db_models.Model):
    """Maps our Brands to WpsBrand (for master parts sync). WPS's /brands carries no AAIA code,
    so resolution is name-based only (see wps.sync_unmapped_wps_brands_to_brands)."""

    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="wps_brand_mappings")
    wps_brand = django_db_models.ForeignKey(WpsBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_wps_brand_mapping"
        unique_together = ["brand", "wps_brand"]


class BrandMotorStateBrandMapping(django_db_models.Model):
    """Maps our Brands to MotorStateBrand (for master parts sync). Motor State's /api/Brands
    carries no AAIA code, so resolution is name-based only (see
    motorstate.sync_unmapped_motorstate_brands_to_brands)."""

    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="motorstate_brand_mappings"
    )
    motorstate_brand = django_db_models.ForeignKey(
        MotorStateBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_motorstate_brand_mapping"
        unique_together = ["brand", "motorstate_brand"]


# ---------------------------------------------------------------------------
# Helmet House (kind=HELMHOUSE) raw feed tables.
#
# Helmet House publishes their whole catalog as flat files on plain FTP, rewritten once a
# day. One file (masterv.csv, ~41k rows) carries everything: brand, both part numbers,
# prices, per-warehouse stock, dimensions, UPC and status -- so unlike WPS or Motor State
# there is no second call to make and no incremental cursor to keep. See
# src.integrations.clients.helmet_house for the file layout.
#
# The login is shared rather than issued per dealer, so in practice every connected company
# reads the same file and sees the same dealer cost. Price is still stored per company
# (HelmetHouseCompanyPricing) so the master pricing layer keys the same way as every other
# provider, and so per-dealer logins would need no schema change.
# ---------------------------------------------------------------------------
class HelmetHouseBrand(django_db_models.Model):
    """
    One brand from the feed's ``Brand`` column. ``external_id``/``name`` are the normalised,
    uppercase name we resolve against Brands; ``source_name`` keeps Helmet House's own spelling
    so a feed value can always be traced back.

    Helmet House spells a few brands in ways that would never match on their own -- "T/M" is
    Tourmaster, "100 %" is 100% -- and files shields, decals and luggage under the non-brands
    "MISC" and "BAGS". Both are handled by src.constants.HELMET_HOUSE_BRAND_ALIASES, which
    folds the two buckets into a "HELMET HOUSE" house brand rather than creating literal
    MISC/BAGS brands in the catalog.
    """

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    source_name = django_db_models.CharField(max_length=255, null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "helmet_house_brands"
        unique_together = [["external_id"]]


class HelmetHousePart(django_db_models.Model):
    """
    One row of the Helmet House catalog: distributor-wide catalog data plus their two-warehouse
    stock. Prices live per company on HelmetHouseCompanyPricing.

    ``sku`` is Helmet House's own part number ("0810-1234-00"), unique across the whole feed.
    ``vendor_part_number`` is the manufacturer's number ("315012710-48" for an Alpinestars item)
    and is what MasterPart keys on where it is usable -- see
    master_parts._helmet_house_master_part_number for when it is not.

    ``photo_filename`` is deliberately just the filename, not a URL: the feed's own image host
    (ftp.helmethouse.com/Images11/) answers 404 for every file it names, so building a URL from
    it would put a dead link on every master part. Kept so images can be wired up the day a
    working host is available.
    """

    brand = django_db_models.ForeignKey(HelmetHouseBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    sku = django_db_models.CharField(max_length=255)
    # Helmet House's own part number with the dashes removed ("01-003" -> "01003"). Their
    # "Alt Part#" column; not a separate part, and not a manufacturer number.
    alt_part_number = django_db_models.CharField(max_length=255, null=True)
    vendor_part_number = django_db_models.CharField(max_length=255, null=True)

    description = django_db_models.CharField(max_length=512, null=True)
    long_description = django_db_models.TextField(null=True)
    upc = django_db_models.CharField(max_length=64, null=True)

    # Feed values: OK, On Sale, Out of Stock, Discontinued.
    status = django_db_models.CharField(max_length=32, null=True)
    category = django_db_models.CharField(max_length=255, null=True)
    product_class = django_db_models.CharField(max_length=255, null=True)
    size = django_db_models.CharField(max_length=64, null=True)
    color = django_db_models.CharField(max_length=128, null=True)
    model = django_db_models.CharField(max_length=255, null=True)
    country_of_origin = django_db_models.CharField(max_length=16, null=True)

    weight = django_db_models.FloatField(null=True)
    length = django_db_models.FloatField(null=True)
    width = django_db_models.FloatField(null=True)
    depth = django_db_models.FloatField(null=True)

    photo_filename = django_db_models.CharField(max_length=255, null=True)
    alt_photo_filenames = django_db_models.JSONField(null=True)

    # Helmet House runs two distribution centres and reports each separately; total_qty is their
    # own TTL Qty column, not a sum we compute, so it stays authoritative if they ever add a third.
    west_qty = django_db_models.IntegerField(default=0)
    east_qty = django_db_models.IntegerField(default=0)
    total_qty = django_db_models.IntegerField(default=0)

    has_map_policy = django_db_models.BooleanField(default=False)

    # Which file this row was parsed from (masterv.csv normally, master.csv on a fallback), so a
    # row missing its vendor part number can be explained without re-reading the feed.
    source_filename = django_db_models.CharField(max_length=64, null=True)
    raw_data = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "helmet_house_parts"
        unique_together = [["brand", "sku"]]
        indexes = [
            django_db_models.Index(fields=["sku"], name="hh_parts_sku_idx"),
            django_db_models.Index(fields=["status"], name="hh_parts_status_idx"),
        ]


class HelmetHouseCompanyPricing(django_db_models.Model):
    """
    Per-company Helmet House pricing for a catalog row (HelmetHousePart).

    ``dealer_price`` is the feed's Dealer column (cost), ``retail_price`` its Retail (MSRP) and
    ``map_price`` its MAPP Price. MAP is only meaningful where ``has_map_policy`` is set: roughly
    a third of rows carry no policy and leave the price blank, and storing that as 0.00 would
    floor the price downstream.
    """

    part = django_db_models.ForeignKey(
        HelmetHousePart, on_delete=django_db_models.CASCADE, related_name="company_pricing"
    )
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="helmet_house_company_pricing"
    )

    dealer_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True)
    has_map_policy = django_db_models.BooleanField(default=False)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "helmet_house_company_pricing"
        unique_together = ["part", "company"]


class BrandHelmetHouseBrandMapping(django_db_models.Model):
    """Maps our Brands to HelmetHouseBrand (for master parts sync). The feed carries no AAIA
    code, so resolution is name-based only (see
    helmet_house.sync_unmapped_helmet_house_brands_to_brands)."""

    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="helmet_house_brand_mappings"
    )
    helmet_house_brand = django_db_models.ForeignKey(
        HelmetHouseBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_helmet_house_brand_mapping"
        unique_together = ["brand", "helmet_house_brand"]


class EliteWheelBrand(django_db_models.Model):
    """
    One manufacturer from Elite Wheel & Tire's inventory workbook. Elite's feed is split in two --
    a worksheet per wheel manufacturer plus a single ``Tires`` sheet covering every tire
    manufacturer -- and the two halves land in separate part tables (EliteWheelPartWheel /
    EliteWheelPartTire), so ``product_type`` records which half a brand row belongs to.
    ``external_id`` is ``"<product_type>:<NAME>"`` (e.g. ``"WHEEL:AZARA"``) rather than the bare
    name: the same manufacturer can legitimately appear on both sides of the catalog, and each
    side needs its own brand row to key its own parts.
    """

    PRODUCT_TYPE_WHEEL = "WHEEL"
    PRODUCT_TYPE_TIRE = "TIRE"

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    product_type = django_db_models.CharField(max_length=16)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "elitewheels_brands"
        unique_together = [["external_id"]]


class EliteWheelPartWheel(django_db_models.Model):
    """
    A wheel from Elite's workbook (catalog + distributor-wide per-location stock; not per-company
    -- see EliteWheelWheelCompanyPricing for price). Wheel-spec columns are CharField like
    VossenPart's and WheelProsPart's equivalents because the sheet's own formats vary: a staggered
    fitment ships as ``"22x9 / 22x10"`` with offset ``"32 / 38"``, and the bolt-pattern columns
    carry placeholders such as ``"Blank 5x/6x"`` for undrilled blanks.

    ``qty_*`` are Elite's four warehouses (see ``constants.ELITE_WHEEL_QTY_FIELD_TO_LOCATION_LABEL``);
    ``location_availability`` keeps the raw per-location dict verbatim so a warehouse Elite adds
    later is still captured (and counted in ``total_available``) before it gets a column here.
    """

    brand = django_db_models.ForeignKey(
        EliteWheelBrand,
        on_delete=django_db_models.CASCADE,
        related_name="wheel_parts",
    )
    part_number = django_db_models.CharField(max_length=255)
    # Model/finish block title the row sat under, e.g. "XF-211 Gloss Black & Milled".
    group_label = django_db_models.CharField(max_length=512, null=True, blank=True)
    size = django_db_models.CharField(max_length=128, null=True, blank=True)
    bolt_pattern_1 = django_db_models.CharField(max_length=128, null=True, blank=True)
    bolt_pattern_2 = django_db_models.CharField(max_length=128, null=True, blank=True)
    offset = django_db_models.CharField(max_length=64, null=True, blank=True)
    center_bore = django_db_models.CharField(max_length=64, null=True, blank=True)
    finish = django_db_models.CharField(max_length=255, null=True, blank=True)

    qty_tampa = django_db_models.IntegerField(null=True, blank=True)
    qty_atlanta = django_db_models.IntegerField(null=True, blank=True)
    qty_miami = django_db_models.IntegerField(null=True, blank=True)
    qty_decatur = django_db_models.IntegerField(null=True, blank=True)
    total_available = django_db_models.IntegerField(null=True, blank=True)
    location_availability = django_db_models.JSONField(null=True, blank=True)

    # Date from the workbook's "As of MM/DD/YYYY" banner, and the drop it was read from.
    as_of_date = django_db_models.DateField(null=True, blank=True)
    source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "elitewheels_part_wheels"
        unique_together = [["brand", "part_number"]]


class EliteWheelPartTire(django_db_models.Model):
    """
    A tire from the workbook's ``Tires`` sheet (catalog + distributor-wide per-location stock; not
    per-company -- see EliteWheelTireCompanyPricing for price). ``raw_size`` is the sheet's own
    packed size code (``"1856514"`` for 185/65R14) kept verbatim rather than expanded, and
    ``tire_diameter`` comes from the ``Inventory for Tire Diameter: <n>`` section the row sat under.
    """

    brand = django_db_models.ForeignKey(
        EliteWheelBrand,
        on_delete=django_db_models.CASCADE,
        related_name="tire_parts",
    )
    part_number = django_db_models.CharField(max_length=255)
    model = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_size = django_db_models.CharField(max_length=64, null=True, blank=True)
    tire_diameter = django_db_models.CharField(max_length=16, null=True, blank=True)

    qty_tampa = django_db_models.IntegerField(null=True, blank=True)
    qty_atlanta = django_db_models.IntegerField(null=True, blank=True)
    qty_miami = django_db_models.IntegerField(null=True, blank=True)
    qty_decatur = django_db_models.IntegerField(null=True, blank=True)
    total_available = django_db_models.IntegerField(null=True, blank=True)
    location_availability = django_db_models.JSONField(null=True, blank=True)

    as_of_date = django_db_models.DateField(null=True, blank=True)
    source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "elitewheels_part_tires"
        unique_together = [["brand", "part_number"]]


class EliteWheelWheelCompanyPricing(django_db_models.Model):
    """
    Per-company Elite pricing for a wheel (EliteWheelPartWheel). Catalog and stock live on the part
    and are shared; prices are per company so ProviderPartCompanyPricing sync keys off
    (part, company) like every other provider. Two pricing tables rather than one with two nullable
    FKs, mirroring the wheel/tire split of the part tables so each keeps a real FK and a
    (part, company) unique constraint.

    Elite's public inventory share carries no price columns at all, so these rows only appear once
    a dealer's own feed is connected -- see
    ``src.integrations.services.elite_wheel.sync_elite_wheel_company_pricing_for_company_provider``.
    """

    part = django_db_models.ForeignKey(
        EliteWheelPartWheel,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="elite_wheel_wheel_company_pricing",
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "elitewheels_wheel_company_pricing"
        unique_together = [["part", "company"]]


class EliteWheelTireCompanyPricing(django_db_models.Model):
    """Per-company Elite pricing for a tire (EliteWheelPartTire) -- see EliteWheelWheelCompanyPricing."""

    part = django_db_models.ForeignKey(
        EliteWheelPartTire,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="elite_wheel_tire_company_pricing",
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "elitewheels_tire_company_pricing"
        unique_together = [["part", "company"]]


class BrandEliteWheelBrandMapping(django_db_models.Model):
    """Maps our Brands to EliteWheelBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="elite_wheel_brand_mappings",
    )
    elite_wheel_brand = django_db_models.ForeignKey(
        EliteWheelBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_elite_wheel_brand_mapping"
        unique_together = ["brand", "elite_wheel_brand"]


class TheWheelGroupBrand(django_db_models.Model):
    """
    One house brand from The Wheel Group's US mastersheet (Touren, Mayhem, ION Alloy, Cali
    Off-Road, Ridler, Dirty Life, Kraze, American Truxx, Mazzi, TuffStuff, ION Trailer).
    ``external_id`` is the uppercased brand name -- unlike EliteWheelBrand there is no wheel/tire
    split to disambiguate, TWG sells wheels only. ``aaia_code`` is the brand's dominant AAIA code
    from the sheet's per-row ``AAIA CODE`` column, used when a matching Brands row has to be
    created (same role as TurnFourteenBrand.aaia_code).
    """

    external_id = django_db_models.CharField(max_length=255)
    name = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thewheelgroup_brands"
        unique_together = [["external_id"]]


class TheWheelGroupPart(django_db_models.Model):
    """
    A wheel from TWG's ``US Data Mastersheet`` worksheet (catalog + list prices; per-company cost
    lives on TheWheelGroupCompanyPricing).

    Wheel-spec and dimension columns are CharField like VossenPart's and EliteWheelPartWheel's
    equivalents: the sheet's own formats vary (bolt patterns as ``"5-114.3"``, backspace as a full
    float expansion ``"4.751968503937007"``, blanks and Excel error cells), and coercing them would
    silently drop values rather than surface them. Only ``msrp``/``map_price`` are numeric, because
    they are the two fields the pricing layer actually computes on.

    There is no quantity column here: the mastersheet is a catalog and list-price sheet with no
    stock at all, so TWG parts get no ProviderPartInventory row until a real feed is delivered
    (see ``master_parts.sync_provider_details_from_the_wheel_group``).
    """

    brand = django_db_models.ForeignKey(
        TheWheelGroupBrand,
        on_delete=django_db_models.CASCADE,
        related_name="parts",
    )
    sku = django_db_models.CharField(max_length=255)
    aaia_code = django_db_models.CharField(max_length=255, null=True, blank=True)

    name = django_db_models.CharField(max_length=255, null=True, blank=True)
    style_number = django_db_models.CharField(max_length=64, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    short_description = django_db_models.TextField(null=True, blank=True)

    diameter = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_width = django_db_models.CharField(max_length=32, null=True, blank=True)
    hub_bore = django_db_models.CharField(max_length=32, null=True, blank=True)
    bolt_pattern_1 = django_db_models.CharField(max_length=64, null=True, blank=True)
    bolt_pattern_2 = django_db_models.CharField(max_length=64, null=True, blank=True)
    # OFFSETNUM (millimetres) and OFFSET (TWG's LOW/MID/HIGH/DUALLY class) respectively.
    offset = django_db_models.CharField(max_length=32, null=True, blank=True)
    offset_class = django_db_models.CharField(max_length=32, null=True, blank=True)
    backspace = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_lip_size = django_db_models.CharField(max_length=32, null=True, blank=True)
    load_rating = django_db_models.CharField(max_length=32, null=True, blank=True)
    color = django_db_models.CharField(max_length=64, null=True, blank=True)
    finish = django_db_models.CharField(max_length=128, null=True, blank=True)

    upc = django_db_models.CharField(max_length=64, null=True, blank=True)
    country_of_origin = django_db_models.CharField(max_length=64, null=True, blank=True)
    division = django_db_models.CharField(max_length=64, null=True, blank=True)
    group_code = django_db_models.CharField(max_length=64, null=True, blank=True)
    # Companion SKUs, not attributes: the center cap and the hardware that ship with this wheel.
    wheel_cap = django_db_models.CharField(max_length=64, null=True, blank=True)
    screw = django_db_models.CharField(max_length=64, null=True, blank=True)

    dually_wheel = django_db_models.BooleanField(null=True, blank=True)
    winter_approved = django_db_models.BooleanField(null=True, blank=True)
    tpms_compatible = django_db_models.BooleanField(null=True, blank=True)

    lugnut_open_closed = django_db_models.CharField(max_length=32, null=True, blank=True)
    lugnut_type_1 = django_db_models.CharField(max_length=32, null=True, blank=True)
    lugnut_type_2 = django_db_models.CharField(max_length=32, null=True, blank=True)
    lugseat_type = django_db_models.CharField(max_length=32, null=True, blank=True)

    structure_warranty = django_db_models.CharField(max_length=128, null=True, blank=True)
    finish_warranty = django_db_models.CharField(max_length=128, null=True, blank=True)
    beadlock_instructions_url = django_db_models.CharField(max_length=512, null=True, blank=True)

    # Shipping carton, not the wheel: WIDTH / HEIGHT / DEPTH and the two weight columns.
    box_width = django_db_models.CharField(max_length=32, null=True, blank=True)
    box_height = django_db_models.CharField(max_length=32, null=True, blank=True)
    box_depth = django_db_models.CharField(max_length=32, null=True, blank=True)
    product_weight = django_db_models.CharField(max_length=32, null=True, blank=True)
    ship_weight = django_db_models.CharField(max_length=32, null=True, blank=True)

    image_1 = django_db_models.CharField(max_length=1024, null=True, blank=True)
    image_2 = django_db_models.CharField(max_length=1024, null=True, blank=True)
    image_3 = django_db_models.CharField(max_length=1024, null=True, blank=True)
    image_4 = django_db_models.CharField(max_length=1024, null=True, blank=True)

    note = django_db_models.TextField(null=True, blank=True)
    comment = django_db_models.TextField(null=True, blank=True)
    bullet_points = django_db_models.TextField(null=True, blank=True)
    sales_description = django_db_models.TextField(null=True, blank=True)

    # Distributor-wide list prices from the sheet. ``map_price`` is null whenever MAP isn't
    # enforced for the SKU -- TWG writes 0 in that case, which is not a price.
    msrp = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_enforced = django_db_models.BooleanField(null=True, blank=True)

    source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thewheelgroup_parts"
        unique_together = [["brand", "sku"]]


class TheWheelGroupCompanyPricing(django_db_models.Model):
    """
    Per-company TWG pricing for a catalog row (TheWheelGroupPart). Catalog and list prices live on
    the part and are shared; prices are per company so ProviderPartCompanyPricing sync keys off
    (part, company) like every other provider.

    Until TWG delivers a real per-dealer feed, the public mastersheet is the only source and it
    carries no dealer cost -- so ``cost`` stays null and ``map``/``retail_price`` mirror the
    catalog's MAP/MSRP. See
    ``src.integrations.services.the_wheel_group.sync_the_wheel_group_company_pricing_for_company_provider``.
    """

    part = django_db_models.ForeignKey(
        TheWheelGroupPart,
        on_delete=django_db_models.CASCADE,
        related_name="company_pricing",
    )
    company = django_db_models.ForeignKey(
        Company,
        on_delete=django_db_models.CASCADE,
        related_name="the_wheel_group_company_pricing",
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thewheelgroup_company_pricing"
        unique_together = [["part", "company"]]


class TheWheelGroupInventory(django_db_models.Model):
    """
    Raw per-SKU rows from TWG's real relay inventory CSV (real DealerCost + per-warehouse
    on-hand) -- see src.integrations.clients.the_wheel_group.client.INVENTORY_FILENAME_PATTERN.
    Only matched against SKUs that already exist as TheWheelGroupPart from the mastersheet; a CSV
    row for a brand/category the mastersheet doesn't carry (TWG's file spans a wider catalog than
    just their own house wheel brands) has nothing to attach to and is skipped.

    Stock is the same regardless of which dealer's relay account happened to deliver the file
    (TWG's shared warehouse network, not a per-customer allocation), so this carries no company
    FK and feeds the GLOBAL ProviderPartInventory, same role Turn14BrandInventory plays for
    Turn14. warehouse_qty keeps TWG's raw codes (e.g. "ATL", "DEN") -- decoding to human-readable
    names happens at propagation time in master_parts.sync_provider_inventory_from_the_wheel_group,
    mirroring Turn14Location's split between raw storage and display-name decode.

    Per-dealer DealerCost from the same CSV is used separately, per company, by
    TheWheelGroupCompanyPricing -- see
    the_wheel_group.sync_the_wheel_group_company_pricing_for_company_provider.
    """

    part = django_db_models.OneToOneField(
        TheWheelGroupPart, on_delete=django_db_models.CASCADE, related_name="relay_inventory"
    )
    warehouse_qty = django_db_models.JSONField(null=True, blank=True)
    total_onhand = django_db_models.IntegerField(default=0)
    source_filename = django_db_models.CharField(max_length=255, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thewheelgroup_inventory"


class BrandTheWheelGroupBrandMapping(django_db_models.Model):
    """Maps our Brands to TheWheelGroupBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.CASCADE,
        related_name="the_wheel_group_brand_mappings",
    )
    the_wheel_group_brand = django_db_models.ForeignKey(
        TheWheelGroupBrand,
        on_delete=django_db_models.CASCADE,
        related_name="brand_mappings",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_the_wheel_group_brand_mapping"
        unique_together = ["brand", "the_wheel_group_brand"]


class ConnectionAttempt(django_db_models.Model):
    """
    Audit log of every distributor connect/update attempt — successful or rejected — including
    the raw submitted credentials, as typed. Exists because a rejected attempt leaves no other
    trace at all: connect_provider()/update_connection() return early on validation failure,
    before ever touching CompanyProviders, so without this row there is nothing anywhere (no DB
    row, no application log) recording what a company tried when a connection was rejected.

    SECURITY: ``credentials`` is stored in plaintext, matching CompanyProviders.credentials'
    existing convention (also plaintext, no field-level encryption anywhere in this codebase) —
    this table is not introducing a new risk tier, just extending the existing one to failed
    attempts too. A "rejected" attempt is very often a typo of a real, working credential, so
    treat rows here with the same sensitivity as CompanyProviders.credentials: never return this
    field verbatim over the API (see credentials_helper._credential_key_sensitive's redaction
    convention), and prefer purging old rows on a retention schedule rather than keeping them
    indefinitely.
    """

    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="connection_attempts"
    )
    provider = django_db_models.ForeignKey(
        Providers, on_delete=django_db_models.CASCADE, related_name="connection_attempts"
    )
    # Null when the row predates a user (shouldn't happen) or the user was later deleted --
    # SET_NULL rather than CASCADE so the attempt record (and its credentials) survives that.
    user = django_db_models.ForeignKey(
        auth_models.User,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="connection_attempts",
    )
    # Set only for an "update" action against an existing connection (PATCH by id) -- null for a
    # fresh "connect" attempt, and also null (but action stays "connect") if a connect attempt
    # was rejected before any CompanyProviders row could be created.
    company_provider = django_db_models.ForeignKey(
        CompanyProviders,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="connection_attempts",
    )

    # "connect" (ProviderConnectView -> connect_provider) or "update" (ProviderConnectionView
    # PATCH -> update_connection) -- the two entry points that accept submitted credentials.
    action = django_db_models.CharField(max_length=16)
    # Raw, as submitted -- same {"feed": {...}, "order": {...}} shape as CompanyProviders.credentials,
    # not just whichever namespace(s) this particular request touched.
    credentials = django_db_models.JSONField()

    success = django_db_models.BooleanField()
    # One of the CONNECTION_ERROR_* codes from integrations.py (e.g. "invalid_credentials",
    # "connection_failed") -- null on success.
    error_code = django_db_models.CharField(max_length=64, null=True, blank=True)
    error_message = django_db_models.TextField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "connection_attempts"
        indexes = [
            django_db_models.Index(fields=["company", "provider", "-created_at"], name="conn_attempt_co_pr_crt_idx"),
            django_db_models.Index(fields=["success", "-created_at"], name="conn_attempt_success_crt_idx"),
        ]

    def __str__(self):
        return "{} {} attempt by company {} ({})".format(
            self.provider_id, self.action, self.company_id, "ok" if self.success else "failed"
        )


# ---------------------------------------------------------------------------
# AutoCare PCdb (Part Classification database) -- raw mirror tables + computed flat view.
#
# The Pcdb* models below are a verbatim, untransformed mirror of AutoCare's PCdb JSON export
# (one model per JSON file, fields matching the JSON keys) -- loaded by the load_pcdb
# management command. IDs are plain IntegerFields, not Django ForeignKeys: this data arrives
# as flat files with no guaranteed load order and is meant to be joined in Python/SQL when
# building PcdbTerminologyFlat, not relationally enforced at load time.
#
# NOTE: PCdb's own canonical schema historically shipped a denormalized CodeMaster table
# (PartTerminologyID x PositionID x SubCategoryID x CategoryID in one row) as a convenience
# join of PartCategory + PartPosition. The 2026-07-30 export used here dropped CodeMaster and
# ships only the two normalized source tables (PcdbPartCategory, PcdbPartPosition) -- verified
# against an older 2025-08-28 export that shipped both CodeMaster.json and an official
# ChangeTableNames.json registry already listing PartCategory/PartPosition as the real table
# names. PcdbTerminologyFlat does the category join itself; nothing here needs CodeMaster.
# ---------------------------------------------------------------------------


class PcdbVersion(django_db_models.Model):
    database_name = django_db_models.TextField(null=True, blank=True)
    version = django_db_models.TextField(null=True, blank=True)
    publication_date = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_version"


class PcdbCategories(django_db_models.Model):
    category_id = django_db_models.IntegerField(primary_key=True)
    category_name = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_categories"


class PcdbSubCategories(django_db_models.Model):
    subcategory_id = django_db_models.IntegerField(primary_key=True)
    subcategory_name = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_subcategories"


class PcdbParts(django_db_models.Model):
    part_terminology_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_name = django_db_models.TextField(null=True, blank=True)
    part_terminology_description = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_parts"


class PcdbPartCategory(django_db_models.Model):
    part_category_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_id = django_db_models.IntegerField(db_index=True)
    subcategory_id = django_db_models.IntegerField(null=True, blank=True)
    category_id = django_db_models.IntegerField(null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_part_category"


class PcdbPositions(django_db_models.Model):
    position_id = django_db_models.IntegerField(primary_key=True)
    position = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_positions"


class PcdbPartPosition(django_db_models.Model):
    part_position_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_id = django_db_models.IntegerField(db_index=True)
    position_id = django_db_models.IntegerField(null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_part_position"


class PcdbAlias(django_db_models.Model):
    alias_id = django_db_models.IntegerField(primary_key=True)
    alias_name = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_alias"


class PcdbPartsToAlias(django_db_models.Model):
    parts_to_alias_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_id = django_db_models.IntegerField(db_index=True)
    alias_id = django_db_models.IntegerField(null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_parts_to_alias"


class PcdbUse(django_db_models.Model):
    use_id = django_db_models.IntegerField(primary_key=True)
    use_description = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_use"


class PcdbPartsToUse(django_db_models.Model):
    parts_to_use_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_id = django_db_models.IntegerField(db_index=True)
    use_id = django_db_models.IntegerField(null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_parts_to_use"


class PcdbPartsRelationship(django_db_models.Model):
    parts_relationship_id = django_db_models.IntegerField(primary_key=True)
    part_terminology_id = django_db_models.IntegerField(db_index=True)
    related_part_terminology_id = django_db_models.IntegerField(null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_parts_relationship"


class PcdbPartsSupersession(django_db_models.Model):
    parts_supersession_id = django_db_models.IntegerField(primary_key=True)
    old_part_terminology_id = django_db_models.IntegerField(db_index=True)
    old_part_terminology_name = django_db_models.TextField(null=True, blank=True)
    new_part_terminology_id = django_db_models.IntegerField(null=True, blank=True, db_index=True)
    new_part_terminology_name = django_db_models.TextField(null=True, blank=True)
    note = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_parts_supersession"


class PcdbACESCodedValues(django_db_models.Model):
    aces_coded_value_id = django_db_models.IntegerField(primary_key=True)
    element = django_db_models.TextField(null=True, blank=True)
    attribute = django_db_models.TextField(null=True, blank=True)
    code_value = django_db_models.TextField(null=True, blank=True)
    code_description = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_aces_coded_values"


class PcdbPIESSegment(django_db_models.Model):
    segment_id = django_db_models.IntegerField(primary_key=True)
    segment_abb = django_db_models.TextField(null=True, blank=True)
    segment_name = django_db_models.TextField(null=True, blank=True)
    segment_description = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_segment"


class PcdbPIESField(django_db_models.Model):
    field_id = django_db_models.IntegerField(primary_key=True)
    segment_id = django_db_models.IntegerField(null=True, blank=True)
    reference_field_number = django_db_models.TextField(null=True, blank=True)
    field_name = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_field"


class PcdbPIESCode(django_db_models.Model):
    code_value_id = django_db_models.IntegerField(primary_key=True)
    code_value = django_db_models.TextField(null=True, blank=True)
    code_description = django_db_models.TextField(null=True, blank=True)
    code_format = django_db_models.TextField(null=True, blank=True)
    field_format = django_db_models.TextField(null=True, blank=True)
    source = django_db_models.TextField(null=True, blank=True)
    source_website_link = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_code"


class PcdbPIESEXPIGroup(django_db_models.Model):
    expi_group_id = django_db_models.IntegerField(primary_key=True)
    expi_group_code = django_db_models.TextField(null=True, blank=True)
    expi_group_description = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_expi_group"


class PcdbPIESEXPICode(django_db_models.Model):
    expi_code_id = django_db_models.IntegerField(primary_key=True)
    expi_code = django_db_models.TextField(null=True, blank=True)
    expi_code_description = django_db_models.TextField(null=True, blank=True)
    expi_group_id = django_db_models.IntegerField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_expi_code"


class PcdbPIESReferenceFieldCode(django_db_models.Model):
    reference_field_code_id = django_db_models.IntegerField(primary_key=True)
    field_id = django_db_models.IntegerField(null=True, blank=True)
    code_value_id = django_db_models.IntegerField(null=True, blank=True)
    expi_code_id = django_db_models.IntegerField(null=True, blank=True)
    reference_notes = django_db_models.TextField(null=True, blank=True)
    culture_id = django_db_models.CharField(max_length=16, null=True, blank=True)
    effective_date_time = django_db_models.DateTimeField(null=True, blank=True)
    end_date_time = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "pcdb_pies_reference_field_code"


class PcdbTerminologyFlat(django_db_models.Model):
    """
    Computed from the raw Pcdb* mirror tables above (see load_pcdb management command) -- one
    row per PCdb PartTerminologyID, with category/subcategory resolved, supersession walked to
    its terminal replacement, and ACES/PIES validity flags attached. This is the table the
    future part-classification pipeline reads from; the raw Pcdb* tables above are provenance,
    not meant to be queried directly by that pipeline.
    """

    part_terminology_id = django_db_models.IntegerField(primary_key=True)
    name = django_db_models.TextField()
    category_id = django_db_models.IntegerField(null=True, blank=True)
    category_name = django_db_models.TextField(null=True, blank=True)
    subcategory_id = django_db_models.IntegerField(null=True, blank=True)
    subcategory_name = django_db_models.TextField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    aliases = django_db_models.JSONField(default=list, blank=True)
    aces_valid = django_db_models.BooleanField()
    pies_valid = django_db_models.BooleanField()
    superseded_by = django_db_models.IntegerField(null=True, blank=True)
    is_active = django_db_models.BooleanField()

    class Meta:
        db_table = "pcdb_terminology_flat"
        indexes = [
            django_db_models.Index(fields=["category_id"], name="pcdb_term_flat_category_idx"),
            django_db_models.Index(fields=["is_active"], name="pcdb_term_flat_active_idx"),
        ]


# ---------------------------------------------------------------------------
# Product-line grouping (Stage 1 of the part-classification pipeline) -- see
# src/domain/title_mask.py and src/integrations/services/product_grouping.py.
# ---------------------------------------------------------------------------


class ProductGroup(django_db_models.Model):
    """
    A terminology-homogeneous grouping of MasterPart rows within one brand, found by an LLM
    proposing validated literal-substring match rules from a sample of masked-title residues,
    applied deterministically across the whole brand (see product_grouping.py: Stages B-F).
    group_key is a normalized form of display_name (lowercased), which is the canonical name the
    LLM assigned -- not necessarily the brand's real marketing name for the product line.
    """

    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="product_groups")
    group_key = django_db_models.TextField()
    display_name = django_db_models.TextField()
    method = django_db_models.CharField(max_length=16)  # ngram | prefix | both | llm | manual
    grouping_confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2)
    sku_count = django_db_models.IntegerField()

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "product_group"
        unique_together = ["brand", "group_key"]


class ProductGroupMember(django_db_models.Model):
    master_part = django_db_models.OneToOneField(
        MasterPart,
        on_delete=django_db_models.CASCADE,
        primary_key=True,
        related_name="product_group_membership",
    )
    group = django_db_models.ForeignKey(ProductGroup, on_delete=django_db_models.CASCADE, related_name="members")

    class Meta:
        db_table = "product_group_member"


class ProductLineTerminologyMap(django_db_models.Model):
    """
    Stage I: the PCdb classification decided for one ProductGroup (Stages G/H, see
    classification.py). One row per group -- a OneToOneField keyed on the group itself rather
    than a (brand_id, group_key) compound key, since ProductGroup already enforces that
    uniqueness and this avoids duplicating it.

    part_terminology_id is NULL when nothing could be determined (no retrieval candidates even
    after keyword-expansion, or the model legitimately found no good match) -- never guessed.
    splits is set when Stage H found the group's residues aren't actually one terminology; a
    split map is never auto-applied to MasterPart.part_terminology_id, only surfaced for review
    (see propagate_to_master_parts in classification.py).
    """

    group = django_db_models.OneToOneField(
        ProductGroup,
        on_delete=django_db_models.CASCADE,
        primary_key=True,
        related_name="terminology_map",
    )
    part_terminology_id = django_db_models.IntegerField(null=True, blank=True)
    confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2, default=0)
    source = django_db_models.CharField(max_length=32)  # gate | model | model_split | no_candidates | ...
    splits = django_db_models.JSONField(null=True, blank=True)
    reasoning = django_db_models.TextField(null=True, blank=True)
    reviewed_by = django_db_models.CharField(max_length=255, null=True, blank=True)
    reviewed_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "product_line_terminology_map"


class MLPartTerminologyClassification(django_db_models.Model):
    """
    Per-part PCdb terminology classification, produced by an offline two-stage pipeline
    (category/subcategory routing, then terminology pick within that subcategory) run by a
    standalone, Django-free script (scripts/qwen_classify_parts.py) against a self-hosted LLM on
    external hardware. That script connects to this database directly (raw SQL, not the Django
    ORM) and upserts rows here itself -- there is no separate export/import step.

    One row per MasterPart. Deliberately separate from ProductLineTerminologyMap, which is keyed
    on ProductGroup (a brand-level product line found by the grouped pipeline, see
    classification.py) -- this table is the independent per-part path, not derived from
    grouping, so the two are never conflated.

    category/subcategory are the model's own free-text pick from the PCdb taxonomy (stored
    verbatim, not FK'd, matching every other Pcdb-adjacent field in this file) -- kept alongside
    the final part_terminology_id so a bad Stage 2 result can be traced back to a Stage 1 routing
    miss (see the two-stage prototype's real findings: every wrong/null Stage 2 result this
    session traced to Stage 1 picking the wrong subcategory, not Stage 2 misreading a good
    candidate list).

    status distinguishes "the model looked and found nothing" (unclassifiable, with a reasoning
    string -- a real, useful answer) from "the pipeline itself failed" (error, with the exception/
    parse-failure text in reasoning) -- both get a row rather than silently having no row at all,
    so a bulk run's failures stay queryable instead of just being absences.
    """

    STATUS_CLASSIFIED = "classified"
    STATUS_UNCLASSIFIABLE = "unclassifiable"
    STATUS_ERROR = "error"

    master_part = django_db_models.OneToOneField(
        MasterPart,
        on_delete=django_db_models.CASCADE,
        primary_key=True,
        related_name="ml_terminology_classification",
    )
    status = django_db_models.CharField(max_length=16, default=STATUS_CLASSIFIED)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    subcategory = django_db_models.CharField(max_length=255, null=True, blank=True)
    stage1_confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2, null=True, blank=True)
    part_terminology_id = django_db_models.IntegerField(null=True, blank=True)
    stage2_confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2, null=True, blank=True)
    reasoning = django_db_models.TextField(null=True, blank=True)
    model_used = django_db_models.CharField(max_length=64, null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "ml_part_terminology_classification"


class ApiRateBucket(django_db_models.Model):
    """
    Fixed-window request counter, shared across processes, backing
    ``src.integrations.rate_limit``.

    Distributor rate limits are enforced per set of credentials (Turn 14: 5 GET/s, 5 000 GET/h,
    30 000 GET/day per client_id; 10 token requests/min per *IP*), but our workers run as several
    independent OS processes -- the nightly ``ingest_all_providers``, the 10-minute inventory
    delta cron, and ``process_pricing_sync_jobs`` can all be in flight at once. An in-process
    counter (what the ``ratelimit`` decorators gave us) therefore under-counts by however many
    processes are running, which is exactly the condition Turn 14 deactivates credentials for.
    Postgres is the one thing every worker already shares, so the counter lives here.

    One row per (scope, window). ``bucket_key`` embeds the window index -- e.g.
    ``t14:get:hour:<client_id_hash>:487321`` -- so a new window is a new row rather than an
    update race, and old rows are simply deleted once ``expires_at`` passes (see
    ``rate_limit.purge_expired``). ``limit_value`` is stored on the row so the whole
    check-and-increment is one atomic ``INSERT ... ON CONFLICT DO UPDATE ... WHERE`` statement
    (it is read back through ``EXCLUDED``); it is a property of the window, never of the row's
    history, so it is safe to overwrite on every hit.
    """

    bucket_key = django_db_models.CharField(max_length=255, unique=True)
    count = django_db_models.IntegerField(default=0)
    limit_value = django_db_models.IntegerField()
    expires_at = django_db_models.DateTimeField(db_index=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "api_rate_buckets"


class Turn14DropshipController(django_db_models.Model):
    """
    A Turn 14 dropship controller: the ruleset deciding whether a brand may ship direct from the
    manufacturer, and what that costs. Referenced by ``Turn14Items.dropship_controller_id``,
    which we have always stored and never resolved -- so dropship fees were invisible to landed
    cost. Fetched from GET /v1/dropship/{id}.

    ``charges`` is Turn 14's raw array of ``{range_start, range_end, charged_fee,
    charged_percent}`` bands: a fee applies to orders whose value falls in the band, either flat
    (``charged_fee``) or proportional (``charged_percent``). Kept as JSON rather than exploded
    into rows because we only ever evaluate a whole schedule against one order total.

    Global cache: one row per controller for every company, per Turn 14's model. Item id 0 is a
    sentinel for "no controller" and is never fetched.
    """

    external_id = django_db_models.CharField(max_length=32)
    charges = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_dropship_controllers"
        unique_together = ["external_id"]


class Turn14ItemShippingEstimate(django_db_models.Model):
    """
    Turn 14's estimated ground shipping cost for a single item, from
    GET /v1/shipping/item_estimation (flat -- confirmed 2026-08-25 to be 1000 rows/page, same as
    the brand-scoped variant, so swept flat rather than per-brand).

    Turn 14 is explicit that these are estimates -- good-faith numbers that can change at any
    time, excluding shipping promotions -- so treat them as a ranking and display input for
    landed cost, never as a quotable price. A real number for a real cart comes from
    POST /v1/quote.

    ``can_ship`` False means the item cannot go ground to the continental US at all (LTL
    freight, oversized, hazmat), in which case the min/average/max are null rather than zero.
    ``fees`` holds the raw surcharge array (residential, additional handling, large package...);
    entries may carry the string "Included" instead of an amount, which is why it stays JSON.
    """

    item_external_id = django_db_models.CharField(max_length=255)
    brand = django_db_models.ForeignKey(
        Turn14Brand, on_delete=django_db_models.CASCADE, related_name="item_shipping_estimates", null=True
    )

    can_ship = django_db_models.BooleanField(default=False)
    min_rate = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    average_rate = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    max_rate = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True)
    fees = django_db_models.JSONField(null=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_item_shipping_estimates"
        unique_together = ["item_external_id"]


class Turn14ShippingOption(django_db_models.Model):
    """
    Turn 14's available shipping service levels from GET /v1/shipping -- the account-wide
    "which carriers/methods can we ship with" reference list (e.g. "UPS Ground", "UPS Next Day
    Air"), not a per-item cost (that's Turn14ItemShippingEstimate, from the separate
    /v1/shipping/item_estimation endpoint). Small and static -- 50 rows measured live -- so one
    unpaginated request, same shape as Turn14Location. Part of Dan Ziegler's proposed Daily Full
    Sweep list; previously fetched live and ad hoc from orders/turn_14.py at quote time only,
    never cached.
    """

    external_id = django_db_models.CharField(max_length=32)
    transportation_name = django_db_models.CharField(max_length=255)
    carrier_name = django_db_models.CharField(max_length=255, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "turn14_shipping_options"
        unique_together = ["external_id"]


# Exact kg -> lb factor used by the published load-index charts.
KG_TO_LB = decimal.Decimal("2.20462")


class TireLoadIndex(django_db_models.Model):
    """
    Tire load index -> maximum load per tire.

    The standard (ISO 4000-1 / ETRTO / the same table Tire & Rim publishes) is defined in
    kilograms, so kilograms are the stored value and pounds are derived from them. Published
    lb charts disagree with each other by a pound or two because each rounds its own way --
    deriving lb from the canonical kg means our numbers are internally consistent and match
    whichever chart did the conversion the same way, instead of inheriting one chart's rounding.

    Load index is a code, not a quantity: 91 is 615 kg, 92 is 630 kg, and the steps are uneven
    (5 kg down low, 100 kg up top), so it can only ever be a lookup -- there is no formula.
    Covers 60-150, which spans passenger, light truck and the LT/commercial range we actually
    see in tire feeds; anything outside that is not something our catalog carries.

    Values verified against 35 published anchors across the range.
    """

    load_index = django_db_models.PositiveSmallIntegerField(primary_key=True)
    max_load_kg = django_db_models.PositiveIntegerField(
        help_text="Maximum load per tire in kilograms -- the canonical value from the standard.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tire_load_index"
        ordering = ["load_index"]
        constraints = [
            django_db_models.CheckConstraint(
                check=django_db_models.Q(max_load_kg__gt=0),
                name="tire_load_index_max_load_kg_positive",
            ),
        ]

    def __str__(self):
        return f"{self.load_index} ({self.max_load_kg} kg / {self.max_load_lb} lb)"

    @property
    def max_load_lb(self):
        """
        Pounds, derived from the canonical kilograms. Half-up rounding on the .5 case (Python's
        round() is half-to-even, which would turn 2.5 into 2) so this matches the published lb
        charts rather than drifting a pound below them.
        """
        return int((self.max_load_kg * KG_TO_LB).quantize(decimal.Decimal(1), rounding=decimal.ROUND_HALF_UP))


# Exact km/h -> mph factor used by the published speed-rating charts.
KMH_TO_MPH = decimal.Decimal("0.621371")


class TireSpeedRating(django_db_models.Model):
    """
    Tire speed symbol -> maximum sustained speed.

    km/h is the canonical value (the symbol is defined in km/h) and mph is derived from it, for
    the same reason kilograms are canonical on ``TireLoadIndex``: published mph charts disagree
    with each other, most visibly on P and Q, because each rounds its own conversion.

    ``sort_order`` is by speed, not alphabetically -- H (210 km/h) sits between U (200) and
    V (240), a historical accident of the symbol being assigned before the sequence was
    regularised. Any UI that orders speed ratings must order by this column; ordering by ``code``
    puts H in the middle of the low-speed letters and is simply wrong.

    ``max_speed_kmh`` NULL is the (Y) symbol: "above 300 km/h, consult the manufacturer". It is
    an open-ended rating, not a missing value, so it sorts last and has no derived mph.

    ZR and Z are deliberately absent. They are size-designation markers rather than speed
    symbols -- when a size reads e.g. 275/40ZR20, the actual rating is the letter in the service
    description (W, Y or (Y)), and storing ZR here would let a parser mistake the marker for a
    rating.
    """

    code = django_db_models.CharField(max_length=8, primary_key=True)
    max_speed_kmh = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="Maximum sustained speed in km/h. NULL means the open-ended (Y): above 300 km/h.",
    )
    sort_order = django_db_models.PositiveSmallIntegerField(
        unique=True,
        help_text="Ascending by speed, not alphabetical -- H falls between U and V.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "speed_rating"
        ordering = ["sort_order"]
        constraints = [
            django_db_models.CheckConstraint(
                check=django_db_models.Q(max_speed_kmh__gt=0) | django_db_models.Q(max_speed_kmh__isnull=True),
                name="speed_rating_max_speed_kmh_positive",
            ),
        ]

    def __str__(self):
        if self.max_speed_kmh is None:
            return f"{self.code} (above 300 km/h)"
        return f"{self.code} ({self.max_speed_kmh} km/h / {self.max_speed_mph} mph)"

    @property
    def max_speed_mph(self):
        """
        Miles per hour, derived from the canonical km/h. None for the open-ended (Y) -- there is
        no ceiling to convert. Half-up rounding, as on TireLoadIndex.max_load_lb.
        """
        if self.max_speed_kmh is None:
            return None
        return int((self.max_speed_kmh * KMH_TO_MPH).quantize(decimal.Decimal(1), rounding=decimal.ROUND_HALF_UP))


class TireLoadRange(django_db_models.Model):
    """
    Tire load range / load designation -> ply-rating equivalence.

    Two mutually exclusive vocabularies live in this one table, told apart by ``applies_to``:
    LT and ST tires carry letter codes A..N, while P-metric passenger tires carry SL or XL. A
    given tire is described by one vocabulary or the other, never both, so a lookup that doesn't
    filter on ``applies_to`` can match "E" against a passenger tire's designation and quietly
    return a light-truck row.

    ``ply_rating`` is a *strength equivalence* to historical bias-ply construction, not a count of
    physical layers -- a modern Load Range E radial is rated equivalent to a 10-ply bias tire
    while typically having two or three actual belts. Never present it to a user as a layer count.

    ``typical_max_psi`` is INDICATIVE ONLY and exists for display hints, nothing else. Per the
    Tire and Rim Association Year Book the same load range appears at different pressures
    depending on construction -- Load Range E shows up at both 65 and 80 psi -- so the real
    maximum pressure has to come per product from the tire's own data, and load capacity must
    never be computed from this column. It is null above Load Range H, where the Year Book
    stops publishing a single representative figure.

    ``aliases`` holds every other stamping for the same designation: XL is stamped RF, RD and
    REINFORCED, so a parser seeing any of those should resolve to the XL row.

    ``ply_rating`` is NULL for the passenger designations. SL, XL and LL express load capability
    through the load index, not through a bias-ply equivalence, so there is no number to state --
    the older seed's "4" for SL and XL was wrong.

    I, K and O are intentionally absent from the letter sequence -- the standard skips them
    because they read as 1, and 0 on a sidewall. A gap there is the standard, not missing data.
    """

    APPLIES_TO_LT_ST = "lt_st"
    APPLIES_TO_PASSENGER = "passenger"
    APPLIES_TO_CHOICES = [
        (APPLIES_TO_LT_ST, "LT / ST"),
        (APPLIES_TO_PASSENGER, "Passenger (P-metric)"),
    ]

    load_range = django_db_models.CharField(max_length=8, primary_key=True)
    ply_rating = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text=(
            "Bias-ply strength equivalence, not a count of physical layers. NULL for the "
            "passenger designations (SL/XL/LL), which express load capability through the load "
            "index rather than a ply equivalence -- they have no ply rating to state."
        ),
    )
    applies_to = django_db_models.CharField(max_length=16, choices=APPLIES_TO_CHOICES)
    typical_max_psi = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="Indicative only -- never derive load capacity from this. Use the product's own max pressure.",
    )
    aliases = pg_fields.ArrayField(
        django_db_models.TextField(),
        default=list,
        blank=True,
        help_text=(
            "Every alternate sidewall stamping for the same designation. XL alone is stamped RF, "
            "RD and REINFORCED, which is why this is a list rather than one alternate."
        ),
    )
    sort_order = django_db_models.PositiveSmallIntegerField(unique=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "load_range_ply"
        ordering = ["sort_order"]
        constraints = [
            django_db_models.CheckConstraint(
                # Literals, not the class constants above: a nested Meta body cannot see them.
                check=django_db_models.Q(applies_to__in=["lt_st", "passenger"]),
                name="load_range_ply_applies_to_valid",
            ),
            django_db_models.CheckConstraint(
                check=django_db_models.Q(ply_rating__gt=0),
                name="load_range_ply_ply_rating_positive",
            ),
        ]

    def __str__(self):
        return f"{self.load_range} ({self.ply_rating}-ply equivalent, {self.get_applies_to_display()})"


class TreadCategory(django_db_models.Model):
    """
    Tread category vocabulary -- the closed set a tire's primary category must come from.

    **There is no industry or regulatory standard for this.** Manufacturers label tires however
    they like, so this is our taxonomy and a product decision: renaming a code re-labels the
    whole catalogue. Treat the codes as stable identifiers and the labels as the only thing a UI
    ever renders.

    Three jobs, which is why it is a table and not a Python enum:
      1. the FK target for ``TireSpec.tread_category``, so a bad code cannot be written at all
      2. the constraint on the LLM enrichment response -- anything outside this set is rejected
         rather than repaired (see ``src.integrations.services.tire_enrichment``)
      3. facet labels and their ordering in search

    **Exactly one primary category per tire.** Season and capability are deliberately NOT
    modelled here; they live on ``TireSpec`` as independent nullable booleans (``is_3pmsf``,
    ``is_ms``, ``is_studdable``, ``is_run_flat``) because terrain and season are orthogonal -- an
    all-terrain tire can also be severe-snow certified, and a single-valued category cannot say
    both.
    """

    AXIS_TERRAIN = "terrain"
    AXIS_SEASON = "season"
    AXIS_PERFORMANCE = "performance"
    AXIS_SPECIAL = "special"
    # Powersports is its own axis rather than more terrain codes: a motocross tire and a mud-
    # terrain truck tire are both "aggressive off-road tread" and would collide in one vocabulary,
    # but nobody cross-shops them. Pairs with vehicle_class motorcycle / atv_utv on TireSpec.
    AXIS_POWERSPORTS = "powersports"
    AXIS_CHOICES = [
        (AXIS_TERRAIN, "Terrain"),
        (AXIS_SEASON, "Season"),
        (AXIS_PERFORMANCE, "Performance"),
        (AXIS_SPECIAL, "Special"),
        (AXIS_POWERSPORTS, "Powersports"),
    ]

    code = django_db_models.CharField(max_length=16, primary_key=True)
    label = django_db_models.CharField(
        max_length=64,
        help_text="What a UI renders. Never show the raw code to a customer.",
    )
    axis = django_db_models.CharField(max_length=16, choices=AXIS_CHOICES)
    sort_order = django_db_models.PositiveSmallIntegerField(
        unique=True,
        help_text="Facet ordering. Terrain first (10-60) because that is what truck buyers filter on.",
    )
    description = django_db_models.TextField(
        help_text="Shown to the enrichment model as the definition of the code, so edits here change classifications.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tread_category"
        ordering = ["sort_order"]
        constraints = [
            django_db_models.CheckConstraint(
                # Literals, not the class constants: a nested Meta body cannot see them.
                check=django_db_models.Q(axis__in=["terrain", "season", "performance", "special", "powersports"]),
                name="tread_category_axis_valid",
            ),
        ]

    def __str__(self):
        return f"{self.code} ({self.label})"


class WheelSpec(django_db_models.Model):
    """
    One wheel's dimensions and identity, resolved from every source that describes it.

    The counterpart to :class:`TireSpec`, and deliberately not the same shape, because wheels reach
    us in a fundamentally better state than tires did. Nothing in the catalog carried a tire's
    tread depth or load range as a field -- all of it had to be read out of distributor titles by a
    parser and an LLM. Wheels arrive with the numbers already structured: 51,097 master parts sit
    behind ``wheelpros_parts``, ``thewheelgroup_parts``, ``vossen_parts`` or
    ``elitewheels_part_wheels``, each publishing diameter, width, bolt pattern, offset and bore as
    their own columns, and the feed states outright that the row is a wheel. So the LLM is not the
    author of this table; it is the fallback for the parts no feed describes, and the normaliser
    for the few fields that are genuinely prose.

    **Bolt patterns are stored in millimetres and nothing else.** The feeds publish both units in
    one column -- Wheel Pros writes ``6X5.5`` and ``6X135`` on adjacent rows, meaning a 139.7 mm
    circle and a 135 mm circle -- and a wheel matched to the wrong circle is a part that will not
    bolt to the car. ``src.domain.wheel_size`` converts and canonicalises; the display string the
    source used is kept alongside because that is what a customer searches for.

    ``bolt_circle_mm`` is NULL and ``is_blank_drilled`` True for undrilled wheels. That is a real
    product sold to be drilled to order, not missing data, and the distinction has to survive into
    fitment: a blank fits nothing until it is machined, so it must never fall through a
    "pattern unknown, show it anyway" branch.

    ``master_part`` is a OneToOne rather than the PK itself, per the surrogate-key convention the
    rest of this module follows.
    """

    CONSTRUCTION_CAST = "cast"
    CONSTRUCTION_FLOW_FORMED = "flow_formed"
    CONSTRUCTION_FORGED = "forged"
    CONSTRUCTION_STEEL = "steel"
    CONSTRUCTION_MULTI_PIECE = "multi_piece"
    CONSTRUCTION_CHOICES = [
        (CONSTRUCTION_CAST, "Cast"),
        (CONSTRUCTION_FLOW_FORMED, "Flow formed"),
        (CONSTRUCTION_FORGED, "Forged"),
        (CONSTRUCTION_STEEL, "Steel"),
        (CONSTRUCTION_MULTI_PIECE, "Multi piece"),
    ]

    # Deliberately the same vocabulary as TireSpec, repeated rather than imported because TireSpec
    # is declared further down this module. A customer filtering a wheels-and-tires result set by
    # vehicle should get one list of options, not two that disagree on what a truck is; the
    # ``test_wheel_and_tire_vehicle_classes_agree`` test fails if these ever drift apart.
    VEHICLE_CLASS_CHOICES = [
        ("passenger", "Passenger"),
        ("light_truck", "Light truck"),
        ("trailer", "Trailer"),
        ("commercial", "Commercial"),
        ("motorcycle", "Motorcycle"),
        ("atv_utv", "ATV / UTV"),
    ]

    SPEC_SOURCE_FEED = "feed"
    SPEC_SOURCE_PARSER = "parser"
    SPEC_SOURCE_CATALOG = "catalog"
    SPEC_SOURCE_CHOICES = [
        (SPEC_SOURCE_FEED, "Distributor feed (structured)"),
        (SPEC_SOURCE_PARSER, "Parsed from titles"),
        (SPEC_SOURCE_CATALOG, "External catalog"),
    ]

    master_part = django_db_models.OneToOneField(
        MasterPart,
        on_delete=django_db_models.CASCADE,
        related_name="wheel_spec",
    )

    # ---- dimensions, from src.domain.wheel_size ------------------------------------------------
    diameter_in = django_db_models.DecimalField(max_digits=4, decimal_places=2)
    width_in = django_db_models.DecimalField(max_digits=4, decimal_places=2)
    size_display = django_db_models.CharField(max_length=32, db_index=True, help_text='As published: "20x9".')

    bolt_lug_count = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    bolt_circle_mm = django_db_models.DecimalField(
        max_digits=6,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="Always millimetres. Inch patterns are converted and snapped to the standard they spell.",
    )
    bolt_pattern_display = django_db_models.CharField(
        max_length=24,
        null=True,
        blank=True,
        help_text='The source spelling, kept for search: a Jeep owner types "6x5.5", not "6x139.7".',
    )
    # A second pattern means the wheel is drilled twice and fits two vehicles. Two nullable column
    # pairs rather than a child table: no wheel in ~60,000 SKUs across four feeds has three.
    bolt_lug_count_2 = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    bolt_circle_mm_2 = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    bolt_pattern_2_display = django_db_models.CharField(max_length=24, null=True, blank=True)
    is_blank_drilled = django_db_models.BooleanField(
        default=False,
        help_text="Undrilled, machined to order. Fits nothing as shipped -- must not be treated as 'pattern unknown'.",
    )

    offset_mm = django_db_models.SmallIntegerField(
        null=True,
        blank=True,
        help_text="Signed. Zero is a real and common value, not an absence.",
    )
    backspacing_in = django_db_models.DecimalField(
        max_digits=4,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="The off-road way of stating the same thing. Converting needs the width, so both are kept.",
    )
    center_bore_mm = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    load_rating_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    weight_lb = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)

    # ---- identity ------------------------------------------------------------------------------
    model_name = django_db_models.CharField(max_length=255, null=True, blank=True, db_index=True)
    sub_model = django_db_models.CharField(max_length=255, null=True, blank=True)
    style_number = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="The manufacturer's own style id (Wheel Pros 'display_style_no', TWG 'style_number').",
    )
    finish = django_db_models.CharField(
        max_length=128, null=True, blank=True, help_text='As published: "SATIN BLACK BRIGHT MACH FACE".'
    )
    finish_family = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        db_index=True,
        help_text="The normalised bucket a customer filters on: black, machined, chrome, bronze...",
    )
    construction = django_db_models.CharField(max_length=16, choices=CONSTRUCTION_CHOICES, null=True, blank=True)
    material = django_db_models.CharField(max_length=32, null=True, blank=True)
    vehicle_class = django_db_models.CharField(max_length=16, choices=VEHICLE_CLASS_CHOICES, null=True, blank=True)

    is_beadlock = django_db_models.BooleanField(null=True, blank=True)
    is_dually = django_db_models.BooleanField(null=True, blank=True)
    tpms_compatible = django_db_models.BooleanField(null=True, blank=True)
    lug_seat = django_db_models.CharField(
        max_length=24, null=True, blank=True, help_text="Conical / ball / flat. Wrong seat means the lug will not hold."
    )

    # ---- capability and positioning ------------------------------------------------------------
    # Mostly NULL against the Wheel Pros feed, which publishes none of it. The columns exist now
    # because the detail card has a fixed shape -- a client renders the row and blanks a null --
    # and because The Wheel Group already publishes warranties, lug seat and TPMS for its 2,072
    # wheels. Adding them later would mean a second migration and a second pass over the card.
    tier = django_db_models.CharField(
        max_length=16,
        choices=[("budget", "Budget"), ("mid", "Mid"), ("premium", "Premium"), ("flagship", "Flagship")],
        null=True,
        blank=True,
    )
    style_tags = pg_fields.ArrayField(
        django_db_models.TextField(),
        default=list,
        blank=True,
        help_text='What the wheel is for, as pills: ["Off-road", "Truck"].',
    )
    piece_count = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="1-piece cast, or a 2/3-piece bolt-together. Read from the '3PC' marker brands put in the name.",
    )
    max_psi = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="Beadlock rings have a torque/pressure limit. Meaningless on a normal wheel -- hide it there.",
    )
    is_simulated_beadlock = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text="Looks like a beadlock, does not clamp the bead. Distinct from is_beadlock and not interchangeable.",
    )
    is_hub_centric = django_db_models.BooleanField(null=True, blank=True)
    is_directional = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text="Sold as left and right. Ordering four of one hand is a returns problem, so it belongs on the card.",
    )

    # ---- ownership -------------------------------------------------------------------------------
    # Two warranties, because wheels warrant the casting and the coating separately and the second
    # is much the shorter. It is a real differentiator between a $200 and a $400 wheel, so folding
    # them into one field would throw away the distinction a buyer is paying for.
    structural_warranty = django_db_models.CharField(max_length=64, null=True, blank=True)
    finish_warranty = django_db_models.CharField(max_length=64, null=True, blank=True)

    # ---- fitment hardware ------------------------------------------------------------------------
    lug_thread_size = django_db_models.CharField(
        max_length=24, null=True, blank=True, help_text="M14 x 1.5, 1/2-20. Wrong thread will not start."
    )
    hub_rings = django_db_models.CharField(
        max_length=24,
        null=True,
        blank=True,
        help_text="included / required / not_needed. 'Required' and absent are very different at fitting time.",
    )
    caps_included = django_db_models.BooleanField(null=True, blank=True)
    lugs_included = django_db_models.BooleanField(null=True, blank=True)

    search_aliases = pg_fields.ArrayField(django_db_models.TextField(), default=list, blank=True)

    # ---- provenance ----------------------------------------------------------------------------
    # A (source, id) pair rather than a foreign key per feed. There are already four wheel feeds
    # and each is a scrape landing zone that may be truncated and reloaded; four nullable FKs would
    # be four columns that are NULL 75% of the time and four cascade paths to reason about.
    spec_source = django_db_models.CharField(
        max_length=16, choices=SPEC_SOURCE_CHOICES, default=SPEC_SOURCE_PARSER, db_index=True
    )
    source_feed = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        db_index=True,
        help_text="Which feed supplied the dimensions: wheelpros, thewheelgroup, vossen, elitewheels, tdg.",
    )
    source_external_id = django_db_models.CharField(max_length=128, null=True, blank=True)
    size_disputed = django_db_models.BooleanField(
        default=False,
        help_text="The feed and the title disagree on a dimension. Written anyway; review it.",
    )

    llm_confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2, null=True, blank=True)
    llm_reason = django_db_models.TextField(null=True, blank=True)
    llm_model_used = django_db_models.CharField(max_length=64, null=True, blank=True)
    enriched_at = django_db_models.DateTimeField(default=timezone.now)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheel_specs"
        indexes = [
            # The fitment query: "what fits a 5x114.3 hub at 18 inches".
            django_db_models.Index(fields=["bolt_lug_count", "bolt_circle_mm"], name="wheel_specs_bolt_idx"),
            django_db_models.Index(fields=["diameter_in", "width_in"], name="wheel_specs_size_idx"),
            django_db_models.Index(fields=["model_name"], name="wheel_specs_model_name_idx"),
        ]
        constraints = [
            django_db_models.CheckConstraint(
                check=django_db_models.Q(diameter_in__gt=0) & django_db_models.Q(width_in__gt=0),
                name="wheel_specs_dimensions_positive",
            ),
            django_db_models.CheckConstraint(
                # A wheel is always at least as tall as it is wide. The reverse pair is a
                # transposed read, which is the failure mode the tire table has the same guard for.
                check=django_db_models.Q(width_in__lte=django_db_models.F("diameter_in")),
                name="wheel_specs_width_not_over_diameter",
            ),
            django_db_models.CheckConstraint(
                # Blanks have no circle, and anything with a circle is not blank. Without this a
                # half-written row could claim both and reach fitment as a universal fit.
                check=~django_db_models.Q(is_blank_drilled=True) | django_db_models.Q(bolt_circle_mm__isnull=True),
                name="wheel_specs_blank_has_no_circle",
            ),
        ]

    def __str__(self) -> str:
        return "{} {} {}".format(self.size_display, self.bolt_pattern_display or "blank", self.model_name or "")


class TireSpec(django_db_models.Model):
    """
    Everything we know about one tire SKU, keyed to the ``MasterPart`` it describes.

    Three sources feed this table and they are not interchangeable. **Precedence when writing is
    distributor structured field -> parser -> LLM**; the model only ever fills what the other two
    cannot, and is explicitly forbidden from returning anything in the size block (see the system
    prompt in ``src.integrations.services.tire_enrichment``). The column comments below say which
    tier owns each field, because that is the thing a future writer will get wrong.

    ``master_part`` is a OneToOne rather than the PK itself, per the surrogate-key convention the
    rest of this module follows -- but the uniqueness is what makes the enrichment job
    re-runnable, since the upsert conflict target is that column.

    Sizes are the source of truth for search: ``overall_diameter_in`` and ``rim_diameter_in`` are
    what a fitment query filters on, which is precisely why they come from
    ``src.domain.tire_size`` and never from a model's recall. Note ``overall_diameter_in`` is
    nominal when ``notation == 'numeric'`` -- that notation carries no aspect ratio at all.

    Nullable booleans mean **unknown**, never false. ``is_3pmsf`` in particular is a
    certification with legal weight in some jurisdictions: NULL is written whenever the model was
    not confident, and any consumer (including the search index) must omit the field rather than
    coerce it to false.
    """

    VEHICLE_CLASS_PASSENGER = "passenger"
    VEHICLE_CLASS_LIGHT_TRUCK = "light_truck"
    VEHICLE_CLASS_TRAILER = "trailer"
    VEHICLE_CLASS_COMMERCIAL = "commercial"
    VEHICLE_CLASS_MOTORCYCLE = "motorcycle"
    VEHICLE_CLASS_ATV_UTV = "atv_utv"
    VEHICLE_CLASS_CHOICES = [
        (VEHICLE_CLASS_PASSENGER, "Passenger"),
        (VEHICLE_CLASS_LIGHT_TRUCK, "Light truck"),
        (VEHICLE_CLASS_TRAILER, "Trailer"),
        (VEHICLE_CLASS_COMMERCIAL, "Commercial"),
        (VEHICLE_CLASS_MOTORCYCLE, "Motorcycle"),
        (VEHICLE_CLASS_ATV_UTV, "ATV / UTV"),
    ]

    TIER_BUDGET = "budget"
    TIER_MID = "mid"
    TIER_PREMIUM = "premium"
    TIER_FLAGSHIP = "flagship"
    TIER_CHOICES = [
        (TIER_BUDGET, "Budget"),
        (TIER_MID, "Mid"),
        (TIER_PREMIUM, "Premium"),
        (TIER_FLAGSHIP, "Flagship"),
    ]

    SPEC_SOURCE_PARSER = "parser"
    SPEC_SOURCE_SIMPLETIRE = "simpletire"
    SPEC_SOURCE_TDG = "tdg"
    # Ordered by precedence, best first. Where two catalogs describe the same tire SimpleTire wins:
    # measured against 10,740 tires carried by both, it has materially better coverage on every
    # shared field (tread depth present on 1,703 rows where TDG is silent against 3 the other way,
    # rim widths 3,508 against 6) and finer precision where both answer -- TDG rounds tread depth
    # to whole 32nds, SimpleTire does not. TDG is not worse, it is thinner; it earns its place by
    # reaching 8,656 tires SimpleTire never had, and by carrying fields SimpleTire lacks entirely.
    SPEC_SOURCE_CHOICES = [
        (SPEC_SOURCE_PARSER, "Parser"),
        (SPEC_SOURCE_SIMPLETIRE, "SimpleTire catalog"),
        (SPEC_SOURCE_TDG, "TDG catalog"),
    ]

    NOISE_QUIET = "quiet"
    NOISE_MODERATE = "moderate"
    NOISE_LOUD = "loud"
    NOISE_CHOICES = [
        (NOISE_QUIET, "Quiet"),
        (NOISE_MODERATE, "Moderate"),
        (NOISE_LOUD, "Loud"),
    ]

    master_part = django_db_models.OneToOneField(
        MasterPart,
        on_delete=django_db_models.CASCADE,
        related_name="tire_spec",
    )

    # ---- from src.domain.tire_size (source of truth for size) --------------------------------
    notation = django_db_models.CharField(
        max_length=16,
        help_text="metric / flotation / numeric. Read this before treating overall_diameter_in as exact.",
    )
    service_type = django_db_models.CharField(max_length=8, null=True, blank=True)
    section_width_mm = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    aspect_ratio = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    section_width_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    overall_diameter_in = django_db_models.DecimalField(
        max_digits=4,
        decimal_places=1,
        help_text="Computed for metric, stated for flotation, NOMINAL for numeric.",
    )
    construction = django_db_models.CharField(max_length=4, null=True, blank=True)
    rim_diameter_in = django_db_models.DecimalField(max_digits=4, decimal_places=1)
    load_index = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    load_index_dual = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    speed_rating = django_db_models.CharField(max_length=8, null=True, blank=True)
    load_range = django_db_models.CharField(max_length=8, null=True, blank=True)
    size_display = django_db_models.CharField(max_length=64)

    # ---- resolved from the lookup tables (TireLoadIndex / TireSpeedRating / TireLoadRange) ----
    # Denormalized so search and PDP reads don't join three tables per tire. Recomputed on every
    # enrichment run, so a correction to a lookup table propagates on the next pass.
    max_load_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    max_speed_mph = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    ply_rating = django_db_models.PositiveSmallIntegerField(null=True, blank=True)

    # ---- from the LLM -------------------------------------------------------------------------
    model_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    sub_model = django_db_models.CharField(max_length=255, null=True, blank=True)
    tread_category = django_db_models.ForeignKey(
        TreadCategory,
        on_delete=django_db_models.PROTECT,
        null=True,
        blank=True,
        related_name="tire_specs",
        db_column="tread_category",
        to_field="code",
    )
    # A second category slot, because one FK cannot hold what the taxonomy actually says. Our
    # ``tread_category`` rows carry an ``axis`` -- season, terrain, performance, special -- and a
    # real tire has a value on more than one of them: a summer UHP tire is UHP on the performance
    # axis and SUMMER on the season axis, and picking one throws the other away. Measured against
    # 22,155 SimpleTire-matched rows, 4,860 of the apparent category "disagreements" were exactly
    # this -- both sides right, on different axes -- against 982 genuine contradictions.
    #
    # Constrained to the four season codes by ``tire_specs_season_category_valid`` below -- a
    # CHECK cannot consult ``tread_category.axis``, so the codes are repeated there literally.
    # ``tread_category`` holds whichever other axis best describes the tire.
    season_category = django_db_models.ForeignKey(
        TreadCategory,
        on_delete=django_db_models.PROTECT,
        null=True,
        blank=True,
        related_name="tire_specs_by_season",
        db_column="season_category",
        to_field="code",
        help_text="ALL_SEASON / ALL_WEATHER / SUMMER / WINTER. Independent of tread_category.",
    )
    vehicle_class = django_db_models.CharField(max_length=16, choices=VEHICLE_CLASS_CHOICES, null=True, blank=True)
    # Arrays rather than JSON (the convention elsewhere in this module) because both are searched
    # by containment and fed straight into the search index as multi-value facets; a JSON blob
    # would need casting at every read and cannot take a GIN index usefully.
    search_aliases = pg_fields.ArrayField(
        django_db_models.TextField(),
        default=list,
        blank=True,
        help_text="What a customer would type: short forms, misspellings, distributor abbreviations.",
    )
    use_case_tags = pg_fields.ArrayField(django_db_models.TextField(), default=list, blank=True)
    tier = django_db_models.CharField(max_length=16, choices=TIER_CHOICES, null=True, blank=True)
    noise_level = django_db_models.CharField(max_length=16, choices=NOISE_CHOICES, null=True, blank=True)
    # NULL means unknown on every flag below -- see the class docstring. is_3pmsf especially.
    is_3pmsf = django_db_models.BooleanField(null=True, blank=True)
    is_ms = django_db_models.BooleanField(null=True, blank=True)
    is_run_flat = django_db_models.BooleanField(null=True, blank=True)
    is_studdable = django_db_models.BooleanField(null=True, blank=True)
    has_reinforced_sidewall = django_db_models.BooleanField(null=True, blank=True)

    # ---- from distributor structured fields where available ----------------------------------
    tread_depth_32nds = django_db_models.DecimalField(
        max_digits=5,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="Decimal, not whole 32nds: 26% of published tread depths are fractional (7.2, 6.3).",
    )
    max_psi = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="Per tire, from the product's own data. NEVER derived from load range.",
    )
    rim_width_min_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    rim_width_max_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    utqg_treadwear = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    utqg_traction = django_db_models.CharField(max_length=4, null=True, blank=True)
    utqg_temperature = django_db_models.CharField(max_length=4, null=True, blank=True)

    # ---- from a manufacturer-grade catalog (SimpleTire) ---------------------------------------
    # Nothing above these can supply them: no distributor feed we ingest carries a tread depth,
    # a UTQG grade or a rim-width range, and none of them are encoded in the sidewall string, so
    # the parser cannot either. They arrive only from a matched catalog row.
    sidewall_style = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text="Blackwall, Whitewall, Outlined White Lettering, Raised White Lettering.",
    )
    is_tubeless = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text=(
            "Split out of the same source field as sidewall_style, which conflates appearance "
            "with construction -- 'Blackwall' and 'Tube-Type' arrive in one column and are two "
            "different facts about a tire."
        ),
    )
    tread_design = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        help_text="Asymmetrical, Symmetrical or Directional -- affects whether a tire can be rotated freely.",
    )
    mileage_warranty_miles = django_db_models.PositiveIntegerField(null=True, blank=True)
    commercial_position = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        help_text="Steer, Drive, Trailer or All Position. Commercial tires only.",
    )
    tire_weight_lb = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    oe_marking = django_db_models.CharField(
        max_length=128,
        null=True,
        blank=True,
        help_text=(
            "Original-equipment homologation codes, as published: 'N0 - Porsche', 'MO - "
            "Mercedes-Benz', 'AO - Audi'. A tire can carry more than one, comma separated. "
            "Nothing else in the catalog records this, and it is the difference between a tire "
            "that fits a car and one the manufacturer approved for it."
        ),
    )

    # ---- provenance ---------------------------------------------------------------------------
    # ---- provenance of the catalog block ------------------------------------------------------
    simpletire_sku = django_db_models.ForeignKey(
        "SimpleTireSku",
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="tire_specs",
        help_text=(
            "The catalog row the spec block came from. SET_NULL rather than PROTECT: the scrape "
            "table is a landing zone that may be re-crawled or truncated, and losing the pointer "
            "must not take the specs with it."
        ),
    )
    simpletire_match_tier = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text=(
            "How the row was matched: 1 = brand + part number, 2 = part number + agreeing size, "
            "3 = brand + model + size. Stored so a tier that later proves unsafe can be retracted "
            "without re-deriving every match."
        ),
    )
    simpletire_synced_at = django_db_models.DateTimeField(
        null=True,
        blank=True,
        help_text="When the catalog values were last copied in. Compare against the SKU's updated_at to find rows a re-crawl has moved on from.",
    )
    tdg_product = django_db_models.ForeignKey(
        "TdgProduct",
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="tire_specs",
        help_text="The TDG row merged into this spec. A tire can be described by both catalogs.",
    )
    tdg_match_tier = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    tdg_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    spec_source = django_db_models.CharField(
        max_length=16,
        default="parser",
        choices=[("parser", "Parser"), ("simpletire", "SimpleTire catalog"), ("tdg", "TDG catalog")],
        db_index=True,
        help_text=(
            "Who owns the size block on this row. 'simpletire' means a matched catalog row "
            "supplied it and reparse_tire_sizes must leave it alone -- without this flag the "
            "next parser fix would silently overwrite authoritative data with a derived guess."
        ),
    )
    llm_confidence = django_db_models.DecimalField(max_digits=3, decimal_places=2, null=True, blank=True)
    llm_reason = django_db_models.TextField(null=True, blank=True)
    llm_model_used = django_db_models.CharField(max_length=64, null=True, blank=True)
    size_disputed = django_db_models.BooleanField(
        default=False,
        help_text="Parser and model disagree, or two providers describe different sizes. Specs are written anyway; review them.",
    )
    category_reconciled = django_db_models.BooleanField(
        default=False,
        help_text="tread_category was overwritten by the per-model majority vote rather than this SKU's own answer.",
    )
    enriched_at = django_db_models.DateTimeField(default=timezone.now)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tire_specs"
        indexes = [
            # The fitment query: "what fits a 18" rim at 33" tall".
            django_db_models.Index(fields=["rim_diameter_in", "overall_diameter_in"], name="tire_specs_diameter_idx"),
            django_db_models.Index(fields=["size_display"], name="tire_specs_size_display_idx"),
            # Drives the reconciliation pass's per-model vote and the review queue.
            django_db_models.Index(fields=["model_name"], name="tire_specs_model_name_idx"),
            django_db_models.Index(fields=["tread_category"], name="tire_specs_tread_category_idx"),
        ]
        constraints = [
            django_db_models.CheckConstraint(
                # season_category is a second axis, not a second guess at tread_category: only a
                # season code belongs in it. The FK guarantees the code exists; this guarantees
                # it is the right kind.
                check=django_db_models.Q(season_category__isnull=True)
                | django_db_models.Q(season_category__in=["ALL_SEASON", "ALL_WEATHER", "SUMMER", "WINTER"]),
                name="tire_specs_season_category_valid",
            ),
            django_db_models.CheckConstraint(
                check=django_db_models.Q(overall_diameter_in__gt=0),
                name="tire_specs_overall_diameter_positive",
            ),
            django_db_models.CheckConstraint(
                check=django_db_models.Q(rim_diameter_in__gt=0),
                name="tire_specs_rim_diameter_positive",
            ),
            django_db_models.CheckConstraint(
                # A tire is always taller than the wheel it mounts on. Cheap tripwire against a
                # transposed pair reaching the table.
                check=django_db_models.Q(overall_diameter_in__gt=django_db_models.F("rim_diameter_in")),
                name="tire_specs_taller_than_rim",
            ),
        ]

    def __str__(self):
        return f"{self.size_display} {self.model_name or '(unidentified)'}"


class FacetConfig(django_db_models.Model):
    """
    Which facets a search mode exposes, in what order, with what labels and widgets.

    The server owns this so the FE's facet rail changes without a client deploy: reordering
    ``tread_category`` above ``rim_diameter_in``, relabelling ``MT`` from "MT" to "Mud terrain",
    or collapsing a long list after 8 entries are all data edits here, not releases.

    ``field`` **must be a filterable attribute of that mode's index** -- a facet the index cannot
    facet on returns nothing and looks like empty inventory. For tire mode that means
    ``src.search.tires_index.FILTERABLE_ATTRIBUTES``; the search service validates it on load
    rather than trusting the row.

    ``value_labels`` maps raw index values to display text (``{"MT": "Mud terrain"}``). It is
    deliberately not a FK to ``tread_category``: most facet fields are not categories at all, and
    a single JSON column beats a per-field lookup table for every one of them. A field whose
    vocabulary already lives in a table (``tread_category``, ``load_range``, ``speed_rating``,
    ``providers``) is labelled from that table by the search service and left NULL here, so the
    two can never drift; an entry here still wins.

    **Visibility is data, not client code.** A facet that cannot discriminate is worse than no
    facet: "Service type" listing one value, or "Overall diameter" spanning 14.7"-37.4" because
    nothing has scoped it, both read as a broken control. ``min_distinct_values``,
    ``requires_filter_on`` and ``requires_true_value`` express those conditions here, so the rail
    tightens or loosens without a client deploy -- the whole reason this table exists.
    """

    MODE_TIRE = "tire"
    MODE_WHEEL = "wheel"
    MODE_PART = "part"
    MODE_CHOICES = [(MODE_TIRE, "Tire"), (MODE_WHEEL, "Wheel"), (MODE_PART, "Part")]

    WIDGET_MULTISELECT = "multiselect"
    WIDGET_RANGE = "range"
    WIDGET_TOGGLE = "toggle"
    WIDGET_CHOICES = [
        (WIDGET_MULTISELECT, "Multi-select"),
        (WIDGET_RANGE, "Range"),
        (WIDGET_TOGGLE, "Toggle"),
    ]

    # How the values inside one facet are ordered. Popularity is the right default for an
    # open-ended list (brands), and wrong for anything with an inherent order: wheel sizes read
    # 15, 16, 17, 18 or they read as noise, and speed ratings are only meaningful in speed order
    # (H is 130 mph and sits between U and V, so alphabetical is not a neutral choice, it is a
    # wrong one).
    VALUE_ORDER_COUNT = "count"
    VALUE_ORDER_NUMERIC = "numeric"
    VALUE_ORDER_VOCABULARY = "vocabulary"
    VALUE_ORDER_CHOICES = [
        (VALUE_ORDER_COUNT, "Most results first"),
        (VALUE_ORDER_NUMERIC, "Numeric, ascending"),
        (VALUE_ORDER_VOCABULARY, "The reference table's own order"),
    ]

    mode = django_db_models.CharField(max_length=16, choices=MODE_CHOICES)
    field = django_db_models.CharField(max_length=64)
    label = django_db_models.CharField(max_length=64)
    widget = django_db_models.CharField(max_length=16, choices=WIDGET_CHOICES)
    sort_order = django_db_models.PositiveSmallIntegerField()
    collapse_after = django_db_models.PositiveSmallIntegerField(
        default=8,
        help_text="Show this many values before a 'show more' control.",
    )
    unit = django_db_models.CharField(max_length=16, null=True, blank=True)
    value_labels = django_db_models.JSONField(
        null=True,
        blank=True,
        help_text='Raw index value -> display text, e.g. {"MT": "Mud terrain"}.',
    )
    value_order = django_db_models.CharField(
        max_length=16,
        choices=VALUE_ORDER_CHOICES,
        default=VALUE_ORDER_COUNT,
        help_text="How to order the values inside this facet.",
    )
    min_distinct_values = django_db_models.PositiveSmallIntegerField(
        default=1,
        help_text=(
            "Hide the facet unless the result set has at least this many distinct values. 2 means "
            "'only when it can actually split the results' -- a one-value filter is a dead control."
        ),
    )
    requires_filter_on = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text=(
            "Render only once this other field is filtered. Overall diameter is the case: "
            "unscoped it spans lawn tires to 37s and means nothing; scoped to one wheel size it "
            "is the most useful control on the rail."
        ),
    )
    # Measured 2026-08-31: 9,471 tires are rated 3PMSF, 5 are known not to be, and 38,179 are
    # unknown. So the flag is real data, not an empty column -- the facet does appear, on winter
    # and all-terrain result sets, and is absent from the rest. That is the rule working.
    requires_true_value = django_db_models.BooleanField(
        default=False,
        help_text=(
            "Toggle facets: render only when some row in the result set is actually true. Keeps "
            "3PMSF hidden while that certification is unknown catalog-wide, instead of offering a "
            "filter that empties the page."
        ),
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "facet_config"
        unique_together = [["mode", "field"]]
        ordering = ["mode", "sort_order"]
        constraints = [
            django_db_models.CheckConstraint(
                # Literals, not the class constants: a nested Meta body cannot see them.
                check=django_db_models.Q(widget__in=["multiselect", "range", "toggle"]),
                name="facet_config_widget_valid",
            ),
            django_db_models.CheckConstraint(
                check=django_db_models.Q(value_order__in=["count", "numeric", "vocabulary"]),
                name="facet_config_value_order_valid",
            ),
        ]

    def __str__(self):
        return f"{self.mode}.{self.field} ({self.widget})"


class SimpleTireSku(django_db_models.Model):
    """
    One purchasable tire SKU exactly as simpletire.com publishes it -- a competitor-catalog
    snapshot, deliberately **not** joined to ``MasterPart`` or ``TireSpec``.

    Flat on purpose. Brand and product-line columns repeat on every SKU row because this table is
    a scrape landing zone, not a catalog: nothing in the app reads it yet, and the one question it
    has to answer cheaply ("what does SimpleTire list, at what price, in what size") is a single
    filter over one table. Normalize it later, from this data, if a consumer ever needs to.

    Where the values come from
    --------------------------
    SimpleTire renders its PDP from ``GET /api/product-detail``, which returns JSON -- the HTML
    page merely embeds the same payload in the React flight stream. So this table is populated
    from the JSON, and "parsing the page" means parsing that object, not the markup. Three blocks
    of it matter, and ``src.integrations.services.simpletire`` maps them here:

    ``siteProductLine``             brand + model, identical across every SKU of a line
    ``siteProductLineSizeDetail``   the *selected* SKU: price, stock, scores, fees
    ``siteProductSpecs``            the *selected* SKU's spec sheet -- load index, UTQG, weight...

    The spec sheet is per-SKU, not per-model: 265/70R18 and 225/65R16 of the same tire report
    different load indexes, weights and overall diameters. That is why the crawler issues one
    request per size rather than one per model, and why every ``spec_*`` column below is a
    property of this row alone.

    Typed columns vs. raw blobs
    ---------------------------
    Every typed column is a parse of a display string SimpleTire chose for humans
    (``'2756 lbs (116)'``, ``'460AA'``, ``'32.6"'``). Those strings are not a contract and will
    drift, so the untouched source objects are kept in ``raw_specs`` / ``raw_size`` /
    ``raw_size_detail`` / ``raw_product_line``. **A parser fix must never require a re-crawl** --
    re-derive the columns from the blobs instead.

    NULL means "SimpleTire did not publish it". Never 0, never False. ``spec_is_3pmsf`` in
    particular is a certification claim: a missing spec line is unknown, not "not certified".

    Prices are integer cents, as the API sends them. Do not introduce a float here.

    ``item_id`` is SimpleTire's own SKU id and the natural key -- the upsert conflict target,
    which is what makes a resumed or repeated crawl idempotent.
    """

    # ---- identity -----------------------------------------------------------------------------
    item_id = django_db_models.BigIntegerField(
        unique=True,
        help_text="SimpleTire's SKU id (siteProductLineSizeDetail.id). Natural key; upsert target.",
    )
    part_number = django_db_models.CharField(
        max_length=255,
        null=True,
        blank=True,
        db_index=True,
        help_text="Manufacturer part number / MPN as SimpleTire lists it. Not unique: two brands can collide.",
    )
    product_line_id = django_db_models.IntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text="SimpleTire's model id. Shared by every SKU of the same tire model.",
    )

    # ---- provenance: exactly what was requested to produce this row ----------------------------
    brand_slug = django_db_models.CharField(max_length=128, db_index=True)
    product_line_slug = django_db_models.CharField(max_length=255, db_index=True)
    page_url = django_db_models.TextField(help_text="Human-facing PDP the row came from.")

    # ---- brand / model (from siteProductLine; identical across the line) ------------------------
    brand_name = django_db_models.CharField(max_length=255, null=True, blank=True, db_index=True)
    brand_tier = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="SimpleTire's own 1-3 brand ranking. Their editorial opinion, not a fact about the brand.",
    )
    brand_logo_url = django_db_models.TextField(null=True, blank=True)
    product_line_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    product_line_overview = django_db_models.TextField(
        null=True,
        blank=True,
        help_text="Marketing copy. Contains HTML (<ul>/<b>) -- escape before rendering.",
    )
    product_line_image_url = django_db_models.TextField(null=True, blank=True)
    starting_price_cents = django_db_models.IntegerField(
        null=True,
        blank=True,
        help_text="Cheapest SKU in the line at scrape time -- a line-level figure, repeated on each row.",
    )

    # ---- size ----------------------------------------------------------------------------------
    size_display = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="As shown: '265/70R18', 'LT285/75R16', '11R22.5', '18x9.50-8'. Not normalized.",
    )
    tire_size_slug = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text="SimpleTire's URL form ('265-70rr18'). Required, with item_id, to re-fetch this SKU.",
    )
    load_speed_rating = django_db_models.CharField(
        max_length=16,
        null=True,
        blank=True,
        help_text="Combined as printed: '116S', '106/104T'.",
    )
    load_range = django_db_models.CharField(max_length=16, null=True, blank=True)
    rim_diameter_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    product_type_id = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    product_sub_type = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="Passenger / Light Truck / Commercial / Trailer / ATV-UTV / Farm / OTR / ...",
    )

    # ---- availability & price (cents, as sent) --------------------------------------------------
    product_status = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="ProductStatusAvailable / ProductStatusOutOfStock. Out-of-stock sizes are largely "
        "absent from the size list, so this is mostly 'Available' plus the fallback SKU of a dead line.",
    )
    quantity = django_db_models.IntegerField(null=True, blank=True, help_text="Units SimpleTire showed as on hand.")
    delivery_days = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    estimated_retail_price_cents = django_db_models.IntegerField(null=True, blank=True)
    sale_price_cents = django_db_models.IntegerField(null=True, blank=True, db_index=True)
    web_price_cents = django_db_models.IntegerField(null=True, blank=True)
    price_label = django_db_models.CharField(max_length=64, null=True, blank=True, help_text="e.g. '36% off'.")
    road_hazard_price_cents = django_db_models.IntegerField(null=True, blank=True)
    road_hazard_duration_label = django_db_models.CharField(max_length=64, null=True, blank=True)
    oversize_fee_cents = django_db_models.IntegerField(null=True, blank=True)
    fet_fee_cents = django_db_models.IntegerField(
        null=True,
        blank=True,
        help_text="Federal Excise Tax. Sent as a number whose unit the API does not state; stored verbatim.",
    )

    # ---- flags (NULL = not published) -----------------------------------------------------------
    is_run_flat = django_db_models.BooleanField(null=True, blank=True)
    is_electric_optimized = django_db_models.BooleanField(null=True, blank=True)
    is_oversized = django_db_models.BooleanField(null=True, blank=True)
    is_installable = django_db_models.BooleanField(null=True, blank=True)

    # ---- SimpleTire's scores (0-10, their proprietary blend) -------------------------------------
    simple_score = django_db_models.DecimalField(max_digits=4, decimal_places=2, null=True, blank=True)
    handling_durability_score = django_db_models.DecimalField(max_digits=4, decimal_places=2, null=True, blank=True)
    longevity_score = django_db_models.DecimalField(max_digits=4, decimal_places=2, null=True, blank=True)
    traction_score = django_db_models.DecimalField(max_digits=4, decimal_places=2, null=True, blank=True)

    # ---- spec sheet, parsed (siteProductSpecs) ---------------------------------------------------
    # Every column here is derived from a display string; the string itself survives in raw_specs.
    spec_category = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="SimpleTire's tread category: All Season / All Terrain / Winter / Mud Terrain / UHP / ...",
    )
    spec_vehicle = django_db_models.CharField(max_length=64, null=True, blank=True)
    spec_sidewall = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text="Blackwall / Outlined White Lettering / Tubeless / Tube-Type / Blue Stripe / ...",
    )
    spec_tread_design = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Symmetrical / Asymmetrical / Directional."
    )
    spec_load_range = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Printed form: 'Standard (SL)', 'E (10 Ply)'."
    )
    spec_ply_rating = django_db_models.PositiveSmallIntegerField(
        null=True, blank=True, help_text="Parsed out of 'E (10 Ply)'. NULL for SL/XL, which state no ply count."
    )
    spec_load_index = django_db_models.PositiveSmallIntegerField(
        null=True, blank=True, help_text="Single tire. Dual, when given, goes to spec_load_index_dual."
    )
    spec_load_index_dual = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    spec_max_load_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    spec_max_load_dual_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    spec_speed_rating = django_db_models.CharField(
        max_length=8, null=True, blank=True, help_text="Letter symbol from 'Max Speed', e.g. S, H, W, A8."
    )
    spec_max_speed_mph = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    spec_tread_depth_32nds = django_db_models.DecimalField(
        max_digits=5, decimal_places=2, null=True, blank=True, help_text="In 32nds, as printed ('11/32nds')."
    )
    spec_overall_diameter_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    spec_section_width_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    spec_max_psi = django_db_models.PositiveSmallIntegerField(
        null=True, blank=True, help_text="From the 'Inflation Pressure' spec. Never derived from load range."
    )
    spec_rim_width_min_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    spec_rim_width_max_in = django_db_models.DecimalField(
        max_digits=5,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="Equal to the min when 'Rim Range' names a single width ('8.25\"').",
    )
    spec_tire_weight_lb = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)
    spec_utqg = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Verbatim, e.g. '460AA'.")
    spec_utqg_treadwear = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    spec_utqg_traction = django_db_models.CharField(max_length=4, null=True, blank=True)
    spec_utqg_temperature = django_db_models.CharField(max_length=4, null=True, blank=True)
    spec_wet_traction = django_db_models.CharField(max_length=8, null=True, blank=True)
    spec_mileage_warranty = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="As printed: 'N/A', '65k'."
    )
    spec_mileage_warranty_miles = django_db_models.PositiveIntegerField(
        null=True, blank=True, help_text="'65k' -> 65000. NULL when the line reads N/A."
    )
    spec_is_3pmsf = django_db_models.BooleanField(
        null=True, blank=True, help_text="Three-Peak Mountain Snowflake. NULL = unpublished, not 'uncertified'."
    )
    spec_is_studdable = django_db_models.BooleanField(null=True, blank=True)
    spec_commercial_position = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Steer / Drive / Trailer / All Position."
    )
    spec_commercial_application = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Urban / Regional / Long Haul / Mixed Service."
    )
    spec_smartway_verified = django_db_models.CharField(max_length=32, null=True, blank=True)

    # ---- untouched source objects ----------------------------------------------------------------
    raw_specs = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="siteProductSpecs verbatim: [{name, values, description, cta, flair}, ...].",
    )
    specs_map = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="raw_specs flattened to {spec name: joined value} -- the shape to query when a spec has no column.",
    )
    raw_size = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="This SKU's siteProductLineAvailableSizeList entry, incl. its own thin specList.",
    )
    raw_size_detail = django_db_models.JSONField(
        null=True, blank=True, encoder=DjangoJSONEncoder, help_text="siteProductLineSizeDetail verbatim."
    )
    raw_product_line = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="siteProductLine verbatim, minus the hero/CMS image fields nothing will ever read.",
    )

    scraped_at = django_db_models.DateTimeField(
        default=timezone.now, db_index=True, help_text="When this row was last fetched. Drives --resume."
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "simpletire_skus"
        indexes = [
            django_db_models.Index(fields=["brand_slug", "product_line_slug"], name="simpletire_brand_line_idx"),
            django_db_models.Index(fields=["size_display", "brand_name"], name="simpletire_size_brand_idx"),
        ]

    def __str__(self):
        return f"{self.brand_name} {self.product_line_name} {self.size_display} ({self.part_number})"


class WheelProsVehicle(django_db_models.Model):
    """
    One vehicle as Wheel Pros' Vehicle API describes it -- a year/make/model/submodel row with
    the wheel-and-tire fitment envelope Wheel Pros publishes for it.

    Populated by the ``fetch_wheelpros_vehicles`` management command; the crawl machinery and
    the reasoning behind it live in ``src/integrations/services/wheelpros_vehicles.py``.

    Model rows and submodel rows share this table
    ---------------------------------------------
    The API exposes two detail endpoints that return the *same* payload shape --
    ``/v1/years/{y}/makes/{mk}/models/{md}`` and ``.../submodels/{sub}`` -- the second differing
    only by carrying a ``subModel`` key. So both land here, distinguished by ``submodel``:
    ``""`` is the model-level record (what the API reports for the model with no submodel
    chosen), anything else is a specific submodel. That keeps "give me every vehicle Wheel Pros
    knows" a single unfiltered scan, and "give me the submodels of the 2024 F-150" a single
    filter -- rather than a join across two near-identical tables.

    Deliberately **not** joined to ``VcdbVehicle``, ``MasterPartFitment`` or any other fitment
    source. Wheel Pros' year/make/model strings are their own vocabulary and do not reliably
    match VCdb's; mapping the two is a separate problem from capturing this data faithfully, and
    doing it at write time would bake today's guess into the stored rows.

    Natural key
    -----------
    ``(year, make, model, submodel)`` is the upsert conflict target, not ``external_id``. That is
    on purpose: ``external_id`` is Wheel Pros' own vehicle id, and a model-level record can carry
    the same id as one of its submodels, so it is indexed but not unique. The YMM/S tuple is what
    the crawl actually addresses rows by, which is what makes a resumed or repeated run
    idempotent.

    ``make``/``model``/``submodel`` are stored exactly as the API returned them in the detail
    payload -- not as they were spelled in the request path, which is case-insensitive.

    Axles live in ``WheelProsVehicleAxle``
    --------------------------------------
    The payload's ``axles.front`` and ``axles.rear`` are the same 30-odd fields twice over. That
    is a genuine repeating group, so it gets its own table with one row per position rather than
    sixty ``front_*``/``rear_*`` columns here. On a staggered vehicle the two rows really do
    differ (that is what ``staggered`` means); on most vehicles they agree.

    Raw payloads
    ------------
    Every typed column below is a parse of a value Wheel Pros sends as a *string* -- bolt
    patterns, offsets, bore diameters, all of it, including the numeric ones. Those strings are
    not a contract. ``raw_payload`` keeps the untouched response, so **a parser fix must never
    require a re-crawl**: re-derive the columns from the blob instead.

    NULL means "Wheel Pros did not publish it". Never 0, never False.
    """

    # ---- identity ------------------------------------------------------------------------
    external_id = django_db_models.BigIntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text="Wheel Pros' own vehicle id ('id'). Indexed, but NOT unique -- see the class docstring.",
    )
    year = django_db_models.PositiveSmallIntegerField(db_index=True)
    make = django_db_models.CharField(max_length=128, db_index=True)
    model = django_db_models.CharField(max_length=255, db_index=True)
    submodel = django_db_models.CharField(
        max_length=255,
        blank=True,
        default="",
        help_text='"" is the model-level record; anything else is a specific submodel.',
    )

    # ---- properties ----------------------------------------------------------------------
    staggered = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text="properties.staggered -- front and rear take different wheel sizes. NULL if unpublished.",
    )

    # ---- provenance ----------------------------------------------------------------------
    vehicle_types = django_db_models.JSONField(
        default=list,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text=(
            'Which ?type= listings this vehicle appeared under, e.g. ["wheel", "tire"]. The '
            "detail payload does not say, so this is recorded from the listing calls that found it."
        ),
    )
    raw_payload = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="The detail response verbatim, axles included. Re-parse from here; never re-crawl.",
    )

    scraped_at = django_db_models.DateTimeField(
        default=timezone.now, db_index=True, help_text="When this row was last fetched."
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_vehicles"
        constraints = [
            django_db_models.UniqueConstraint(
                fields=["year", "make", "model", "submodel"], name="wheelpros_vehicle_ymms_uniq"
            ),
        ]
        indexes = [
            django_db_models.Index(fields=["year", "make", "model"], name="wheelpros_veh_ymm_idx"),
            django_db_models.Index(fields=["make", "model"], name="wheelpros_veh_mm_idx"),
        ]

    def __str__(self):
        return f"{self.year} {self.make} {self.model} {self.submodel}".strip()


class WheelProsVehicleAxle(django_db_models.Model):
    """
    The front or rear axle spec of a :class:`WheelProsVehicle` -- Wheel Pros' fitment envelope
    for that end of the car: what wheel bolts on, how wide, how far in or out, and how much
    brake caliper it has to clear.

    One row per (vehicle, position). Split out of ``WheelProsVehicle`` because ``axles.front``
    and ``axles.rear`` are the same thirty-odd fields twice over -- see that class's docstring.

    The nested ``diameter``/``caliper``/``offset``/``lug`` sub-objects are flattened into the
    ``diameter_*``/``caliper_*``/``offset_*``/``lug_*`` columns here; nothing is dropped, and the
    unflattened original is still on the parent's ``raw_payload``.

    Every value arrives from the API as a string, including the measurements. Columns that are
    unambiguously numeric are parsed to ``Decimal``; anything that is a code, a size expression
    or free text (``bolt_pattern_mm`` is "5x114.3", ``oe_tire`` is "275/55R20") stays text. A
    value Wheel Pros did not publish is NULL -- never 0, never "".
    """

    class Position(django_db_models.TextChoices):
        FRONT = "front", "Front"
        REAR = "rear", "Rear"

    vehicle = django_db_models.ForeignKey(WheelProsVehicle, on_delete=django_db_models.CASCADE, related_name="axles")
    position = django_db_models.CharField(max_length=8, choices=Position.choices)

    # ---- wheel mounting ------------------------------------------------------------------
    code = django_db_models.CharField(max_length=64, null=True, blank=True, help_text="Wheel Pros' axle code.")
    bolt_pattern_mm = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text='Lug count x circle diameter as published, e.g. "5x114.3". Text: not a single number.',
    )
    center_bore_mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    hub_code = django_db_models.CharField(max_length=64, null=True, blank=True)
    hub_clearance_mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    nut_bolt = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text="Whether the wheel is retained by nuts or bolts."
    )
    oe_hex = django_db_models.CharField(max_length=64, null=True, blank=True, help_text="oeHexTx -- OE lug hex size.")

    # ---- lug ------------------------------------------------------------------------------
    lug_count = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    lug_nut_size = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text='lugNutSizeTx, e.g. "M14x1.5".'
    )
    lug_style_am = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text="amLugStyle -- the aftermarket lug style that fits."
    )

    # ---- wheel size envelope ---------------------------------------------------------------
    oe_width_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    max_width_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    oe_diameter_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    min_diameter_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    max_diameter_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    max_bs = django_db_models.DecimalField(
        max_digits=6, decimal_places=2, null=True, blank=True, help_text="Max backspacing, inches."
    )
    max_fs = django_db_models.DecimalField(
        max_digits=6, decimal_places=2, null=True, blank=True, help_text="Max frontspacing, inches."
    )

    # ---- offset ----------------------------------------------------------------------------
    oe_offset_mm = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)
    offset_min_mm = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)
    offset_max_mm = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)
    lift_offset_min_mm = django_db_models.DecimalField(
        max_digits=7,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="Offset envelope once the vehicle is lifted -- wider than the stock one.",
    )
    lift_offset_max_mm = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)

    # ---- caliper clearance ------------------------------------------------------------------
    # Wheel Pros publishes clearance as a curve, not a number: the depth available at each of a
    # fixed set of measuring diameters. A wheel fits if its own profile clears every point.
    caliper_peak_depth = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_90mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_100mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_106mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_119mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_134mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    caliper_depth_160mm = django_db_models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)

    # ---- tire / load / TPMS -------------------------------------------------------------------
    oe_tire = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text='oeTireTx, e.g. "275/55R20". A size expression, not a number.'
    )
    min_wheel_load = django_db_models.DecimalField(
        max_digits=10, decimal_places=2, null=True, blank=True, help_text="Minimum wheel load rating, as published."
    )
    pressure_sensor = django_db_models.CharField(
        max_length=128, null=True, blank=True, help_text="vehiclePressureSensor -- TPMS type."
    )
    sensor_part_number_oe = django_db_models.CharField(max_length=128, null=True, blank=True)

    # ---- y factor -------------------------------------------------------------------------------
    # Wheel Pros' own clearance coefficients; kept as published rather than interpreted.
    y_factor = django_db_models.DecimalField(max_digits=8, decimal_places=3, null=True, blank=True)
    y_factor_25 = django_db_models.DecimalField(max_digits=8, decimal_places=3, null=True, blank=True)
    y_factor_50 = django_db_models.DecimalField(max_digits=8, decimal_places=3, null=True, blank=True)

    raw_axle = django_db_models.JSONField(
        null=True, blank=True, encoder=DjangoJSONEncoder, help_text="This axle object verbatim."
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "wheelpros_vehicle_axles"
        constraints = [
            django_db_models.UniqueConstraint(fields=["vehicle", "position"], name="wheelpros_vehicle_axle_uniq"),
        ]
        indexes = [
            django_db_models.Index(fields=["bolt_pattern_mm", "position"], name="wheelpros_axle_bolt_pos_idx"),
        ]

    def __str__(self):
        return f"{self.vehicle_id} {self.position} {self.bolt_pattern_mm or ''}".strip()


class TdgProduct(django_db_models.Model):
    """
    One product exactly as TDG Access publishes it -- **every type**, not only tires.

    Populated by the ``fetch_tdg_catalog`` command; the transport and the mapping live in
    ``src/integrations/services/tdg.py``. Like :class:`SimpleTireSku` this is a distributor
    landing zone, deliberately **not** joined to ``MasterPart`` or ``TireSpec``: nothing in the
    app reads it yet, and the questions it has to answer cheaply ("what does TDG list, in which
    brands, with which specs") are single filters over one table. Match it into the catalog from
    here, later, once the join keys have been audited.

    One table for six product types
    -------------------------------
    ``/api/product/all`` returns tires, wheels, lug kits, hub rings, generic products and
    services in one array, distinguished only by ``type`` -- which lands verbatim in
    :attr:`product_type`. Their ``specifications`` objects share no keys across types, so the
    typed columns below are grouped per type and a row only ever fills its own block. Splitting
    this into six tables would buy nothing: the identity, brand, image and provenance columns are
    identical for all of them, and "what is item AT-AH4126" should not require knowing its type
    first. ``specifications`` survives whole in :attr:`raw`, so a column added later can be
    backfilled without a re-fetch.

    Keys
    ----
    ``tdg_id`` (their ``id``) is the natural key and the upsert conflict target -- unique across
    all 45k rows of a full pull, as is ``item_number``. ``gtin`` is **not** unique and is absent
    on roughly a third of the catalog, so it can seed a match but cannot key one. Note
    ``product_line_id`` (their ``productId``) is the *model line*, shared by every size of a
    tire; their ``id`` is the SKU. The two are easy to transpose and mean very different things.

    Values are stored as published
    ------------------------------
    Every ``specifications`` value arrives as a string, including the numbers. The typed columns
    are a parse of those strings and NULL means "TDG did not publish it" -- never 0, never False.
    Three specific traps:

    * ``size`` is a composite: ``'2255517, P225/55R17 XL'`` -- a digits-only size code, then the
      printed size. Split across :attr:`tire_size_code` and :attr:`tire_size_display`, with the
      original in :attr:`tire_size_raw`.
    * ``outsideDiameter`` is **not trustworthy**. TDG's own documentation gives ``8.9`` for a
      225/55R17, which is the section width in inches, not the diameter (~26.8"). It is recorded
      because it is what they send; derive tire geometry from ``src.domain.tire_size`` instead.
    * ``tireType`` carries HTML entities from their storefront (``'10 - Off Road Pneumatic
      1&lt;15kg'``). Kept verbatim -- unescape at render, not on the way in.
    """

    TYPE_TIRE = "Tire"
    TYPE_WHEEL = "Wheel"
    TYPE_LUG_KIT = "Lug Kit"
    TYPE_HUB_RING = "Hub Ring"
    TYPE_GENERIC = "Generic Product"
    TYPE_SERVICE = "Service"
    TYPE_CHOICES = [
        (TYPE_TIRE, "Tire"),
        (TYPE_WHEEL, "Wheel"),
        (TYPE_LUG_KIT, "Lug kit"),
        (TYPE_HUB_RING, "Hub ring"),
        (TYPE_GENERIC, "Generic product"),
        (TYPE_SERVICE, "Service"),
    ]

    # ---- identity -------------------------------------------------------------------------------
    tdg_id = django_db_models.BigIntegerField(
        unique=True,
        help_text="TDG's SKU id ('id'). Natural key and upsert target.",
    )
    item_number = django_db_models.CharField(
        max_length=64,
        db_index=True,
        help_text="TDG's own SKU code, e.g. 'AT-AH4126'. Unique in practice; what their other endpoints take.",
    )
    part_number = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="Manufacturer part number, e.g. 'AH4126'. Not unique -- two brands can collide.",
    )
    gtin = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        db_index=True,
        help_text="Usually the UPC. Absent on ~1/3 of the catalog; leading zeros are significant, so stored as sent.",
    )
    product_type = django_db_models.CharField(
        max_length=32,
        choices=TYPE_CHOICES,
        db_index=True,
        help_text="TDG's 'type', verbatim. Decides which block of spec columns below is populated.",
    )

    # ---- brand / product line -------------------------------------------------------------------
    brand_id = django_db_models.IntegerField(null=True, blank=True, db_index=True)
    brand_name = django_db_models.CharField(max_length=128, null=True, blank=True, db_index=True)
    product_line_id = django_db_models.IntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text="TDG's 'productId' -- the MODEL, shared by every size. Not the SKU id; see tdg_id.",
    )
    product_line_name = django_db_models.CharField(
        max_length=255, null=True, blank=True, help_text="TDG's 'productName', e.g. 'Grip 20'."
    )

    # ---- availability flags (TDG's, about their own catalog) ------------------------------------
    is_inactive = django_db_models.BooleanField(
        default=False,
        db_index=True,
        help_text="Discontinued/delisted at TDG. ~20% of tires and over half of wheels. Still returned by the API.",
    )
    is_availability_restricted = django_db_models.BooleanField(default=False)
    product_image_url = django_db_models.TextField(
        null=True,
        blank=True,
        help_text=(
            "RideStyler render, ~800px transparent PNG. Per PRODUCT LINE, not per SKU -- every size "
            "of a model repeats one URL, and a URL shared by several lines is a placeholder, not that "
            "model's photo. Check for reuse before trusting one as a product image."
        ),
    )

    # ---- tire specifications --------------------------------------------------------------------
    tire_size_raw = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text="'size' verbatim: '2255517, P225/55R17 XL'."
    )
    tire_size_code = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Digits-only half of 'size': '2255517'."
    )
    tire_size_display = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="Printed half of 'size': 'P225/55R17 XL'. Feed this to src.domain.tire_size, not the raw field.",
    )
    tire_size_type = django_db_models.CharField(
        max_length=16,
        null=True,
        blank=True,
        help_text="Metric / Flotation / Commerial [sic, their spelling] / Slick.",
    )
    tire_type = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text="Coded category: 'AS - All Season Tire', '4 - Commercial Truck Tires'. Contains HTML entities.",
    )
    season = django_db_models.CharField(
        max_length=32, null=True, blank=True, db_index=True, help_text="All Season / Winter / Summer / All Weather."
    )
    service_type = django_db_models.CharField(max_length=32, null=True, blank=True, help_text="'P-Passenger', 'LT'.")
    service_description = django_db_models.CharField(
        max_length=16, null=True, blank=True, help_text="Load index + speed symbol as printed: '101T'."
    )
    load_index = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    speed_rating = django_db_models.CharField(max_length=8, null=True, blank=True)
    load_range = django_db_models.CharField(max_length=8, null=True, blank=True, help_text="SL / XL / C / D / E ...")
    rim_diameter_in = django_db_models.DecimalField(
        max_digits=5, decimal_places=2, null=True, blank=True, help_text="Their 'wheelDiameter' -- the tire's rim size."
    )
    outside_diameter_in = django_db_models.DecimalField(
        max_digits=6,
        decimal_places=2,
        null=True,
        blank=True,
        help_text="UNRELIABLE -- often the section width, not the diameter. See the class docstring.",
    )
    tread_depth_32nds = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    sidewall = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="'Black Sidewall', 'Outlined White Letters'."
    )
    rim_width_min_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    rim_width_max_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    utqg = django_db_models.CharField(
        max_length=16, null=True, blank=True, help_text="Verbatim, space-separated: '400 A A'."
    )
    utqg_treadwear = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    utqg_traction = django_db_models.CharField(max_length=4, null=True, blank=True)
    utqg_temperature = django_db_models.CharField(max_length=4, null=True, blank=True)
    warranty_mileage_miles = django_db_models.PositiveIntegerField(null=True, blank=True)
    is_run_flat = django_db_models.BooleanField(null=True, blank=True)
    is_ev_optimized = django_db_models.BooleanField(
        null=True, blank=True, help_text="Their 'eVOptimized'. Sent on every tire, so rarely NULL."
    )
    is_3pmsf = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text=(
            "Parsed from 'otherAttributeS', whose only observed value is '3PMS'. Absent means TDG "
            "made no claim -- NULL, not False. This is a certification with legal weight in some "
            "jurisdictions; do not coerce."
        ),
    )
    winter_studding = django_db_models.CharField(
        max_length=16, null=True, blank=True, help_text="'Studdable' or 'Studded' -- factory-studded is not the same."
    )
    stud_size = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="'#12', '#12/13'.")
    oe_marking = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="OE homologation as printed: 'MO - Mercedes-Benz', '* - BMW'. May list several, comma-separated.",
    )
    additional_model_information = django_db_models.CharField(max_length=128, null=True, blank=True)

    # ---- wheel specifications -------------------------------------------------------------------
    wheel_diameter_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    wheel_width_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    bolt_pattern = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        db_index=True,
        help_text=(
            "As printed: '5x114.3'. Dual-drilled wheels carry both, comma-separated "
            "('6x135, 6x139.7') -- ~6% of them -- so match by containment, not equality."
        ),
    )
    offset_mm = django_db_models.SmallIntegerField(null=True, blank=True, help_text="Can be negative.")
    centerbore_mm = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    max_load_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    wheel_type = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Their wheel-only 'type' key: Alloy / Steel / Specialty."
    )
    construction = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Cast / Forged / Stamp & Weld / Alloy ..."
    )
    lug_seat = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Conical / Spherical / Flat.")
    is_winter_approved = django_db_models.BooleanField(null=True, blank=True)

    # ---- lug kit specifications -----------------------------------------------------------------
    thread = django_db_models.CharField(max_length=32, null=True, blank=True, help_text="'14mm x 1.50', '9/16\" x 18'.")
    seat = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Conical / Radius / Shank.")
    style = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Acorn / Spline / Tuner.")
    end_type = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Closed / Open / Closed End.")

    # ---- hub ring specifications ----------------------------------------------------------------
    inside_diameter_mm = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    overall_diameter_mm = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)

    # ---- shared across wheel / lug kit / hub ring -------------------------------------------------
    finish = django_db_models.CharField(max_length=64, null=True, blank=True)
    material = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Aluminum / Steel / Alloy / Plastic / 'Unspecified'."
    )

    # ---- cross-type ------------------------------------------------------------------------------
    superseded_by_item = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        help_text="TDG's replacement for a discontinued SKU. Their id, not ours -- resolve before use.",
    )

    # ---- provenance -------------------------------------------------------------------------------
    raw = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="The product object verbatim, specifications included. Backfill new columns from here, not a re-pull.",
    )
    fetched_at = django_db_models.DateTimeField(default=timezone.now, db_index=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tdg_products"
        indexes = [
            # "what does TDG stock in this brand, of this type" -- the coverage question.
            django_db_models.Index(fields=["product_type", "brand_name"], name="tdg_type_brand_idx"),
            # Seeds the match into master_parts: brand + MPN is the fallback when GTIN is absent.
            django_db_models.Index(fields=["brand_name", "part_number"], name="tdg_brand_part_idx"),
            django_db_models.Index(fields=["product_line_id"], name="tdg_product_line_idx"),
        ]

    def __str__(self):
        bits = [self.brand_name, self.product_line_name, self.tire_size_display or self.bolt_pattern]
        return f"{' '.join(b for b in bits if b)} ({self.item_number})"


# =================================================================================================
# Brand tire data
#
# The three tables below are one unit and are read together: a registry of where a manufacturer's
# own tire data comes from (``TireBrandSource``), a log of every attempt to pull it
# (``TireBrandSourceRun``), and the landing zone the pull writes (``RawTireSpec``).
#
# Why a separate department at all, when ``simpletire_skus`` and ``tdg_products`` already land
# external tire data: those two are *resellers'* catalogs, and their coverage is whatever the
# reseller chose to stock, spelled the way the reseller spells it. A manufacturer publishes the
# whole line including the sizes nobody stocks, and publishes it as the authority -- there is no
# further source to reconcile a Michelin data book against. So the reach and the precedence are
# both different, and neither is expressible as another row in the existing tables.
#
# See ``src/integrations/brand_data/`` for the machinery and
# ``docs/BRAND_TIRE_DATA_INITIATIVE.md`` for the plan this is phase one of.
# =================================================================================================


class TireBrandSource(django_db_models.Model):
    """
    One way of getting one manufacturer's own tire data, and the state of that arrangement.

    This is a registry rather than a config file because most of what it holds is *operational*
    and changes without a deploy: which brands we have a source for at all, which of them are
    still delivering, what a human has to do to refresh the ones that are not automated, and when
    each was last actually pulled. A brand with no source yet is a row here too, with
    ``status='planned'`` -- the table is the work list, and a brand missing from it is a brand
    nobody has looked at.

    Method and handler are two different questions and are stored separately:

    ``method``   how the data reaches us in the real world -- a file somebody sends, a person
                 typing from a PDF, an API we call, a site we crawl. This is what an operator
                 needs to know, and it is what decides whether the source can be scheduled.
    ``handler``  which loader in ``src.integrations.brand_data.loaders`` reads it. Several brands
                 share one handler: every brand that sends a spreadsheet is ``'csv'``, with the
                 column names in :attr:`config`. Blank means no loader exists yet, which is the
                 normal state of a ``planned`` row.

    :attr:`config` holds everything the loader needs *except* secrets -- file path, column map,
    URL, pagination, selectors. Credentials are referenced by the name of the setting that holds
    them (:attr:`credential_setting`), never by value: this table is dumped into fixtures and read
    by support, and a key in it would be a key in every one of those places.

    ``slug`` is the natural key and the upsert target, so re-seeding the registry is idempotent.
    It is per *source*, not per brand: a brand we both crawl and receive a sheet from gets two
    rows, which is the only way their last-run state and their column maps can differ.
    """

    METHOD_CSV = "csv"
    METHOD_MANUAL = "manual"
    METHOD_API = "api"
    METHOD_SCRAPE = "scrape"
    METHOD_CHOICES = [
        (METHOD_CSV, "File drop (CSV / spreadsheet)"),
        (METHOD_MANUAL, "Manual entry"),
        (METHOD_API, "API pull"),
        (METHOD_SCRAPE, "Scrape"),
    ]

    STATUS_PLANNED = "planned"
    STATUS_ACTIVE = "active"
    STATUS_PAUSED = "paused"
    STATUS_RETIRED = "retired"
    STATUS_CHOICES = [
        (STATUS_PLANNED, "Planned -- no loader or no data yet"),
        (STATUS_ACTIVE, "Active"),
        (STATUS_PAUSED, "Paused -- do not schedule"),
        (STATUS_RETIRED, "Retired -- kept for the rows it left behind"),
    ]

    slug = django_db_models.SlugField(
        max_length=128,
        unique=True,
        help_text="Stable id, e.g. 'michelin' or 'michelin-databook'. Natural key; seeds upsert on it.",
    )
    brand_name = django_db_models.CharField(
        max_length=128,
        db_index=True,
        help_text="The manufacturer, spelled as they spell it. Free text on purpose -- a source can exist for a brand we do not carry yet.",
    )
    brand = django_db_models.ForeignKey(
        Brands,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="tire_data_sources",
        help_text=(
            "Our catalog's brand row, once somebody has confirmed the two are the same "
            "manufacturer. NULL until then, and deliberately not required: matching rows into "
            "master_parts is a later step and must not be a precondition for collecting them."
        ),
    )
    method = django_db_models.CharField(
        max_length=16,
        choices=METHOD_CHOICES,
        db_index=True,
        help_text="How the data reaches us. Decides whether the source can run unattended, not which code runs.",
    )
    handler = django_db_models.CharField(
        max_length=64,
        blank=True,
        default="",
        help_text=(
            "Loader key registered in src.integrations.brand_data.registry, e.g. 'csv' or "
            "'http_json'. Blank means the pull is not built yet -- valid, and the point of a "
            "'planned' row."
        ),
    )
    status = django_db_models.CharField(
        max_length=16,
        choices=STATUS_CHOICES,
        default=STATUS_PLANNED,
        db_index=True,
    )
    config = django_db_models.JSONField(
        default=dict,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text=(
            "Everything the loader needs and nothing secret: path/url, column or JSON-path map "
            "under 'field_map', pagination, row filters. Shape is per handler and validated when "
            "the source runs."
        ),
    )
    credential_setting = django_db_models.CharField(
        max_length=64,
        blank=True,
        default="",
        help_text="NAME of the Django setting / env var holding the key. Never the key itself.",
    )
    source_url = django_db_models.TextField(
        blank=True,
        default="",
        help_text="Where the data comes from, for a human: the dealer portal, the data-book page, the API docs.",
    )
    notes = django_db_models.TextField(
        blank=True,
        default="",
        help_text=(
            "What a person has to do to refresh this, in enough detail that somebody else can do "
            "it. The only documentation a 'manual' source has."
        ),
    )
    contact = django_db_models.CharField(
        max_length=255,
        blank=True,
        default="",
        help_text="Rep or mailbox the file comes from, where there is one.",
    )
    priority = django_db_models.PositiveSmallIntegerField(
        default=100,
        help_text=(
            "Lower runs first, and wins where two sources describe the same tire -- a brand's own "
            "API outranks a scrape of their marketing site. Only meaningful between sources; "
            "manufacturer data as a whole outranks the reseller catalogs by being in this table."
        ),
    )
    refresh_interval_days = django_db_models.PositiveSmallIntegerField(
        null=True,
        blank=True,
        help_text="How often this is worth re-pulling. NULL = on demand only; nothing schedules it.",
    )
    last_run_at = django_db_models.DateTimeField(null=True, blank=True)
    last_success_at = django_db_models.DateTimeField(null=True, blank=True)
    last_row_count = django_db_models.PositiveIntegerField(
        null=True,
        blank=True,
        help_text="Rows the last successful run saw. A sudden drop is the cheapest signal that a source broke.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "tire_brand_sources"
        indexes = [
            django_db_models.Index(fields=["status", "method"], name="tire_brand_src_status_idx"),
            django_db_models.Index(fields=["priority", "brand_name"], name="tire_brand_src_priority_idx"),
        ]

    def __str__(self):
        return f"{self.brand_name} ({self.slug}, {self.method})"

    @property
    def is_runnable(self) -> bool:
        """Whether ``ingest_brand_tire_specs`` can execute it at all -- a planned row cannot."""
        return bool(self.handler) and self.status in (self.STATUS_ACTIVE, self.STATUS_PAUSED)


class TireBrandSourceRun(django_db_models.Model):
    """
    One attempt to pull one source, successful or not.

    Kept because the failure modes of this department are quiet ones. A CSV whose column headers
    changed still parses; a crawl that starts returning an empty list still "succeeds"; a portal
    that logs you out returns a login page with a 200. None of those raise, and all of them show
    up here as a row count that fell off a cliff next to the run before it -- which is why
    :attr:`rows_seen` is recorded even for runs that wrote nothing.

    :attr:`input_fingerprint` is the hash of what the loader read (file bytes, or the concatenated
    response bodies). Identical to the last run's means the source has not moved, and
    ``--skip-unchanged`` stops there rather than rewriting every row to the same values.
    """

    STATUS_RUNNING = "running"
    STATUS_SUCCESS = "success"
    STATUS_FAILED = "failed"
    STATUS_SKIPPED = "skipped"
    STATUS_CHOICES = [
        (STATUS_RUNNING, "Running"),
        (STATUS_SUCCESS, "Success"),
        (STATUS_FAILED, "Failed"),
        (STATUS_SKIPPED, "Skipped -- input unchanged"),
    ]

    source = django_db_models.ForeignKey(
        TireBrandSource,
        on_delete=django_db_models.CASCADE,
        related_name="runs",
    )
    status = django_db_models.CharField(max_length=16, choices=STATUS_CHOICES, default=STATUS_RUNNING, db_index=True)
    dry_run = django_db_models.BooleanField(default=False, help_text="Read and map, write no spec rows.")
    started_at = django_db_models.DateTimeField(default=timezone.now, db_index=True)
    finished_at = django_db_models.DateTimeField(null=True, blank=True)

    input_label = django_db_models.TextField(
        blank=True,
        default="",
        help_text="What was read: the file path, or the URL and page count.",
    )
    input_fingerprint = django_db_models.CharField(
        max_length=64,
        blank=True,
        default="",
        help_text="sha256 of the bytes read. Same as last run = the source has not changed.",
    )

    rows_seen = django_db_models.PositiveIntegerField(default=0, help_text="Records the loader produced.")
    rows_created = django_db_models.PositiveIntegerField(default=0)
    rows_updated = django_db_models.PositiveIntegerField(default=0)
    rows_unchanged = django_db_models.PositiveIntegerField(default=0)
    rows_skipped = django_db_models.PositiveIntegerField(
        default=0,
        help_text="Records dropped before writing: filtered out, or carrying nothing that identifies a tire.",
    )
    rows_with_warnings = django_db_models.PositiveIntegerField(
        default=0,
        help_text="Written, but something did not parse -- see RawTireSpec.warnings.",
    )
    error = django_db_models.TextField(blank=True, default="")
    stats = django_db_models.JSONField(
        default=dict,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="Per-run detail worth keeping but not worth a column: warning histogram, unmapped source columns.",
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "tire_brand_source_runs"
        indexes = [
            django_db_models.Index(fields=["source", "-started_at"], name="tire_brand_run_source_idx"),
        ]

    def __str__(self):
        return f"{self.source_id} {self.started_at:%Y-%m-%d %H:%M} {self.status}"


class RawTireSpec(django_db_models.Model):
    """
    One tire exactly as its manufacturer publishes it, before anything of ours has an opinion.

    A landing zone, like :class:`SimpleTireSku` and :class:`TdgProduct` and for the same reason:
    it is deliberately **not** joined to ``MasterPart`` or ``TireSpec``. Collecting a brand's data
    and matching it into our catalog are separate jobs with separate failure modes, and making the
    first depend on the second means a brand we cannot match yet is a brand we do not collect.
    The match happens later, out of this table, through ``src.integrations.services.tire_catalog``.

    **Every typed column holds what the source published, and nothing else.** No column here is
    ever filled by a parser, a lookup or a model -- if the brand did not state it, it is NULL, and
    NULL means "not published", never 0 and never False. That rule is what makes the table worth
    keeping: the moment a derived value can sit in one of these columns, nobody downstream can
    tell an authority's figure from our guess at it, which is exactly the confusion
    ``tire_specs.spec_source`` exists to prevent one level up.

    Our own reading of the size lives in :attr:`parsed_size` instead -- a JSON dump of
    ``src.domain.tire_size.parse(size_display)``, or NULL when the string will not parse, which is
    also the triage query for a source whose size column is not what we assumed it was.

    :attr:`raw` keeps the source record verbatim and :attr:`attributes` keeps every published
    label/value pair flattened, including the ones no column covers. Between them, **a mapping fix
    must never require a re-pull** -- re-map from these instead. That matters more here than in
    the reseller tables: a manufacturer file often arrives once, by hand, from a rep who has moved
    on by the time we notice the column we skipped.

    ``(source, external_key)`` is the identity. ``external_key`` is the brand's own article number
    where they publish one; where they do not, it is a deterministic digest of what does identify
    the row (see ``brand_data.ingest.derive_external_key``), so a re-run of the same file updates
    rows instead of doubling them.
    """

    source = django_db_models.ForeignKey(
        TireBrandSource,
        on_delete=django_db_models.CASCADE,
        related_name="raw_tire_specs",
        help_text="CASCADE: these rows are that source's output and mean nothing without it.",
    )
    external_key = django_db_models.CharField(
        max_length=255,
        help_text="The brand's own SKU/article number, or a digest of brand+part+size when they publish none.",
    )

    # ---- identity -------------------------------------------------------------------------------
    part_number = django_db_models.CharField(max_length=128, null=True, blank=True)
    part_number_key = django_db_models.CharField(
        max_length=128,
        null=True,
        blank=True,
        db_index=True,
        help_text="part_number through tire_catalog.part_key -- punctuation stripped. What a match joins on.",
    )
    gtin = django_db_models.CharField(
        max_length=32,
        null=True,
        blank=True,
        db_index=True,
        help_text="UPC/EAN as printed. Leading zeros are significant, so text, not a number.",
    )
    brand_name = django_db_models.CharField(max_length=128, null=True, blank=True)
    brand_key = django_db_models.CharField(max_length=128, null=True, blank=True, db_index=True)
    model_name = django_db_models.CharField(max_length=255, null=True, blank=True)
    model_key = django_db_models.CharField(max_length=255, null=True, blank=True)
    sub_model = django_db_models.CharField(
        max_length=255,
        null=True,
        blank=True,
        help_text="A line's variant where the brand names one separately: 'Plus', 'ZP', 'OE'.",
    )

    # ---- size, as published ----------------------------------------------------------------------
    size_raw = django_db_models.CharField(
        max_length=128,
        null=True,
        blank=True,
        help_text="The size cell verbatim, whatever else it had glued to it.",
    )
    size_display = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        db_index=True,
        help_text="The size alone, cleaned of surrounding text but NOT normalized. Fed to src.domain.tire_size.",
    )
    service_type = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="P / LT / ST / T.")
    load_index = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    load_index_dual = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    speed_rating = django_db_models.CharField(max_length=8, null=True, blank=True)
    load_range = django_db_models.CharField(max_length=8, null=True, blank=True)
    ply_rating = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    parsed_size = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text=(
            "OUR decode of size_display via src.domain.tire_size, kept apart from the published "
            "columns so the two can never be confused. NULL = the string did not parse; that "
            "query is how a broken size column is found."
        ),
    )

    # ---- the spec sheet, as published --------------------------------------------------------------
    tread_depth_32nds = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    max_load_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    max_load_dual_lb = django_db_models.PositiveIntegerField(null=True, blank=True)
    max_psi = django_db_models.PositiveSmallIntegerField(
        null=True, blank=True, help_text="As published. NEVER derived from load range."
    )
    rim_width_min_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    rim_width_max_in = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    measured_rim_width_in = django_db_models.DecimalField(
        max_digits=5,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=(
            "The rim the published dimensions were measured on -- a single width inside the "
            "approved range, not the range. Only a manufacturer publishes this, and without it "
            "their diameter and section width are figures with no stated conditions."
        ),
    )
    overall_diameter_in = django_db_models.DecimalField(
        max_digits=6,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=(
            "MEASURED, on measured_rim_width_in. Not the same quantity as tire_specs."
            "overall_diameter_in, which is the diameter the size prints and what '35 inch' "
            "search matches. Do not copy one into the other."
        ),
    )
    section_width_in = django_db_models.DecimalField(max_digits=6, decimal_places=2, null=True, blank=True)
    tire_weight_lb = django_db_models.DecimalField(max_digits=7, decimal_places=2, null=True, blank=True)
    revs_per_mile = django_db_models.PositiveIntegerField(
        null=True,
        blank=True,
        help_text="Revolutions per mile. Published by manufacturers, by essentially no reseller, and the honest input to a speedometer-error calculation.",
    )
    utqg = django_db_models.CharField(max_length=16, null=True, blank=True, help_text="Verbatim, e.g. '500 A A'.")
    utqg_treadwear = django_db_models.PositiveSmallIntegerField(null=True, blank=True)
    utqg_traction = django_db_models.CharField(max_length=4, null=True, blank=True)
    utqg_temperature = django_db_models.CharField(max_length=4, null=True, blank=True)
    sidewall_style = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text="Blackwall / Outlined White Letters / Raised White Letters."
    )
    tread_design = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Symmetrical / Asymmetrical / Directional."
    )
    mileage_warranty_miles = django_db_models.PositiveIntegerField(null=True, blank=True)
    commercial_position = django_db_models.CharField(
        max_length=32, null=True, blank=True, help_text="Steer / Drive / Trailer / All Position."
    )
    oe_marking = django_db_models.CharField(
        max_length=128,
        null=True,
        blank=True,
        db_index=True,
        help_text=(
            "Homologation codes as printed ('MO', 'N0', '*'). The manufacturer is the only party "
            "who actually knows this, which is a large part of why this table exists."
        ),
    )
    season_label = django_db_models.CharField(
        max_length=64, null=True, blank=True, help_text="The brand's own season word, untranslated."
    )
    category_label = django_db_models.CharField(
        max_length=64,
        null=True,
        blank=True,
        help_text="The brand's own tread/segment word ('Highway All-Season', 'Ultra High Performance'), untranslated. Mapping it to our TreadCategory is a later, reviewable step.",
    )
    vehicle_class_label = django_db_models.CharField(max_length=64, null=True, blank=True)

    # ---- flags: NULL = not published, never False ---------------------------------------------------
    is_3pmsf = django_db_models.BooleanField(
        null=True,
        blank=True,
        help_text="Three-Peak Mountain Snowflake. A certification with legal weight; absence is unknown, not 'no'.",
    )
    is_ms = django_db_models.BooleanField(null=True, blank=True)
    is_run_flat = django_db_models.BooleanField(null=True, blank=True)
    is_studdable = django_db_models.BooleanField(null=True, blank=True)
    is_tubeless = django_db_models.BooleanField(null=True, blank=True)
    has_reinforced_sidewall = django_db_models.BooleanField(null=True, blank=True)
    is_discontinued = django_db_models.BooleanField(
        null=True, blank=True, help_text="The brand's own word on it, where they say. Not inferred from absence."
    )

    # ---- links back to the brand ----------------------------------------------------------------------
    product_url = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    spec_sheet_url = django_db_models.TextField(
        null=True, blank=True, help_text="The PDF/page this row was read off, where there is one to point at."
    )

    # ---- provenance -------------------------------------------------------------------------------------
    raw = django_db_models.JSONField(
        null=True,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="The source record verbatim. Re-map from here; never re-pull to fix a mapping.",
    )
    attributes = django_db_models.JSONField(
        default=dict,
        blank=True,
        encoder=DjangoJSONEncoder,
        help_text="Every published label -> value, flattened -- including everything no column covers. Query this before adding a column.",
    )
    warnings = pg_fields.ArrayField(
        django_db_models.TextField(),
        default=list,
        blank=True,
        help_text="What did not parse on this row, e.g. 'size did not parse', 'tread_depth: 11/32nds ea.'. The triage list.",
    )
    content_hash = django_db_models.CharField(
        max_length=64,
        help_text="sha256 of the mapped values plus raw. Unchanged means the run has nothing to write for this row.",
    )
    last_seen_run = django_db_models.ForeignKey(
        TireBrandSourceRun,
        on_delete=django_db_models.SET_NULL,
        null=True,
        blank=True,
        related_name="rows_seen_here",
        help_text="Last run that found this row present. Rows the newest run did not see are the source's deletions.",
    )
    last_seen_at = django_db_models.DateTimeField(default=timezone.now, db_index=True)
    last_changed_at = django_db_models.DateTimeField(
        default=timezone.now, help_text="When a value last actually moved -- not when we last looked."
    )

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "raw_tire_specs"
        unique_together = [["source", "external_key"]]
        indexes = [
            # The match into our catalog: brand + MPN, the same shape tire_catalog's tier 1 uses.
            django_db_models.Index(fields=["brand_key", "part_number_key"], name="raw_tire_brand_part_idx"),
            django_db_models.Index(fields=["brand_key", "size_display"], name="raw_tire_brand_size_idx"),
            # "what did this source last deliver" -- coverage and staleness reporting.
            django_db_models.Index(fields=["source", "-last_seen_at"], name="raw_tire_source_seen_idx"),
        ]

    def __str__(self):
        bits = [self.brand_name, self.model_name, self.size_display]
        return f"{' '.join(b for b in bits if b)} ({self.external_key})"


# ==========================================================================================
# ATD (American Tire Distributors) -- ATD Connect REST API
#
# Per-company credentials (username/password/client_id/locationnumber), same shape as Turn14's
# client_id/client_secret -- see src.integrations.clients.atd.client. Unlike Turn14/TWG/TSE/AllPro,
# ATD's own API ties BOTH cost and availability to the dealer's locationnumber: two different
# companies' ATD accounts can see different stock and even different cost for the identical
# atdproductnumber (see atd-connect-api.md sections 2-3, 7). Catalog attributes (brand, style,
# description, specs, images) are treated as shared across every connected company's sweep, same
# convention as AllProParts/TheWheelGroupPart -- only cost and stock are genuinely per-company,
# so only those live on ATDCompanyPricing.
# ==========================================================================================
class ATDBrand(django_db_models.Model):
    """
    One brand observed in ATD's ``productcatalog`` feed, keyed by ATD's own numeric ``brandid``.
    ATD gives no AAIA code anywhere in the product or brand data (confirmed live), so matching to
    our Brands table is name-based (see BrandATDBrandMapping and
    src.integrations.utils.brand_matching), same cascade as EliteWheelBrand/TheWheelGroupBrand.

    Discovered incrementally as each company's catalog sweep encounters a new (brandid, brand)
    pair -- there is no standalone "list all brands" endpoint (``/product/brands`` takes a brand
    name it already knows and returns that brand's styles, it does not enumerate brands -- see
    atd-connect-api.md section 16).
    """

    external_id = django_db_models.CharField(max_length=64, help_text="ATD's own brandid.")
    name = django_db_models.CharField(max_length=255)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atd_brands"
        unique_together = [["external_id"]]


class ATDPart(django_db_models.Model):
    """
    Shared ATD catalog row, keyed by ``atdproductnumber`` (ATD's own globally-unique SKU --
    ``mfgproductnumber`` is NOT unique across brands, see atd-connect-api.md section 10). Catalog
    attributes are shared across every connected company's sweep -- see the module-level note on
    why only cost/stock (ATDCompanyPricing) are per-company.

    Covers both wheels and tires -- ATD's ``productspecs`` vary by product family (47+ distinct
    keys observed live against a real, tires-only account), far too many to give one-column-per-key
    treatment the way TheWheelGroupPart does for its wheels-only sheet. Promotes the handful of
    fields a fitment/display path actually needs to real columns (wheel and tire spec families
    both, since an account could carry either) and keeps everything ATD sent, verbatim, in
    ``raw_specs`` -- so a field nobody mapped yet is never silently lost.
    """

    brand = django_db_models.ForeignKey(ATDBrand, on_delete=django_db_models.CASCADE, related_name="parts")
    atdproductnumber = django_db_models.CharField(max_length=64)
    mfgproductnumber = django_db_models.CharField(max_length=64, null=True, blank=True)
    style = django_db_models.CharField(max_length=255, null=True, blank=True)
    styleid = django_db_models.CharField(max_length=64, null=True, blank=True)
    productgroup = django_db_models.CharField(max_length=64, null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    discontinued = django_db_models.BooleanField(default=False)
    replaced = django_db_models.BooleanField(default=False)

    # Shared between wheel and tire specs.
    size = django_db_models.CharField(max_length=64, null=True, blank=True)
    upc = django_db_models.CharField(max_length=64, null=True, blank=True)
    shipping_weight = django_db_models.CharField(max_length=32, null=True, blank=True)
    country_of_origin = django_db_models.CharField(max_length=64, null=True, blank=True)

    # Wheel-spec family (see atd-connect-api.md section 5's wheel key table).
    wheel_diameter = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_width = django_db_models.CharField(max_length=32, null=True, blank=True)
    bolt_pattern_1 = django_db_models.CharField(max_length=64, null=True, blank=True)
    bolt_pattern_2 = django_db_models.CharField(max_length=64, null=True, blank=True)
    bolt_pattern_3 = django_db_models.CharField(max_length=64, null=True, blank=True)
    bolt_pattern_4 = django_db_models.CharField(max_length=64, null=True, blank=True)
    hub_bore = django_db_models.CharField(max_length=32, null=True, blank=True)
    offset = django_db_models.CharField(max_length=32, null=True, blank=True)
    backspacing = django_db_models.CharField(max_length=32, null=True, blank=True)
    atd_finish = django_db_models.CharField(max_length=64, null=True, blank=True)
    mfg_finish = django_db_models.CharField(max_length=255, null=True, blank=True)
    load_rating = django_db_models.CharField(max_length=32, null=True, blank=True)
    material = django_db_models.CharField(max_length=64, null=True, blank=True)
    number_of_lug_holes = django_db_models.CharField(max_length=16, null=True, blank=True)

    # Tire-spec family (see atd-connect-api.md section 5's tire key table).
    tire_width = django_db_models.CharField(max_length=32, null=True, blank=True)
    aspect_ratio = django_db_models.CharField(max_length=32, null=True, blank=True)
    rim_diameter = django_db_models.CharField(max_length=32, null=True, blank=True)
    load_index = django_db_models.CharField(max_length=32, null=True, blank=True)
    speed_rating = django_db_models.CharField(max_length=16, null=True, blank=True)
    load_range = django_db_models.CharField(max_length=16, null=True, blank=True)
    sidewall_description = django_db_models.CharField(max_length=64, null=True, blank=True)
    winter_designation = django_db_models.CharField(max_length=32, null=True, blank=True)
    seasonal_designation = django_db_models.CharField(max_length=32, null=True, blank=True)
    run_flat = django_db_models.CharField(max_length=16, null=True, blank=True)
    treadwear = django_db_models.CharField(max_length=16, null=True, blank=True)

    image_url = django_db_models.TextField(null=True, blank=True)
    raw_images = django_db_models.JSONField(null=True, blank=True)
    raw_specs = django_db_models.JSONField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atd_parts"
        unique_together = [["atdproductnumber"]]


class ATDCompanyPricing(django_db_models.Model):
    """
    Per-company ATD cost AND stock for a catalog row (ATDPart) -- combined in one table, unlike
    every other distributor here, because ATD's own API ties BOTH to the dealer's locationnumber
    (see the module-level note above): there is no distributor-wide "the" stock number the way
    Turn14/TWG/TSE/AllPro have.

    The customer-facing layer still follows the normal global-table shape everyone else uses --
    see master_parts.sync_provider_inventory_from_atd for how this per-company stock gets encoded
    into ProviderPartInventory.warehouse_availability (keyed by company_id instead of a warehouse
    name) so a per-company number can still ride through a table with no company column, decoded
    back out for the right company at the API layer (src.api.services.parts.get_part_detail).
    """

    part = django_db_models.ForeignKey(ATDPart, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="atd_company_pricing"
    )

    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    fet = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    msrp = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)

    # ATD's five availability buckets -- see atd-connect-api.md section 7. All relative to this
    # company's own locationnumber.
    local_qty = django_db_models.IntegerField(null=True, blank=True)
    localplus_qty = django_db_models.IntegerField(null=True, blank=True)
    nationwide_qty = django_db_models.IntegerField(null=True, blank=True)
    onhand_qty = django_db_models.IntegerField(null=True, blank=True)
    sthinventory_qty = django_db_models.IntegerField(null=True, blank=True)

    last_synced_at = django_db_models.DateTimeField(null=True, blank=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "atd_company_pricing"
        unique_together = [["part", "company"]]


class BrandATDBrandMapping(django_db_models.Model):
    """Maps our Brands to ATDBrand (for master parts sync)."""

    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="atd_brand_mappings")
    atd_brand = django_db_models.ForeignKey(ATDBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_atd_brand_mapping"
        unique_together = ["brand", "atd_brand"]


# =============================================================================================
# AAM/PACE Meilisearch landing zone -- one set of four tables per PACE member distributor
# (search.theaamgroup.com, indexes PACE_<member>_{categories,brands,series,parts}).
#
# TEMPORARY, by design: these tables exist for a one-off ingestion and analysis pass across the
# members below, after which the data gets consolidated and they are dropped. That is why each
# member gets its own isolated tables rather than one shared table keyed by member_code.
#
# Standalone -- nothing in any distributor integration (the PACE Customer API client, TSEBrand,
# tristate_parts) reads these, and they read nothing from it.
#
# Confirmed live 2026-10-21, documents per index:
#     member  categories  brands  series   parts        distributor
#     TSE        718        670    9,396   1,693,697    Tri-State Enterprises
#     DPN        918        464   16,845     961,757    DIX Performance
#     LOR         --        298       --      855,886    Lordco Auto Parts
#     TFT         --        191       --      606,019    Toys for Trucks
#     A1D         --        155       --      463,845    A1 Distributing
#     APD         --        148       --      352,281    AllPro Distributing
#     AAS         --         64       --      346,331    Alamo Auto Supply
#     RPT         --        125       --      294,153    RPT Distributing
#     MWW         --        465       --      180,512    Midwest Wheel
#
# Field counts differ per member (TSE/TFT/APD/MWW parts carry 65-66 fields including ACES
# fitment; LOR/RPT/AAS 22; A1D 20), so every optional field has a default and anything not
# given its own column lands in `fitment`.
#
# The four abstract bases below hold the shared shape; each member subclasses them purely to
# name its own table and indexes. See src/management/commands/_pace_search.py for the import
# plumbing and the 1,000-result cap that shapes it.
# =============================================================================================
class PaceCategoryBase(django_db_models.Model):
    """One document of a PACE_<member>_categories index."""

    object_id = django_db_models.CharField(max_length=64, unique=True)  # md5 hash, not a code
    name = django_db_models.CharField(max_length=255, db_index=True)
    slug = django_db_models.CharField(max_length=255, blank=True, default="")

    # Two-level hierarchy. Note the parents are NOT themselves documents -- they exist only as
    # these strings on their children, so the top level has to be derived from distinct values.
    parent_name = django_db_models.CharField(max_length=255, blank=True, default="")
    parent_slug = django_db_models.CharField(max_length=255, blank=True, default="")

    parts = django_db_models.JSONField(default=list, blank=True)
    series = django_db_models.JSONField(default=list, blank=True)
    brands = django_db_models.JSONField(default=list, blank=True)  # display names, not codes

    site_id = django_db_models.CharField(max_length=16, blank=True, default="")
    member_code = django_db_models.CharField(max_length=16, blank=True, default="")
    group_name = django_db_models.CharField(max_length=32, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        abstract = True

    def __str__(self) -> str:
        return self.name


class PaceBrandBase(django_db_models.Model):
    """One document of a PACE_<member>_brands index.

    ``objectID`` on this index IS the AAIA brand code, so both are stored -- object_id to stay
    consistent with the sibling tables, aaia_brand_code because that is what it means.

    The ``parts`` array is NOT complete: 42% of the Covercraft parts reachable by other means
    are absent from it (90,894 listed vs 155,440 documents in the index). Treat it as a seed
    list for id-batch fetching, never as the brand's full catalog.
    """

    object_id = django_db_models.CharField(max_length=64, unique=True)
    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)
    name = django_db_models.CharField(max_length=255, db_index=True)
    slug = django_db_models.CharField(max_length=255, blank=True, default="")
    image = django_db_models.TextField(blank=True, default="")  # imgix logo URL

    parts = django_db_models.JSONField(default=list, blank=True)
    categories = django_db_models.JSONField(default=list, blank=True)
    subcategories = django_db_models.JSONField(default=list, blank=True)
    series = django_db_models.JSONField(default=list, blank=True)

    site_id = django_db_models.CharField(max_length=16, blank=True, default="")
    member_code = django_db_models.CharField(max_length=16, blank=True, default="")
    group_name = django_db_models.CharField(max_length=32, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        abstract = True

    def __str__(self) -> str:
        return "{} ({})".format(self.name, self.aaia_brand_code)


class PaceSeriesBase(django_db_models.Model):
    """One document of a PACE_<member>_series index."""

    object_id = django_db_models.CharField(max_length=64, unique=True)  # md5 hash, not a code
    name = django_db_models.CharField(max_length=255, db_index=True)
    slug = django_db_models.CharField(max_length=255, blank=True, default="")

    brand = django_db_models.CharField(max_length=255, blank=True, default="")
    aaia_brand_code = django_db_models.CharField(max_length=8, blank=True, default="", db_index=True)
    brand_slug = django_db_models.CharField(max_length=255, blank=True, default="")

    parts = django_db_models.JSONField(default=list, blank=True)
    categories = django_db_models.JSONField(default=list, blank=True)
    subcategories = django_db_models.JSONField(default=list, blank=True)

    site_id = django_db_models.CharField(max_length=16, blank=True, default="")
    member_code = django_db_models.CharField(max_length=16, blank=True, default="")
    group_name = django_db_models.CharField(max_length=32, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        abstract = True

    def __str__(self) -> str:
        return "{} / {}".format(self.brand, self.name)


class PacePartBase(django_db_models.Model):
    """One document of a PACE_<member>_parts index.

    Documents are not uniformly shaped: a part with ACES fitment (``aces == 1``) carries 66
    fields including the per-attribute fitment ID arrays plus makes/models/years, one without
    carries 23 and omits all of them, and some members' indexes have no fitment fields at all.
    ``stock_number`` is absent on some documents too.
    """

    object_id = django_db_models.CharField(max_length=64, unique=True)  # 64-char hash
    part = django_db_models.CharField(max_length=128, db_index=True)
    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)

    # "<aaia_brand_code>-<part number>", and 1:1 with documents (verified over 27,219
    # Covercraft rows: no part number appeared in more than one document). This is what makes
    # id-batch fetching able to sidestep the 1,000-result cap entirely.
    catalog_object_id = django_db_models.CharField(max_length=255, blank=True, default="")
    stock_number = django_db_models.CharField(max_length=128, blank=True, default="")

    brand = django_db_models.CharField(max_length=255, blank=True, default="")
    name = django_db_models.TextField(blank=True, default="")
    ext = django_db_models.TextField(blank=True, default="")  # long description
    slug = django_db_models.TextField(blank=True, default="")
    image = django_db_models.TextField(blank=True, default="")
    has_image = django_db_models.BooleanField(default=False)

    category = django_db_models.CharField(max_length=255, blank=True, default="")
    subcategory = django_db_models.CharField(max_length=255, blank=True, default="")
    series = django_db_models.CharField(max_length=255, blank=True, default="")

    # 4 decimal places on purpose: 38 of WeatherTech's 363 price points carry four decimals
    # (55.2075, 101.9575, ...) and 55.2075 alone covers 1,205 parts, so decimal_places=2 would
    # silently round a large slice of the catalog. NULL means the document has no `price` field
    # at all -- it is never stored as 0, and 76% of the TSE index is like this.
    price = django_db_models.DecimalField(max_digits=12, decimal_places=4, null=True, blank=True)
    inventory = django_db_models.IntegerField(default=0)
    sales = django_db_models.IntegerField(default=0)  # index field is "Sales"
    viewed = django_db_models.IntegerField(default=0)

    # -1 = no ACES fitment, 0 = partial, 1 = fitment present. Only aces == 1 carries years.
    aces = django_db_models.IntegerField(default=0, db_index=True)

    part_search = django_db_models.JSONField(default=list, blank=True)

    # DISPLAY ONLY -- never derive fitment from these. They are three independent flattened
    # sets, not positionally paired (CRK2046 carries 3 makes and 11 models, so no makes[i] <->
    # models[i] mapping can exist) and 29.5% of aces=1 rows have several of both at once.
    # Cross-producting them fabricates fitments that do not exist: for CRK2046, 3 makes x 11
    # models x 8 years = 264 combinations of which 205 (78%) are invented -- "Cadillac
    # Silverado 1500", "Chevrolet Escalade" and 20 other pairs that were never built.
    #
    # The authoritative fitment is fitment["BaseVehicleID"], joined to
    # VcdbVehicle.base_vehicle_id, which decodes to exactly one (year, make, model) each --
    # CRK2046's 59 ids resolve to 59 correct triples, 0 unresolved. Same trap as the flat
    # SubModelID/EngineBaseID lists, one level up, and the same remedy.
    makes = django_db_models.JSONField(default=list, blank=True)
    models = django_db_models.JSONField(default=list, blank=True)
    years = django_db_models.JSONField(default=list, blank=True)

    # Every remaining ACES-style *ID attribute in one blob -- these are not uniformly typed
    # across documents (BodyTypeID arrives as a bare int on some, a list on others), so giving
    # each its own typed column would fight the source data for no gain.
    fitment = django_db_models.JSONField(default=dict, blank=True)

    site_id = django_db_models.CharField(max_length=16, blank=True, default="")
    member_code = django_db_models.CharField(max_length=16, blank=True, default="")
    group_name = django_db_models.CharField(max_length=32, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        abstract = True

    def __str__(self) -> str:
        return "{} {}".format(self.aaia_brand_code, self.part)


class PaceTseCategory(PaceCategoryBase):
    """Tri-State Enterprises (TSE) -- PACE_TSE_categories."""

    class Meta:
        db_table = "pace_tse_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="ptc_parent_slug_idx"),
        ]


class PaceTseBrand(PaceBrandBase):
    """Tri-State Enterprises (TSE) -- PACE_TSE_brands."""

    class Meta:
        db_table = "pace_tse_brands"


class PaceTseSeries(PaceSeriesBase):
    """Tri-State Enterprises (TSE) -- PACE_TSE_series."""

    class Meta:
        db_table = "pace_tse_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pts_brand_name_idx"),
        ]


class PaceTsePart(PacePartBase):
    """Tri-State Enterprises (TSE) -- PACE_TSE_parts."""

    class Meta:
        db_table = "pace_tse_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="ptp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="ptp_brand_price_idx"),
        ]


class PaceDpnCategory(PaceCategoryBase):
    """DIX Performance (DPN) -- PACE_DPN_categories."""

    class Meta:
        db_table = "pace_dpn_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pdc_parent_slug_idx"),
        ]


class PaceDpnBrand(PaceBrandBase):
    """DIX Performance (DPN) -- PACE_DPN_brands."""

    class Meta:
        db_table = "pace_dpn_brands"


class PaceDpnSeries(PaceSeriesBase):
    """DIX Performance (DPN) -- PACE_DPN_series."""

    class Meta:
        db_table = "pace_dpn_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pds_brand_name_idx"),
        ]


class PaceDpnPart(PacePartBase):
    """DIX Performance (DPN) -- PACE_DPN_parts."""

    class Meta:
        db_table = "pace_dpn_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pdp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pdp_brand_price_idx"),
        ]


class PaceLorCategory(PaceCategoryBase):
    """Lordco Auto Parts (LOR) -- PACE_LOR_categories."""

    class Meta:
        db_table = "pace_lor_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="plc_parent_slug_idx"),
        ]


class PaceLorBrand(PaceBrandBase):
    """Lordco Auto Parts (LOR) -- PACE_LOR_brands."""

    class Meta:
        db_table = "pace_lor_brands"


class PaceLorSeries(PaceSeriesBase):
    """Lordco Auto Parts (LOR) -- PACE_LOR_series."""

    class Meta:
        db_table = "pace_lor_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pls_brand_name_idx"),
        ]


class PaceLorPart(PacePartBase):
    """Lordco Auto Parts (LOR) -- PACE_LOR_parts."""

    class Meta:
        db_table = "pace_lor_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="plp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="plp_brand_price_idx"),
        ]


class PaceTftCategory(PaceCategoryBase):
    """Toys for Trucks (TFT) -- PACE_TFT_categories."""

    class Meta:
        db_table = "pace_tft_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pfc_parent_slug_idx"),
        ]


class PaceTftBrand(PaceBrandBase):
    """Toys for Trucks (TFT) -- PACE_TFT_brands."""

    class Meta:
        db_table = "pace_tft_brands"


class PaceTftSeries(PaceSeriesBase):
    """Toys for Trucks (TFT) -- PACE_TFT_series."""

    class Meta:
        db_table = "pace_tft_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pfs_brand_name_idx"),
        ]


class PaceTftPart(PacePartBase):
    """Toys for Trucks (TFT) -- PACE_TFT_parts."""

    class Meta:
        db_table = "pace_tft_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pfp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pfp_brand_price_idx"),
        ]


class PaceA1dCategory(PaceCategoryBase):
    """A1 Distributing (A1D) -- PACE_A1D_categories."""

    class Meta:
        db_table = "pace_a1d_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pac_parent_slug_idx"),
        ]


class PaceA1dBrand(PaceBrandBase):
    """A1 Distributing (A1D) -- PACE_A1D_brands."""

    class Meta:
        db_table = "pace_a1d_brands"


class PaceA1dSeries(PaceSeriesBase):
    """A1 Distributing (A1D) -- PACE_A1D_series."""

    class Meta:
        db_table = "pace_a1d_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pas_brand_name_idx"),
        ]


class PaceA1dPart(PacePartBase):
    """A1 Distributing (A1D) -- PACE_A1D_parts."""

    class Meta:
        db_table = "pace_a1d_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pap_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pap_brand_price_idx"),
        ]


class PaceApdCategory(PaceCategoryBase):
    """AllPro Distributing (APD) -- PACE_APD_categories."""

    class Meta:
        db_table = "pace_apd_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pzc_parent_slug_idx"),
        ]


class PaceApdBrand(PaceBrandBase):
    """AllPro Distributing (APD) -- PACE_APD_brands."""

    class Meta:
        db_table = "pace_apd_brands"


class PaceApdSeries(PaceSeriesBase):
    """AllPro Distributing (APD) -- PACE_APD_series."""

    class Meta:
        db_table = "pace_apd_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pzs_brand_name_idx"),
        ]


class PaceApdPart(PacePartBase):
    """AllPro Distributing (APD) -- PACE_APD_parts."""

    class Meta:
        db_table = "pace_apd_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pzp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pzp_brand_price_idx"),
        ]


class PaceRptCategory(PaceCategoryBase):
    """RPT Distributing (RPT) -- PACE_RPT_categories."""

    class Meta:
        db_table = "pace_rpt_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="prc_parent_slug_idx"),
        ]


class PaceRptBrand(PaceBrandBase):
    """RPT Distributing (RPT) -- PACE_RPT_brands."""

    class Meta:
        db_table = "pace_rpt_brands"


class PaceRptSeries(PaceSeriesBase):
    """RPT Distributing (RPT) -- PACE_RPT_series."""

    class Meta:
        db_table = "pace_rpt_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="prs_brand_name_idx"),
        ]


class PaceRptPart(PacePartBase):
    """RPT Distributing (RPT) -- PACE_RPT_parts."""

    class Meta:
        db_table = "pace_rpt_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="prp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="prp_brand_price_idx"),
        ]


class PaceAasCategory(PaceCategoryBase):
    """Alamo Auto Supply (AAS) -- PACE_AAS_categories."""

    class Meta:
        db_table = "pace_aas_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pmc_parent_slug_idx"),
        ]


class PaceAasBrand(PaceBrandBase):
    """Alamo Auto Supply (AAS) -- PACE_AAS_brands."""

    class Meta:
        db_table = "pace_aas_brands"


class PaceAasSeries(PaceSeriesBase):
    """Alamo Auto Supply (AAS) -- PACE_AAS_series."""

    class Meta:
        db_table = "pace_aas_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pms_brand_name_idx"),
        ]


class PaceAasPart(PacePartBase):
    """Alamo Auto Supply (AAS) -- PACE_AAS_parts."""

    class Meta:
        db_table = "pace_aas_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pmp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pmp_brand_price_idx"),
        ]


class PaceMwwCategory(PaceCategoryBase):
    """Midwest Wheel (MWW) -- PACE_MWW_categories."""

    class Meta:
        db_table = "pace_mww_categories"
        indexes = [
            django_db_models.Index(fields=["parent_slug"], name="pwc_parent_slug_idx"),
        ]


class PaceMwwBrand(PaceBrandBase):
    """Midwest Wheel (MWW) -- PACE_MWW_brands."""

    class Meta:
        db_table = "pace_mww_brands"


class PaceMwwSeries(PaceSeriesBase):
    """Midwest Wheel (MWW) -- PACE_MWW_series."""

    class Meta:
        db_table = "pace_mww_series"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "name"], name="pws_brand_name_idx"),
        ]


class PaceMwwPart(PacePartBase):
    """Midwest Wheel (MWW) -- PACE_MWW_parts."""

    class Meta:
        db_table = "pace_mww_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pwp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "price"], name="pwp_brand_price_idx"),
        ]


# =============================================================================================
# CONSOLIDATED PACE CATALOG -- one deduplicated set of tables built from the nine per-member
# pace_<member>_* landing tables by the `consolidate_pace_catalog` command. Replaces reading
# pace_catalog for this purpose.
#
# Deduplication key is ``object_id``, which is GLOBALLY STABLE across members -- verified, not
# assumed: all 197,799 parts that TSE and DPN both carry have byte-identical object_id values.
# It hashes the shared catalog identity, so part/name/image/ext/series agree across members
# essentially always (100% / 100% / 100% / 99.99% / 99.99%).
#
# What does NOT travel with that hash, and is therefore resolved or dropped here:
#   - category and subcategory diverge on 15% of shared parts (each distributor files the same
#     part differently), so these are resolved by most-frequent-wins across the members that
#     carry the part. The per-member tables remain authoritative for one distributor's own
#     filing; this is a canonical view, not a replacement for it.
#   - price, inventory, viewed and sales are deliberately absent. price turned out to be a
#     shared list price rather than any distributor's actual cost (it agrees 100% across
#     members), and the other three are per-member stock/telemetry -- none belong in a
#     consolidated catalog. Real pricing comes from each distributor's own API.
#
# The taxonomy tables are derived FROM THE PARTS rather than from the brands/categories/series
# indexes. That is what recovers the series data those indexes could not give us: each
# PACE_<member>_series index reports 9,396-16,845 documents but a plain walk is capped at 1,000,
# whereas every part carries its series name, so the complete unique set is recoverable here.
# Series rows deliberately carry no parts array -- the link is pace_parts.series.
# =============================================================================================
class PaceBrand(django_db_models.Model):
    """Unique brand across all PACE members, keyed by AAIA code."""

    aaia_brand_code = django_db_models.CharField(max_length=8, unique=True)
    name = django_db_models.CharField(max_length=255, db_index=True)
    slug = django_db_models.CharField(max_length=255, blank=True, default="")
    image = django_db_models.TextField(blank=True, default="")

    # TWO CATALOG REGIMES SHARE THIS TABLE -- filter on this flag rather than deleting.
    # 1,028 of the 1,656 codes start A6/A7/A8 and are not AAIA codes at all, but AAM
    # member-local line codes sitting in an aaia_brand_code column. Measured, not inferred:
    #   - NOT ONE of the 1,028 appears in more than one member (avg exactly 1.00), whereas 320
    #     of the 628 real codes are shared, averaging 2.47 members. A real AAIA code is an
    #     industry identifier, so being confined to a single distributor 1,028 times out of
    #     1,028 is decisive.
    #   - 1,022 of 1,028 have a name of <=3 characters ("SPC", "DOR", "RAY") against 25 of 628
    #     in the real regime, and only 69 carry a logo against 597 of 628.
    #   - Their parts are empty shells. Of Tri-State's 758,465 pseudo-regime parts: 0 have a
    #     description, 0 an image, 0 a price, 0 ACES fitment, 0 a series, and 1 a category.
    #     Names are bare "<code> <part number>" templates, e.g. "SPC 170IA55010C-340M".
    #   - They are still useful: `part` is the real manufacturer part number and
    #     `part_search` its normalised variants, so they serve as a part-number
    #     cross-reference for lines (Dorman, Raybestos, SKF, ...) that appear nowhere in
    #     PACE under a real AAIA code. A second catalog layer, not duplicates.
    # Concentrated in TSE (52.4% of its rows) and DPN (27.7%); six of the nine members have
    # essentially none. Across everything ingested it is 1,024,218 of 5,123,431 rows (20%).
    has_real_aaia_code = django_db_models.BooleanField(default=True, db_index=True)

    # Which member distributors carry this brand, e.g. ["DPN", "LOR", "TSE"].
    member_codes = django_db_models.JSONField(default=list, blank=True)
    part_count = django_db_models.IntegerField(default=0)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_brands"

    def __str__(self) -> str:
        return "{} ({})".format(self.name, self.aaia_brand_code)


class PaceCategory(django_db_models.Model):
    """Unique top-level category name across all PACE members."""

    name = django_db_models.CharField(max_length=255, unique=True)
    member_codes = django_db_models.JSONField(default=list, blank=True)
    part_count = django_db_models.IntegerField(default=0)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_categories"

    def __str__(self) -> str:
        return self.name


class PaceSubcategory(django_db_models.Model):
    """Unique (category, subcategory) pair. Subcategory names are not unique on their own --
    the same name recurs under different categories -- so the parent is part of the key."""

    category = django_db_models.CharField(max_length=255, db_index=True)
    name = django_db_models.CharField(max_length=255, db_index=True)
    member_codes = django_db_models.JSONField(default=list, blank=True)
    part_count = django_db_models.IntegerField(default=0)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_subcategories"
        unique_together = [["category", "name"]]

    def __str__(self) -> str:
        return "{} / {}".format(self.category, self.name)


class PaceSeries(django_db_models.Model):
    """Unique (brand, series) pair -- series names repeat across brands, so the brand is part
    of the key. No parts array: the link is pace_parts.series."""

    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)
    brand = django_db_models.CharField(max_length=255, blank=True, default="")
    name = django_db_models.CharField(max_length=255, db_index=True)
    member_codes = django_db_models.JSONField(default=list, blank=True)
    part_count = django_db_models.IntegerField(default=0)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_series"
        unique_together = [["aaia_brand_code", "name"]]

    def __str__(self) -> str:
        return "{} / {}".format(self.brand, self.name)


class PacePart(django_db_models.Model):
    """One row per unique part across all nine PACE members, keyed by the globally stable
    object_id. See this section's header for what is resolved and what is deliberately absent."""

    object_id = django_db_models.CharField(max_length=64, unique=True)
    catalog_object_id = django_db_models.CharField(max_length=255, db_index=True)
    aaia_brand_code = django_db_models.CharField(max_length=8, db_index=True)
    part = django_db_models.CharField(max_length=128, db_index=True)
    brand = django_db_models.CharField(max_length=255, blank=True, default="")

    name = django_db_models.TextField(blank=True, default="")
    ext = django_db_models.TextField(blank=True, default="")
    slug = django_db_models.TextField(blank=True, default="")
    image = django_db_models.TextField(blank=True, default="")
    has_image = django_db_models.BooleanField(default=False)

    # Resolved by most-frequent-wins across the members carrying this part; they disagree on
    # roughly 15% of shared parts.
    category = django_db_models.CharField(max_length=255, blank=True, default="", db_index=True)
    subcategory = django_db_models.CharField(max_length=255, blank=True, default="")
    series = django_db_models.CharField(max_length=255, blank=True, default="")

    # -1 / 0 = no ACES fitment, 1 = fitment present. Only aces == 1 rows carry years/fitment.
    aces = django_db_models.IntegerField(default=0, db_index=True)
    part_search = django_db_models.JSONField(default=list, blank=True)

    # DISPLAY ONLY -- never cross-product these; see PacePartBase for the full explanation.
    # Authoritative fitment is fitment["BaseVehicleID"] joined to VcdbVehicle.base_vehicle_id.
    makes = django_db_models.JSONField(default=list, blank=True)
    models = django_db_models.JSONField(default=list, blank=True)
    years = django_db_models.JSONField(default=list, blank=True)
    fitment = django_db_models.JSONField(default=dict, blank=True)

    # False when aaia_brand_code is an AAM member-local jobber line code rather than a real
    # AAIA code -- see PaceBrand.has_real_aaia_code. Mirrored onto the part so the ~1.02M
    # line-code rows can be filtered without a join.
    #
    # These rows are KEPT on purpose. They carry no description, image, price, category,
    # series or fitment, so they are useless for catalog display -- but `part` is the real
    # manufacturer part number and `part_search` holds its normalised variants, which makes
    # them a legitimate part-number cross-reference for the traditional hard-parts lines
    # (Dorman, Raybestos, Standard, Centric, SKF, Timken, Gates). None of those manufacturers
    # appears anywhere in PACE under a real AAIA code, so this is a second catalog layer
    # rather than duplicates of the branded catalog. Filter on the flag; do not delete.
    has_real_aaia_code = django_db_models.BooleanField(default=True, db_index=True)

    # Which member distributors carry this part, e.g. ["DPN", "TSE"].
    member_codes = django_db_models.JSONField(default=list, blank=True)
    member_count = django_db_models.PositiveSmallIntegerField(default=0, db_index=True)

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "pace_parts"
        indexes = [
            django_db_models.Index(fields=["aaia_brand_code", "part"], name="pp_brand_part_idx"),
            django_db_models.Index(fields=["aaia_brand_code", "series"], name="pp_brand_series_idx"),
        ]

    def __str__(self) -> str:
        return "{} {}".format(self.aaia_brand_code, self.part)


class BrandPaceBrandMapping(django_db_models.Model):
    """
    PaceBrand -> Brands, resolved by ``sync_pace_brands_to_brands``: exact AAIA code, then
    compact key, then fuzzy word-prefix -- the same three phases as the TSE/AllPro/Keystone/DLG
    syncs (src.integrations.utils.brand_matching).

    Exists because PACE brand codes do NOT line up with ours: only 366 of PACE's 628 real AAIA
    codes (58%) match a ``Brands.aaia_code`` outright, and PACE and Brands demonstrably assign
    different codes to the same company (Putco BCJH vs FKLF, Covercraft BBLQ vs FQMN,
    Competition Clutch GPTP vs BXVR). Without this mapping, counting how much of PACE we already
    carry has to fall back to matching part numbers alone, which overcounts badly -- 55% on a
    part-number-only join against 25% on brand+part.

    ``match_phase`` records which phase resolved the row, so a fuzzy result can be reviewed or
    reverted without disturbing the exact-code ones.
    """

    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="pace_brand_mappings")
    pace_brand = django_db_models.ForeignKey(
        PaceBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )

    # "aaia_code" | "compact_key" | "fuzzy" -- provenance, same reasoning as
    # MasterPart.product_type_source: the inferential tier can be reverted on its own.
    match_phase = django_db_models.CharField(max_length=16, blank=True, default="")

    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_pace_brand_mapping"
        unique_together = ["brand", "pace_brand"]
        indexes = [
            django_db_models.Index(fields=["match_phase"], name="bpbm_phase_idx"),
        ]

    def __str__(self) -> str:
        return "{} -> {}".format(self.pace_brand_id, self.brand_id)


class ApolloPhoneReveal(django_db_models.Model):
    """
    One row per person whose direct dial was requested from Apollo's enrichment API.

    WHY THIS TABLE EXISTS
    ---------------------
    Apollo will not return a direct dial synchronously. ``people/match`` and
    ``people/bulk_match`` both reject ``reveal_phone_number`` with HTTP 400
    ``SEARCH.VALIDATION.WEBHOOK_URL_REQUIRED`` unless a ``webhook_url`` is supplied, because
    phone resolution runs asynchronously on their side and the result is POSTed back minutes
    later. There is no polling endpoint to read it from -- the callback is the only delivery
    channel, so a reachable endpoint plus somewhere to land the payload is the minimum viable
    setup. Hence this table and ``/api/apollo/phone-webhook/``.

    A row is INSERTed by ``reveal_apollo_phones`` at request time with ``status="requested"``
    and UPDATEd in place when the callback arrives. Rows that never leave "requested" are
    reveals Apollo dropped or never resolved -- those still cost a credit, so the stale ones
    are worth reviewing before re-requesting.

    TWO TRAPS
    ---------
    1. Apollo validates ``webhook_url`` for *format only*, not reachability. Posting a reveal
       with an unroutable URL returns HTTP 200 and silently spends the credit -- the result is
       POSTed into the void. Confirmed against ``https://example.invalid/hook``. So the base
       URL must be right before a batch is fired, not after.
    2. The callback carries no auth header of its own and Apollo cannot be configured to add
       one, so the shared secret rides in the query string and is compared with
       ``hmac.compare_digest``. Treat it as a bearer credential: anything holding the URL can
       write rows here.
    """

    apollo_person_id = django_db_models.CharField(max_length=64, unique=True)

    # Snapshotted at request time from the search/enrich payload, so a row is readable without
    # joining back to whatever produced it. Not authoritative -- the callback may disagree.
    name = django_db_models.CharField(max_length=255, blank=True, default="")
    title = django_db_models.CharField(max_length=255, blank=True, default="")
    email = django_db_models.CharField(max_length=255, blank=True, default="")
    organization_domain = django_db_models.CharField(max_length=255, blank=True, default="")

    # "requested" -> "received" | "no_phone". Never deleted on re-request; the row is reused.
    status = django_db_models.CharField(max_length=16, default="requested")

    # Normalised list of {"raw": str, "sanitized": str, "type": str} pulled off the callback.
    phone_numbers = django_db_models.JSONField(default=list, blank=True)

    # The callback body verbatim. Apollo's phone payload shape is undocumented and has changed
    # before; keeping it means a reshape can be re-derived without re-spending credits.
    raw_payload = django_db_models.JSONField(default=dict, blank=True, encoder=DjangoJSONEncoder)

    requested_at = django_db_models.DateTimeField(default=timezone.now)
    received_at = django_db_models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "apollo_phone_reveal"
        indexes = [
            django_db_models.Index(fields=["organization_domain"], name="apr_org_domain_idx"),
            django_db_models.Index(fields=["status"], name="apr_status_idx"),
        ]

    def __str__(self) -> str:
        return "{} ({})".format(self.name or self.apollo_person_id, self.status)


class EdiControlNumber(django_db_models.Model):
    """
    Monotonic X12 control-number counters, one row per (partner_id, kind).

    These cannot come from a clock. A duplicate ISA13 is a rejected interchange, and because
    Rough Country publishes no 997 for our 850s a rejection is *silent* -- the shop sees a
    submitted PO, nothing ever ships, and nobody finds out until the customer calls. So
    ``next_value`` takes a row lock and increments inside the caller's transaction, which is
    the only way two concurrent submits cannot mint the same number.

    Separate from EdiDocument on purpose: a document row is written once per interchange and
    kept forever, while this is a single hot row per counter that every send contends on.

    ``partner_id`` here is OUR OWN ISA06 for one company's mailbox (Alluvia assigns each shop
    its own), so the counters are naturally per shop and per distributor: two companies ordering
    from Rough Country keep independent sequences, which is required, since each has its own
    interchange history with the partner.
    """

    KIND_INTERCHANGE = "isa"  # ISA13 -- 9 digits, unique per partner for the life of the account
    KIND_GROUP = "gs"  # GS06
    KIND_TRANSACTION = "st"  # ST02

    partner_id = django_db_models.CharField(max_length=15)
    kind = django_db_models.CharField(max_length=16)
    value = django_db_models.BigIntegerField(default=0)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "edi_control_numbers"
        unique_together = ("partner_id", "kind")
        indexes = [
            django_db_models.Index(fields=["partner_id", "kind"], name="edi_ctl_partner_kind_idx"),
        ]

    def __str__(self) -> str:
        return "{}/{} = {}".format(self.partner_id, self.kind, self.value)


class EdiDocument(django_db_models.Model):
    """
    Every X12 interchange we send or receive, stored verbatim alongside what we made of it.

    This is the audit trail. For an API distributor that role is played by
    PurchaseOrderSubmissionAttempt.request_payload/response_payload, which for an EDI partner
    would otherwise be empty -- there is no request and no response, only files in a directory.

    It is also the deduplication key. FTP has no delivery semantics: the collector deliberately
    leaves anything it could not archive in place so the next run finds it again, which makes
    inbound delivery at-least-once. Without the unique constraint below, a replayed 810 would
    create a second invoice and a replayed 855 would re-apply quantities.

    ``purchase_order`` is nullable because a document is stored BEFORE it is matched -- an 855
    naming a PO we do not have must still land somewhere a human can find it (status
    UNMATCHED), never be dropped on the floor.
    """

    direction = django_db_models.PositiveSmallIntegerField()
    direction_name = django_db_models.CharField(max_length=16)
    # The other side's ISA id: who sent it to us, or who we sent it to.
    partner_id = django_db_models.CharField(max_length=15)
    # ST01 -- "850", "855", "856", "810", "997".
    doc_type = django_db_models.CharField(max_length=8)
    interchange_control_number = django_db_models.CharField(max_length=32)
    group_control_number = django_db_models.CharField(max_length=32, null=True, blank=True)
    transaction_control_number = django_db_models.CharField(max_length=32, null=True, blank=True)
    # As it sat in the mailbox. Alluvia's names embed "~", their own segment terminator, so
    # nothing may ever infer a delimiter from this value.
    filename = django_db_models.CharField(max_length=255, null=True, blank=True)
    raw_payload = django_db_models.TextField()
    parsed_payload = django_db_models.JSONField(null=True, blank=True, encoder=DjangoJSONEncoder)
    # Which company's mailbox this went through. Not nullable: every document is sent or
    # collected under exactly one company's order account, and the dedup constraint below is
    # only correct when it is scoped this way -- our outbound control numbers restart at 1 per
    # shop, so two shops' first 850s would otherwise collide on the same interchange number.
    company_provider = django_db_models.ForeignKey(
        "CompanyProviders",
        on_delete=django_db_models.CASCADE,
        related_name="edi_documents",
    )
    purchase_order = django_db_models.ForeignKey(
        "PurchaseOrder",
        on_delete=django_db_models.SET_NULL,
        related_name="edi_documents",
        null=True,
        blank=True,
    )
    status = django_db_models.PositiveSmallIntegerField()
    status_name = django_db_models.CharField(max_length=32)
    error_message = django_db_models.TextField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "edi_documents"
        # The dedup guarantee. Scoped by company because control numbers are per mailbox, and by
        # direction because our own outbound sequence and the partner's inbound one are
        # independent and will collide by chance.
        unique_together = ("company_provider", "direction", "interchange_control_number")
        indexes = [
            django_db_models.Index(fields=["company_provider"], name="edi_doc_cp_idx"),
            django_db_models.Index(fields=["purchase_order"], name="edi_doc_po_idx"),
            django_db_models.Index(fields=["doc_type", "status"], name="edi_doc_type_status_idx"),
            django_db_models.Index(fields=["created_at"], name="edi_doc_created_idx"),
        ]

    def __str__(self) -> str:
        return "{} {} {} ({})".format(
            self.direction_name, self.doc_type, self.interchange_control_number, self.status_name
        )


class ThoroughbredBrand(django_db_models.Model):
    """Thoroughbred Diesel brand, discovered as a distinct value of the catalog's bare `b` field --
    HawkSearch has no separate brand-list endpoint, so brands are only known by crawling the
    catalog itself. name is the natural key, same shape as WheelProsBrand (no AAIA code --
    Thoroughbred brands are bare names, not AAIA-coded)."""

    name = django_db_models.CharField(max_length=255, unique=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thoroughbred_brands"

    def __str__(self) -> str:
        return self.name


class BrandThoroughbredBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="thoroughbred_brand_mappings"
    )
    thoroughbred_brand = django_db_models.ForeignKey(
        ThoroughbredBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_thoroughbred_brand_mapping"
        unique_together = [["brand", "thoroughbred_brand"]]


class ThoroughbredParts(django_db_models.Model):
    """One row per HawkSearch doc (id/sku/url are 1:1:1 per the distributor's own index).
    external_id is HawkSearch's own Solr `id` -- the field HawkSearch itself treats as row
    identity, used as ProviderPart.provider_external_id directly. sku is Thoroughbred's own
    reseller SKU (often brand-prefixed over the manufacturer's own number, e.g.
    "GAR851824-5001S") -- it is NOT a clean manufacturer part number, but it is the only
    identifier-like field this feed has, so it is what MasterPart.part_number/sku get set to
    (see master_parts.py's Thoroughbred ingest). price is parsed from the zero-padded Solr
    string. inventory has the 99999999 unlimited/dropship sentinel clamped to NULL before
    storage, never persisted raw. vehicleid is the raw int list straight off the doc -- fitment
    sync reads it directly, no junction table."""

    brand = django_db_models.ForeignKey(
        ThoroughbredBrand, on_delete=django_db_models.CASCADE, related_name="parts", null=True
    )
    external_id = django_db_models.CharField(max_length=64, unique=True)
    sku = django_db_models.CharField(max_length=255, db_index=True)
    url = django_db_models.TextField(null=True, blank=True)
    title = django_db_models.CharField(max_length=512, null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    price = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    inventory = django_db_models.IntegerField(null=True, blank=True)
    # HawkSearch "it": regular/child/parent/group.
    item_type = django_db_models.CharField(max_length=32, null=True, blank=True)
    # HawkSearch "kitshortdescription" -- fitment/compliance notes, NOT marketing copy.
    kit_short_description = django_db_models.TextField(null=True, blank=True)
    vehicleid = django_db_models.JSONField(null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thoroughbred_parts"
        indexes = [
            django_db_models.Index(fields=["brand", "sku"], name="tbd_brand_sku_idx"),
        ]

    def __str__(self) -> str:
        return "{} ({})".format(self.sku, self.external_id)


class ThoroughbredCompanyPricing(django_db_models.Model):
    """Per-company dealer cost: cost = price * (1 - markup/100), where markup comes from
    CompanyProviders.credentials["markup"] -- see services/thoroughbred.py:dealer_cost_from_retail.
    markup_percent_applied is kept purely as an audit trail of what percentage produced it (no
    raw per-company feed exists to reconcile against, unlike AllPro/TSE)."""

    part = django_db_models.ForeignKey(
        ThoroughbredParts, on_delete=django_db_models.CASCADE, related_name="company_pricing"
    )
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="thoroughbred_company_pricing"
    )
    cost = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    markup_percent_applied = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thoroughbred_company_pricing"
        unique_together = [["part", "company"]]


class ThoroughbredVehicle(django_db_models.Model):
    """Thoroughbred's own private vehicle-id decode table (NOT VcdbVehicle -- these ids are
    Thoroughbred's own scheme, walked via the three chained ajax.aspx GetYears/GetModels/
    GetVehicle endpoints over 8 hardcoded makes, and only decode to year/make/model; there is no
    submodel/engine/drive_type in this scheme, so MasterPartFitment rows sourced from here always
    carry "" for those three fields). A decode miss (e.g. the confirmed orphan vehicle id 1678,
    referenced by products but unreachable via the picker walk) is simply absent here -- callers
    must treat it as "drop this fitment edge," never a hard failure."""

    vehicle_id = django_db_models.IntegerField(unique=True)
    year = django_db_models.IntegerField()
    make = django_db_models.CharField(max_length=128)
    model = django_db_models.CharField(max_length=128)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "thoroughbred_vehicles"
        indexes = [
            django_db_models.Index(fields=["make", "model", "year"], name="tbd_veh_mmy_idx"),
        ]

    def __str__(self) -> str:
        return "{} {} {} (vid={})".format(self.year, self.make, self.model, self.vehicle_id)


class XdpBrand(django_db_models.Model):
    """One brand XDP sells, discovered from the SearchSpring index's ``manufacturer_name`` facet
    (242 values covering 99.97% of the index as of 2026-10-28). The Miva catalog API carries no
    brand field at all, so SearchSpring is the only source for this -- same situation as
    ThoroughbredBrand, and likewise a bare name with no AAIA code anywhere in the schema.

    XDP's own house brand is one row here, named "XDP", and is the only brand with a real dealer
    cost feed behind it (see XdpCompanyPricing.cost_source)."""

    name = django_db_models.CharField(max_length=255, unique=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "xdp_brands"

    def __str__(self) -> str:
        return self.name


class BrandXdpBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(Brands, on_delete=django_db_models.CASCADE, related_name="xdp_brand_mappings")
    xdp_brand = django_db_models.ForeignKey(XdpBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings")
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_xdp_brand_mapping"
        unique_together = [["brand", "xdp_brand"]]


class XdpPart(django_db_models.Model):
    """
    One row per product in XDP's SearchSpring index -- the catalog source of record here, NOT the
    Miva ``Runtime_ProductList_Load_Query`` dump. That matters: both sources exist and neither is
    a superset, but SearchSpring is the better spine because it is already flat. XDP's wheel
    products have size/finish variants, and in SearchSpring the children are their own indexed
    rows carrying their own sku/mpn/price (1,887 of 1,888 measured on Fuel Off-Road); the Miva
    dump, by contrast, both carries the non-sellable grouping rows AND is missing some children
    outright (confirmed: variant code 15315 is absent from it).

    ``code`` is Miva's own product code (SearchSpring ``uid``) and is the natural key: it is
    present on every indexed row, including variant children, and is what ``provider_external_id``
    is set to. ``product_id`` is Miva's numeric id (SearchSpring ``product_id``), kept because the
    Miva side joins on it.

    ``sku`` is XDP's own reseller SKU, usually brand-prefixed (e.g. "MHTD53818901750",
    "ARX880563"). ``mpn`` is the clean manufacturer part number off the same row ("D53818901750",
    "880563"). Unlike Thoroughbred -- which has no clean MPN at all and therefore has to use its
    prefixed sku as MasterPart.part_number -- XDP gives us both, so part_number/sku on MasterPart
    are set from ``mpn`` and match across providers properly. See
    master_parts._ingest_xdp_parts_for_mapped_brands.

    ``is_variant_parent`` marks a grouping row (no sku of its own, ``price`` is the minimum
    variant price). Those are NOT sellable and are deliberately excluded from MasterPart
    creation; they are stored only so the children-not-separately-indexed backstop has a
    worklist. 2,879 of 60,539 rows (4.8%) are parents.

    ``quantity`` is XDP-wide stock from the *primary* connection's dealer feed and covers the XDP
    house brand only -- it is null for every resold brand, because XDP exposes no quantity for
    those anywhere un-gated. ``in_stock`` (SearchSpring ``quickships``) is the only stock signal
    that covers the whole catalog, and it is a boolean, not a count. Per-company quantity lives
    on XdpCompanyPricing.quantity, same split NtwParts/NtwCompanyPricing uses.
    """

    brand = django_db_models.ForeignKey(XdpBrand, on_delete=django_db_models.CASCADE, related_name="parts", null=True)
    code = django_db_models.CharField(max_length=64, unique=True)
    product_id = django_db_models.CharField(max_length=64, null=True, blank=True, db_index=True)
    sku = django_db_models.CharField(max_length=255, null=True, blank=True, db_index=True)
    mpn = django_db_models.CharField(max_length=255, null=True, blank=True, db_index=True)
    name = django_db_models.CharField(max_length=512, null=True, blank=True)
    short_desc = django_db_models.TextField(null=True, blank=True)
    url = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    # XDP's public retail price. For a variant parent this is the minimum variant price.
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    # MAP from the house-brand dealer feed; null for resold brands.
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    # SearchSpring "quickships" -- in stock yes/no, the only catalog-wide stock signal.
    in_stock = django_db_models.BooleanField(null=True, blank=True)
    limited_stock = django_db_models.BooleanField(null=True, blank=True)
    # Numeric stock, house brand only (primary connection's feed). See class docstring.
    quantity = django_db_models.IntegerField(null=True, blank=True)
    # What the feed literally said before clamping: negative means oversold/backordered (48 of
    # 449 rows, as low as -133). Kept for audit so the clamp in `quantity` stays explainable.
    quantity_raw = django_db_models.IntegerField(null=True, blank=True)
    weight = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    width = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    length = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    height = django_db_models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)
    application = django_db_models.TextField(null=True, blank=True)
    product_type = django_db_models.CharField(max_length=255, null=True, blank=True)
    is_variant_parent = django_db_models.BooleanField(default=False)
    # Raw ">"-delimited fitment paths off SearchSpring's parts_finder_data hierarchy, e.g.
    # ["2017>Ford>F-250 Super Duty>6.7 V8 DIESEL", ...]. Stored as a list on the part rather than
    # in a junction table for the same reason ThoroughbredParts.vehicleid is: the fitment sync
    # reads it directly, and the junction form would be ~1.5M narrow rows for no query benefit
    # (Postgres is not the YMM query layer -- Meilisearch is).
    #
    # Written by the standalone tree walk, NOT by the catalog fetch -- see
    # xdp.fetch_and_save_xdp_fitment_paths. Wildcard "All" nodes are filtered out at the client
    # before they ever reach here; a path whose last segment is "All" would otherwise duplicate
    # the whole catalog at that level of the tree.
    fitment_paths = django_db_models.JSONField(null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "xdp_parts"
        indexes = [
            django_db_models.Index(fields=["brand", "mpn"], name="xdp_brand_mpn_idx"),
        ]

    def __str__(self) -> str:
        return "{} ({})".format(self.sku or self.name or "?", self.code)


class XdpCompanyPricing(django_db_models.Model):
    """
    Per-company XDP cost. Two different sources, and ``cost_source`` records which one produced
    the row -- do not infer it from the numbers:

    - ``feed``: XDP's own house brand, read from that company's own dealer CSV
      (``credentials["feed_url"]``). This is a real wholesale cost. 449 parts in the measured
      feed, every one joining to SearchSpring on sku and mpn alike.
    - ``markup``: every resold brand, computed as ``price * (1 - markup/100)`` from
      ``credentials["markup"]`` -- XDP publishes no wholesale number for these, so there is
      nothing to reconcile against. ``markup_percent_applied`` is the audit trail of what
      percentage produced the figure, same as ThoroughbredCompanyPricing.

    A company that supplies a markup but no feed_url simply gets ``markup`` rows for everything,
    house brand included. The reverse (feed but no markup) is not possible -- markup is required
    at connect time.

    ``quantity`` is this company's own feed quantity, already clamped at >= 0 (the feed reports
    negatives for oversold lines). Null for resold brands.
    """

    part = django_db_models.ForeignKey(XdpPart, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="xdp_company_pricing"
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    quantity = django_db_models.IntegerField(null=True, blank=True)
    markup_percent_applied = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    # "feed" | "markup" -- see class docstring.
    cost_source = django_db_models.CharField(max_length=16, null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "xdp_company_pricing"
        unique_together = [["part", "company"]]


class RandysBrand(django_db_models.Model):
    """
    One row per ``vendor`` string in RANDYS' Convermax index -- 14 of them, and every one is a
    house or exclusively-distributed brand (Yukon Gear & Axle, Zumbrota Drivetrain, USA Standard
    Gear, ICON Vehicle Dynamics, Carli Suspension, Van Compass, Dynatrac, BulletProof Hitches,
    Adams Driveshaft, Cognito, ICON Alloys...).

    ``name`` is the vendor string verbatim, which means near-duplicates are expected rather than
    a bug to clean up on read: the index carries both "Yukon Gear and Axle" (4,887 parts) and
    "Yukon Gear & Axle" (11). They are separate vendor values on RANDYS' side, so they get
    separate rows here and the brand-mapping step is what collapses them onto one ``Brands`` row.
    """

    name = django_db_models.CharField(max_length=255, unique=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "randys_brands"


class BrandRandysBrandMapping(django_db_models.Model):
    brand = django_db_models.ForeignKey(
        Brands, on_delete=django_db_models.CASCADE, related_name="randys_brand_mappings"
    )
    randys_brand = django_db_models.ForeignKey(
        RandysBrand, on_delete=django_db_models.CASCADE, related_name="brand_mappings"
    )
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "brand_randys_brand_mapping"
        unique_together = [["brand", "randys_brand"]]


class RandysPart(django_db_models.Model):
    """
    One row per product in RANDYS' public Convermax index. 17,314 measured, which is exactly the
    product count their Shopify ``/products.json`` pages out to -- the index is the whole catalog,
    not a subset, which is why it is the catalog of record here.

    ``code`` is the Shopify product id and is the natural key: unique across all 17,314 rows, and
    what ``provider_external_id`` is set to. ``sku`` is deliberately NOT unique -- 71 skus are
    shared by 2+ products (97 rows), so a sku-keyed table would silently drop them. That also
    means the inventory join (Item -> sku) is one-to-many and applies a quantity to every part
    carrying that sku; see services.randys.apply_randys_inventory_file.

    ``price`` is RANDYS' published retail. There is no dealer cost anywhere in this integration
    yet -- their stock push carries quantity only -- so nothing here is a wholesale figure. When
    per-company cost arrives it lands in its own RandysCompanyPricing table alongside, the same
    split every other distributor uses.

    ``quantity`` is RANDYS-wide stock from the newest inventory file, not per-company: their
    warehouse stock is the same number whichever dealer is asking. It is null until the first file
    lands. ``in_stock`` comes from the index's own coarse stock facet and is the only signal that
    covers the catalogue before then -- quantities are not published anywhere public (their
    Storefront API token lacks the inventory scope, confirmed).

    ``fitment_rows`` is the Year/Make/Model/Drive/Differential rows from ymm/fitments.json stored
    verbatim. They arrive as real tuples, one object per vehicle, so no cross-producting of flat
    make/model lists is involved at any point. ``Year`` inside them is a RANGE-AND-LIST string
    ("1992 - 1994, 1996 - 1997, 1999, 2001 - 2003") and must be expanded, never parsed as an int;
    services.randys.expand_randys_year_field is the only thing that should read it.
    """

    brand = django_db_models.ForeignKey(
        RandysBrand, on_delete=django_db_models.CASCADE, related_name="parts", null=True
    )
    code = django_db_models.CharField(max_length=64, unique=True)
    sku = django_db_models.CharField(max_length=255, null=True, blank=True, db_index=True)
    title = django_db_models.CharField(max_length=512, null=True, blank=True)
    handle = django_db_models.CharField(max_length=512, null=True, blank=True)
    url = django_db_models.TextField(null=True, blank=True)
    description = django_db_models.TextField(null=True, blank=True)
    image_url = django_db_models.TextField(null=True, blank=True)
    image_urls = django_db_models.JSONField(null=True, blank=True)
    # RANDYS' published retail price -- NOT a dealer cost. See class docstring.
    price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    compare_at_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    # Coarse catalogue-wide stock flag from the index; the only stock signal that exists publicly.
    in_stock = django_db_models.BooleanField(null=True, blank=True)
    # RANDYS-wide quantity from the SFTP inventory push. Null until the first file arrives.
    quantity = django_db_models.IntegerField(null=True, blank=True)
    inventory_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    weight_grams = django_db_models.IntegerField(null=True, blank=True)
    category = django_db_models.CharField(max_length=255, null=True, blank=True)
    sub_category = django_db_models.CharField(max_length=255, null=True, blank=True)
    # "Vehicle Specific" | "Universal Fit" | "No Fitment Data" | "Wheel"
    fitment_type = django_db_models.CharField(max_length=64, null=True, blank=True)
    # Axle/diff codes the index exposes on 4,512 parts -- RANDYS' own differential taxonomy.
    differential_codes = django_db_models.JSONField(null=True, blank=True)
    differential_brands = django_db_models.JSONField(null=True, blank=True)
    wheel_diameter = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_width = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_offset = django_db_models.CharField(max_length=32, null=True, blank=True)
    wheel_bolt_pattern = django_db_models.CharField(max_length=64, null=True, blank=True)
    tags = django_db_models.JSONField(null=True, blank=True)
    # Verbatim ymm/fitments.json rows. Year is a range-and-list string -- see class docstring.
    fitment_rows = django_db_models.JSONField(null=True, blank=True)
    fitment_row_count = django_db_models.IntegerField(null=True, blank=True)
    # True when fitments.json returned exactly its 1000-row cap, i.e. rows were almost certainly
    # truncated. The endpoint supports no paging, so this records the loss instead of hiding it.
    fitment_truncated = django_db_models.BooleanField(default=False)
    fitment_synced_at = django_db_models.DateTimeField(null=True, blank=True)
    raw_data = django_db_models.JSONField(null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "randys_parts"
        indexes = [
            django_db_models.Index(fields=["brand", "sku"], name="randys_brand_sku_idx"),
        ]


class RandysCompanyPricing(django_db_models.Model):
    """
    Per-company RANDYS pricing for a catalog row (RandysPart). Same split Meyer and Keystone use:
    catalog and the RANDYS-wide quantity live on RandysPart, and anything that differs by dealer
    lives here.

    ``cost`` has two sources, and ``cost_source`` always says which:

    * ``"feed"`` -- real per-dealer cost from a pricing file RANDYS delivered.
    * ``"markup"`` -- derived from the company's own markup off RANDYS' retail
      (``cost = retail * (1 - markup/100)``), the same stand-in XDP and Thoroughbred use. RANDYS'
      push carries ``Item,Stock`` only today and no wholesale figure is reachable publicly, so
      this is what gives a connected company a cost basis in the meantime.

    A company with neither gets no row at all. That is deliberate: writing retail with a null
    cost would present RANDYS' own retail price as if it were the dealer's, which is worse than
    having no price. ``retail_price``/``msrp`` are still carried as the published reference
    alongside a real cost.
    """

    part = django_db_models.ForeignKey(RandysPart, on_delete=django_db_models.CASCADE, related_name="company_pricing")
    company = django_db_models.ForeignKey(
        Company, on_delete=django_db_models.CASCADE, related_name="randys_company_pricing"
    )
    cost = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    jobber_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    map_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    retail_price = django_db_models.DecimalField(max_digits=12, decimal_places=2, null=True, blank=True)
    # Markup percent used when cost_source == "markup"; null when cost came from a feed.
    markup_percent_applied = django_db_models.DecimalField(max_digits=5, decimal_places=2, null=True, blank=True)
    # "feed" (real per-dealer cost RANDYS delivered) | "markup" (derived from the company's own
    # markup off RANDYS' retail). Never null when cost is set, so the two can't be confused.
    cost_source = django_db_models.CharField(max_length=16, null=True, blank=True)
    created_at = django_db_models.DateTimeField(auto_now_add=True)
    updated_at = django_db_models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "randys_company_pricing"
        unique_together = [["part", "company"]]
