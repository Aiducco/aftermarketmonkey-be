"""
Configure a direct brand (Demon): the DirectBrand row (house company, brand company, order email, sender
addresses) and, for the brand's own company, an approved connection plus the free full plan.

    manage.py configure_direct_brand --kind DEMON --house-company-id 58 --brand-company-id 62 \
        --order-email orders@example.com --sender-email stock@example.com [--dry-run]

Safe to re-run: only the options given change anything (--sender-email replaces the whole list).

    manage.py configure_direct_brand --kind DEMON --staging-setup --settings=conf.settings_staging

Staging only (called by seed_staging after every catalog refresh): links the DEMON POWERSPORTS brand to the provider,
creates the "Staging Demon House" and "Staging Demon Brand" companies and demon@example.test, and configures the
brand with the order email from settings.DIRECT_BRANDS_STAGING_ORDER_EMAIL. Refuses any other settings module.
"""
import os
import secrets

from django.conf import settings
from django.contrib.auth.models import User
from django.core.management import call_command
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from src import enums as src_enums
from src import models as src_models
from src.api.services import direct_brands as direct_brands_services
from src.api.services import onboarding as onboarding_services

KINDS = {"DEMON": src_enums.BrandProviderKind.DEMON}

# The free full plan of the brand's own company (OQ-3): resolves to Pack (billing._plan_key), is never an expired
# trial (no manual_trial_granted_at), has no Stripe customer (no subscription_id) and is kept out of CRM and plan
# emails (is_internal).
STAGING_SETTINGS = {"conf.settings_staging"}
STAGING_BRAND_NAME = "DEMON POWERSPORTS"
STAGING_HOUSE_COMPANY_NAME = "Staging Demon House"
STAGING_BRAND_COMPANY_NAME = "Staging Demon Brand"
STAGING_BRAND_USER_EMAIL = "demon@example.test"

BRAND_COMPANY_PLAN_FIELDS = {
    "subscription_plan": "pack",
    "subscription_status": "active",
    "subscription_id": None,
    "subscription_period_end": None,
    "manual_trial_granted_at": None,
    "is_internal": True,
}


class Command(BaseCommand):
    help = "Configure a direct brand: DirectBrand fields, and the brand company's connection and free Pack plan."

    def add_arguments(self, parser):
        parser.add_argument("--kind", required=True, choices=sorted(KINDS))
        parser.add_argument("--house-company-id", type=int, default=None)
        parser.add_argument("--brand-company-id", type=int, default=None)
        parser.add_argument("--order-email", type=str, default=None)
        parser.add_argument("--sender-email", action="append", default=None, help="Repeat for several addresses.")
        parser.add_argument("--dry-run", action="store_true", help="Print the planned changes and write nothing.")
        parser.add_argument(
            "--staging-setup",
            action="store_true",
            help="Staging only: link the brand and create the staging house and brand companies and user.",
        )
        parser.add_argument("--password", default=os.environ.get("STAGING_SEED_PASSWORD", ""))

    def handle(self, *args, **options):
        if options["staging_setup"]:
            if settings.SETTINGS_MODULE not in STAGING_SETTINGS:
                raise CommandError("--staging-setup only runs with --settings=conf.settings_staging")
            if settings.DATABASES["default"]["HOST"] in settings.PRODUCTION_HOSTS:
                raise CommandError("DATABASE_HOST is production; refusing")
            staging_setup(self.stdout, options["kind"], options["password"])
            return
        provider = src_models.Providers.objects.filter(kind=KINDS[options["kind"]].value).first()
        if provider is None:
            raise CommandError("No Providers row for kind {}.".format(options["kind"]))
        direct_brand = src_models.DirectBrand.objects.filter(provider=provider).first()

        house_company = self._company(options["house_company_id"], "house")
        brand_company = self._company(options["brand_company_id"], "brand")
        if direct_brand is None and house_company is None:
            raise CommandError("There is no DirectBrand row yet: --house-company-id is required.")

        changes = []  # (field, new value) pairs, printed in both modes
        if direct_brand is None:
            changes.append(("DirectBrand", "create for provider {} ({})".format(provider.id, provider.name)))
        if house_company is not None:
            changes.append(("house_company", "{} ({})".format(house_company.id, house_company.name)))
        if brand_company is not None:
            changes.append(("brand_company", "{} ({})".format(brand_company.id, brand_company.name)))
            for field, value in BRAND_COMPANY_PLAN_FIELDS.items():
                changes.append(("company {} {}".format(brand_company.id, field), value))
            changes.append(
                ("company {} connection".format(brand_company.id), "approved connection to {}".format(provider.name))
            )
        if options["order_email"] is not None:
            changes.append(("order_email", options["order_email"].strip() or None))
        if options["sender_email"] is not None:
            changes.append(("inbound_sender_emails", [e.strip() for e in options["sender_email"] if e.strip()]))

        self.stdout.write("{}Planned changes for {}:".format("[dry run] " if options["dry_run"] else "", provider.name))
        for field, value in changes:
            self.stdout.write("  {} = {}".format(field, value))
        if not changes:
            self.stdout.write("  (none)")
        if options["dry_run"] or not changes:
            return

        with transaction.atomic():
            if direct_brand is None:
                direct_brand = src_models.DirectBrand(provider=provider, house_company=house_company)
            if house_company is not None:
                direct_brand.house_company = house_company
            if brand_company is not None:
                direct_brand.brand_company = brand_company
            if options["order_email"] is not None:
                direct_brand.order_email = options["order_email"].strip() or None
            if options["sender_email"] is not None:
                direct_brand.inbound_sender_emails = [e.strip() for e in options["sender_email"] if e.strip()]
            direct_brand.save()
            if brand_company is not None:
                for field, value in BRAND_COMPANY_PLAN_FIELDS.items():
                    setattr(brand_company, field, value)
                brand_company.save(update_fields=list(BRAND_COMPANY_PLAN_FIELDS) + ["updated_at"])
                direct_brands_services.grant_connection(brand_company.id, provider, None)
        self.stdout.write("Done.")

    @staticmethod
    def _company(company_id, role):
        if company_id is None:
            return None
        company = src_models.Company.objects.filter(id=company_id).first()
        if company is None:
            raise CommandError("No company {} ({}).".format(company_id, role))
        return company


def staging_setup(stdout, kind: str, password: str = "") -> None:
    """
    The staging catalog refresh wipes providers, brand links and every company-owned Demon row: re-create them.
    Idempotent. Never called on any other environment (the command checks the settings module; verification calls
    this function directly). Order email: settings.DIRECT_BRANDS_STAGING_ORDER_EMAIL; when unset it is left alone and
    approvals answer brand_not_configured (nothing can be sent to the real brand from staging).
    """
    kind_enum = KINDS[kind]
    provider = src_models.Providers.objects.filter(kind=kind_enum.value).first()
    if provider is None:
        call_command("seed_providers")
        provider = src_models.Providers.objects.filter(kind=kind_enum.value).first()
    if provider is None:
        raise CommandError("No Providers row for kind {}.".format(kind))

    brands = list(src_models.Brands.objects.filter(name__iexact=STAGING_BRAND_NAME))
    if len(brands) > 1:
        raise CommandError("More than one brand named {}: {}".format(STAGING_BRAND_NAME, [b.id for b in brands]))
    brand = brands[0] if brands else None
    if brand is None:
        brand = src_models.Brands.objects.create(
            name=STAGING_BRAND_NAME,
            status=1,
            status_name="ACTIVE",
        )
    src_models.BrandProviders.objects.get_or_create(brand=brand, provider=provider)
    stdout.write("  brand {} ({}) linked to {}".format(brand.id, brand.name, provider.name))

    house = src_models.Company.objects.filter(name=STAGING_HOUSE_COMPANY_NAME).first()
    if house is None:
        house = src_models.Company.objects.create(
            name=STAGING_HOUSE_COMPANY_NAME,
            slug=onboarding_services._generate_slug(STAGING_HOUSE_COMPANY_NAME),
            status=src_enums.CompanyStatus.ACTIVE.value,
            status_name=src_enums.CompanyStatus.ACTIVE.name,
            onboarding_step=4,
            is_internal=True,
        )

    user = User.objects.filter(email=STAGING_BRAND_USER_EMAIL).first()
    if user is None:
        generated = not password
        password = password or secrets.token_urlsafe(12)
        result = onboarding_services.register_user(
            first_name="Staging",
            last_name="Demon",
            email=STAGING_BRAND_USER_EMAIL,
            password=password,
            company_name=STAGING_BRAND_COMPANY_NAME,
            role="owner",
        )
        brand_company_id = result["company_id"]
        if generated:
            stdout.write("Generated password for {} (shown once): {}".format(STAGING_BRAND_USER_EMAIL, password))
    else:
        if password:
            user.set_password(password)
            user.save(update_fields=["password"])
        brand_company_id = user.profile.company_id
    src_models.Company.objects.filter(id=brand_company_id).update(onboarding_step=4, is_internal=True)

    with transaction.atomic():
        direct_brands_services.grant_connection(house.id, provider, None)
    order_email = (settings.DIRECT_BRANDS_STAGING_ORDER_EMAIL or "").strip()
    if not order_email:
        stdout.write("  DIRECT_BRANDS_STAGING_ORDER_EMAIL is not set: order email left as it is")
    call_command(
        "configure_direct_brand",
        kind=kind,
        house_company_id=house.id,
        brand_company_id=brand_company_id,
        order_email=order_email or None,
        stdout=stdout,
    )
