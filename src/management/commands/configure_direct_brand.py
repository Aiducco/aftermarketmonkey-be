"""
Configure a direct brand (Demon): the DirectBrand row (house company, brand company, order email, sender
addresses) and, for the brand's own company, an approved connection plus the free full plan.

    manage.py configure_direct_brand --kind DEMON --house-company-id 58 --brand-company-id 62 \
        --order-email orders@example.com --sender-email stock@example.com [--dry-run]

Safe to re-run: only the options given change anything (--sender-email replaces the whole list).
"""
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from src import enums as src_enums
from src import models as src_models
from src.api.services import direct_brands as direct_brands_services

KINDS = {"DEMON": src_enums.BrandProviderKind.DEMON}

# The free full plan of the brand's own company (OQ-3): resolves to Pack (billing._plan_key), is never an expired
# trial (no manual_trial_granted_at), has no Stripe customer (no subscription_id) and is kept out of CRM and plan
# emails (is_internal).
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

    def handle(self, *args, **options):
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
