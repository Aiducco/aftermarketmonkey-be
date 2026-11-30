"""
Groups realtruck_leads into businesses and marks one row per business.

6,495 dealer rows are 4,937 businesses: one dealer runs several locations and each is a row. Any
count taken over rows therefore overstates the prospect list, and an email campaign built from
rows mails the same company once per branch.

Writes three fields and deletes nothing:

  business_key          the group a row belongs to
  location_count        how many rows share that group
  is_primary_location   True on exactly one row per group

The sibling rows keep their own address, phone and brands -- that is the location data, so it is
not something to discard. "One row per business" is ``filter(is_primary_location=True)``.

Grouping reuses scripts/export_realtruck_send_list.group_leads, the same union-find the send
lists were built with, so the DB agrees with the CSVs already in circulation rather than
introducing a second, slightly different notion of a business. It joins on a shared registrable
domain OR a shared normalised name, with the guards that stopped 82 unrelated shops collapsing
into one fake "Peterbilt": vendor portal domains and brand-only names never merge.

The primary row is the qualified location with the most complete record, so the one row a
campaign sees is the one that has an email and a phone if any sibling does.

Usage:
  manage.py dedupe_realtruck_businesses --dry-run
  manage.py dedupe_realtruck_businesses
"""
import os
import sys
import typing

from django.core.management import base
from django.db import transaction

from src import models

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from scripts.export_realtruck_send_list import (  # noqa: E402
    domain_of,
    group_leads,
    normalize_name,
)

_FIELDS = [
    "id",
    "name",
    "website",
    "email",
    "emails",
    "phone",
    "city",
    "state",
    "is_qualified",
    "is_preferred",
    "brand_count",
]
_BATCH = 500


class Command(base.BaseCommand):
    help = "Group realtruck_leads into businesses: business_key, location_count, is_primary_location."

    def add_arguments(self, parser: typing.Any) -> None:
        parser.add_argument("--dry-run", action="store_true", help="Report the grouping, write nothing.")

    def _completeness(self, lead: dict) -> tuple:
        """Rank a row for being the one a campaign sees. Qualified first, then contactable."""
        return (
            1 if lead.get("is_qualified") else 0,
            1 if (lead.get("email") or lead.get("emails")) else 0,
            1 if (lead.get("phone") or "").strip() else 0,
            1 if (lead.get("website") or "").strip() else 0,
            lead.get("brand_count") or 0,
            # Deterministic tie-break, so a re-run picks the same row rather than churning.
            str(lead.get("id")),
        )

    def handle(self, *args: typing.Any, **options: typing.Any) -> None:
        rows = list(models.RealTruckLead.objects.all().values(*_FIELDS))
        self.stdout.write("{:,} lead rows".format(len(rows)))

        groups = group_leads(rows)
        self.stdout.write("{:,} businesses after grouping".format(len(groups)))

        sizes: dict = {}
        updates = []
        for group in groups:
            primary = max(group, key=self._completeness)
            # A readable, stable key: the shared domain where there is one, else the normalised
            # name. Prefixed so the two kinds can never collide.
            site = next((m.get("website") for m in group if (m.get("website") or "").strip()), "")
            domain = domain_of(site)
            key = "d:{}".format(domain) if domain else "n:{}".format(normalize_name(primary.get("name") or ""))
            sizes[len(group)] = sizes.get(len(group), 0) + 1
            for member in group:
                updates.append(
                    models.RealTruckLead(
                        id=member["id"],
                        business_key=key[:500],
                        location_count=len(group),
                        is_primary_location=member["id"] == primary["id"],
                    )
                )

        multi = sum(count for size, count in sizes.items() if size > 1)
        self.stdout.write(
            "  single-location {:,} | multi-location {:,} | largest {} locations".format(
                sizes.get(1, 0), multi, max(sizes) if sizes else 0
            )
        )
        qualified = sum(1 for g in groups if any(m["is_qualified"] for m in g))
        self.stdout.write("  with a qualified location: {:,}".format(qualified))

        if options["dry_run"]:
            self.stdout.write(self.style.WARNING("\nDRY RUN -- nothing written."))
            for group in sorted(groups, key=len, reverse=True)[:5]:
                primary = max(group, key=self._completeness)
                self.stdout.write(
                    "    {:<34} {:>3} locations, primary = {} ({})".format(
                        (primary.get("name") or "")[:33],
                        len(group),
                        (primary.get("city") or "")[:18],
                        primary.get("state") or "",
                    )
                )
            return

        written = 0
        with transaction.atomic():
            for i in range(0, len(updates), _BATCH):
                models.RealTruckLead.objects.bulk_update(
                    updates[i : i + _BATCH],
                    ["business_key", "location_count", "is_primary_location"],
                )
                written += len(updates[i : i + _BATCH])
        self.stdout.write(self.style.SUCCESS("\nupdated {:,} rows".format(written)))
        self.stdout.write(
            "  is_primary_location=True: {:,}".format(
                models.RealTruckLead.objects.filter(is_primary_location=True).count()
            )
        )
