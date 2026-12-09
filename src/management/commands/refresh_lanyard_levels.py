"""
Lanyard Level 3 (Verified trade), once a day: re-reads every submitted Lanyard's trade proof
(src.api.services.lanyard.refresh_trade) and recomputes its level. A shop gains Level 3 when a distributor account
turns 3 months old or its orders reach 3 months; it drops back to Level 2 when there has been no order in 90 days
(and no dealer approval in 90 days) or its proof ended. Level 3 shops get their Level 4 checks started, and a shop reaches Level 4 here on its 90th day
at Level 3 when the rest is settled. Both are logged on the Lanyard (level_changed) and the shop's Owners and Admins are emailed.

Idempotent: an unchanged proof writes nothing new. --company <id> runs one shop.
"""

import logging

from django.conf import settings
from django.core.management.base import BaseCommand

from src import models as src_models
from src.api.services import lanyard, lanyard_level4

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Re-check Lanyard trade proofs and move shops to or from Level 3 (Verified trade)."

    def add_arguments(self, parser):
        parser.add_argument("--company", type=int, help="Only this company.")

    def handle(self, *args, **options):
        if not settings.LANYARD_ENABLED:
            self.stdout.write("Lanyard is off (LANYARD_ENABLED); nothing to do.")
            return
        lanyard.SEND_IN_THREAD = False
        profiles = src_models.LanyardProfile.objects.filter(submitted_at__isnull=False).order_by("id")
        if options["company"]:
            profiles = profiles.filter(company_id=options["company"])
        changed = 0
        for profile in profiles:
            before = profile.level
            try:
                proof = lanyard.refresh_trade(profile, None)
            except Exception:
                logger.exception("Lanyard level refresh failed for company %s", profile.company_id)
                self.stdout.write("company {}: failed".format(profile.company_id))
                continue
            profile.refresh_from_db(fields=["level"])
            if profile.level >= 3:
                try:
                    lanyard_level4.ensure_checks(profile)  # Level 4 starts at Level 3 (and on day 90 it can land)
                except Exception:
                    logger.exception("Lanyard Level 4 checks failed for company %s", profile.company_id)
            if profile.level != before:
                changed += 1
                self.stdout.write(
                    "company {}: Level {} -> {} ({})".format(
                        profile.company_id, before, profile.level, proof["proof"] or "no proof"
                    )
                )
        self.stdout.write("{} shops checked, {} changed level".format(profiles.count(), changed))
