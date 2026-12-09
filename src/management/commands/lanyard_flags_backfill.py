"""
Lanyard risk flags (levels review CR-6), for profiles that existed before flags: fills a missing ein_hash, then runs
lanyard_flags.refresh on every profile that has started its Lanyard. Each match opens a flag on both profiles.

Safe to run twice: a flag is unique by (profile, kind, match_key), so the second run opens nothing new. --dry-run
lists the matches without writing. --company <id> runs one shop.
"""

from django.core.management.base import BaseCommand

from src import models as src_models
from src.api.services import lanyard, lanyard_flags


class Command(BaseCommand):
    help = "Open Lanyard risk flags for duplicates across accounts (safe to run again)."

    def add_arguments(self, parser):
        parser.add_argument("--company", type=int, help="Only this company.")
        parser.add_argument("--dry-run", action="store_true", help="List the matches; write nothing.")

    def handle(self, *args, **options):
        lanyard.SEND_IN_THREAD = False
        profiles = src_models.LanyardProfile.objects.select_related("company").order_by("id")
        if options["company"]:
            profiles = profiles.filter(company_id=options["company"])
        hashed = opened = 0
        for profile in profiles:
            if not profile.ein_hash and profile.ein_encrypted and not options["dry_run"]:
                digits = lanyard._decrypt_ein(profile)
                if digits:
                    profile.ein_hash = lanyard_flags.ein_hash(digits)
                    profile.save(update_fields=["ein_hash"])
                    hashed += 1
            if options["dry_run"]:
                for match in lanyard_flags._matches(profile):
                    self.stdout.write(
                        "company {} ({}): {} with profile {}".format(
                            profile.company_id, profile.company.name, match["kind"], match["related_id"]
                        )
                    )
                continue
            for flag in lanyard_flags.refresh(profile):
                opened += 1
                self.stdout.write(
                    "company {} ({}): opened {}".format(profile.company_id, profile.company.name, flag.kind)
                )
        self.stdout.write("EINs hashed: {}; flags opened: {}".format(hashed, opened))
