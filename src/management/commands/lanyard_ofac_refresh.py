"""
Weekly Lanyard sanctions screening (levels review CR-9): downloads the Treasury SDN list and its aliases into
lanyard_sanctions_entries, then refreshes the risk flags of every submitted shop. A shop name, DBA name, registry
officer or declared person on the list opens a sanctions_possible flag for a person (lanyard_ofac, lanyard_flags).

Safe to run again: a flag is unique by its match, so a second run opens nothing new, and a name taken off the list
closes its open flag. --sdn-file/--alt-file read local CSVs instead of downloading (for a test list). --skip-load
screens against the stored list. --company <id> screens one shop. Cron: weekly.
"""

import requests
from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from src import models as src_models
from src.api.services import lanyard, lanyard_flags, lanyard_ofac

TIMEOUT_SECONDS = 120


def _read(path: str | None, url: str) -> str:
    if path:
        with open(path, encoding="utf-8", errors="replace") as handle:
            return handle.read()
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    response.encoding = response.encoding or "utf-8"
    return response.text


class Command(BaseCommand):
    help = "Load the Treasury SDN list and screen every submitted Lanyard against it (weekly)."

    def add_arguments(self, parser):
        parser.add_argument("--sdn-file", help="A local SDN.CSV instead of downloading it.")
        parser.add_argument("--alt-file", help="A local ALT.CSV instead of downloading it.")
        parser.add_argument("--skip-load", action="store_true", help="Screen against the list already stored.")
        parser.add_argument("--company", type=int, help="Only this company.")

    def handle(self, *args, **options):
        if not settings.LANYARD_ENABLED:
            self.stdout.write("Lanyard is off (LANYARD_ENABLED); nothing to do.")
            return
        lanyard.SEND_IN_THREAD = False
        if not options["skip_load"]:
            try:
                sdn = _read(options["sdn_file"], settings.LANYARD_OFAC_SDN_URL)
                alt = _read(options["alt_file"], settings.LANYARD_OFAC_ALT_URL)
                kept = lanyard_ofac.load(sdn, alt)
            except (requests.RequestException, OSError, ValueError) as e:
                raise CommandError("Couldn't load the SDN list: {}".format(e))
            self.stdout.write("SDN names stored: {}".format(kept))
        profiles = (
            src_models.LanyardProfile.objects.filter(submitted_at__isnull=False)
            .exclude(status=src_models.LanyardProfile.STATUS_DRAFT)
            .select_related("company")
            .order_by("id")
        )
        if options["company"]:
            profiles = profiles.filter(company_id=options["company"])
        screened = opened = 0
        for profile in profiles:
            screened += 1
            for flag in lanyard_flags.refresh(profile):
                if flag.kind == lanyard_flags.KIND_SANCTIONS:
                    opened += 1
                    self.stdout.write(
                        "company {} ({}): possible sanctions match".format(profile.company_id, profile.company.name)
                    )
        self.stdout.write("Shops screened: {}; sanctions flags opened: {}".format(screened, opened))
