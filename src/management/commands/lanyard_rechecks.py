"""
Lanyard step 6.2: re-checks what can change after we verified it, then tells the shop, our staff and its brands.

Sanctions every 30 days, state registration every 90, Google listing every 30, phone line every 180 (see
lanyard_alerts.RECHECK_DAYS). A re-check never fails a shop: a different result goes back to review, and a Level 2 shop
keeps its level for 14 days while we look. Ends with one staff digest of the last 24 hours (re-check changes, level
drops, brand alerts).

--limit caps the provider calls in one run (default 100; Cobalt and Twilio are billed per call). --key re-checks one
kind only. --dry-run lists what is due and calls nothing. Providers that aren't set up are skipped.
"""

import collections
import datetime

from django.core.management.base import BaseCommand
from django.utils import timezone

from src.api.services import lanyard, lanyard_alerts


class Command(BaseCommand):
    help = "Re-check verified Lanyard checks that are due, and send the daily staff digest."

    def add_arguments(self, parser):
        parser.add_argument("--limit", type=int, default=100, help="At most this many provider calls.")
        parser.add_argument("--key", choices=sorted(lanyard_alerts.RECHECK_DAYS), help="Only this kind of check.")
        parser.add_argument("--dry-run", action="store_true", help="List what is due; call nothing.")
        parser.add_argument("--no-digest", action="store_true", help="Don't send the staff digest.")

    def handle(self, *args, **options):
        lanyard.SEND_IN_THREAD = False
        now = timezone.now()
        keys = [options["key"]] if options["key"] else list(lanyard_alerts.RECHECK_DAYS)
        ready = [key for key in keys if lanyard_alerts.is_configured(key)]
        for key in sorted(set(keys) - set(ready)):
            self.stdout.write("{}: provider not set up, skipped".format(key))
        due = lanyard_alerts.due_checks(now, ready)
        self.stdout.write("{} due".format(len(due)))
        if options["dry_run"]:
            for check in due[: options["limit"]]:
                self.stdout.write(
                    "company {} {}{}".format(
                        check.profile.company_id,
                        check.check_key,
                        " (location {})".format(check.location_id) if check.location_id else "",
                    )
                )
            return
        counts = collections.Counter()
        changed = collections.defaultdict(list)
        profiles = {}
        for check in due[: options["limit"]]:
            outcome = lanyard_alerts.recheck(check, now)
            counts[outcome] += 1
            if outcome == lanyard_alerts.OUTCOME_CHANGED:
                check.refresh_from_db()
                changed[check.profile_id].append(check)
                profiles[check.profile_id] = check.profile
        for profile_id, checks in changed.items():
            profile = profiles[profile_id]
            profile.refresh_from_db()
            lanyard.compute_level(profile, None)
            lanyard_alerts.email_shop_changes(profile, checks)
        self.stdout.write(
            ", ".join("{} {}".format(n, outcome) for outcome, n in sorted(counts.items())) or "nothing run"
        )
        if not options["no_digest"]:
            lines = lanyard_alerts.staff_digest_lines(now - datetime.timedelta(days=1))
            if not lines:
                self.stdout.write("staff digest: nothing changed")
            else:
                sent = lanyard_alerts.send_staff_digest(lines)
                self.stdout.write("staff digest: {} lines, {}".format(len(lines), "sent" if sent else "NOT sent"))
