"""
Lanyard step 6.2: re-checks what can change after we verified it, then tells the shop, our staff and its brands.

Sanctions every 30 days, state registration every 90, Google listing every 30, phone line every 180 (see
lanyard_alerts.RECHECK_DAYS). A re-check never fails a shop: a different result goes back to review, and a Level 2 shop
keeps its level for 14 days while we look. Ends with one staff digest of the last 24 hours (re-check changes, level
drops, brand alerts).

--limit caps the provider calls in one run (default 100; Cobalt and Twilio are billed per call). --key re-checks one
kind only. --dry-run lists what is due and calls nothing. Providers that aren't set up are skipped.

While LANYARD_TYPE_LEVELS is on (CR-11), online channels are re-checked too (not with --key): a website read every 30
days, a marketplace store back to our team every 90. They share --limit with the checks.
"""

import collections
import datetime

from django.conf import settings
from django.core.management.base import BaseCommand
from django.utils import timezone

from src.api.services import (
    lanyard,
    lanyard_alerts,
    lanyard_channels,
    lanyard_reputation,
)


class Command(BaseCommand):
    help = "Re-check verified Lanyard checks that are due, and send the daily staff digest."

    def add_arguments(self, parser):
        parser.add_argument("--limit", type=int, default=100, help="At most this many provider calls.")
        parser.add_argument("--key", choices=sorted(lanyard_alerts.RECHECK_DAYS), help="Only this kind of check.")
        parser.add_argument("--dry-run", action="store_true", help="List what is due; call nothing.")
        parser.add_argument("--no-digest", action="store_true", help="Don't send the staff digest.")
        parser.add_argument(
            "--reputation-limit", type=int, default=10, help="At most this many reputation reports (each is billed)."
        )

    def handle(self, *args, **options):
        if not settings.LANYARD_ENABLED:
            self.stdout.write("Lanyard is off (LANYARD_ENABLED); nothing to do.")
            return
        lanyard.SEND_IN_THREAD = False
        now = timezone.now()
        keys = [options["key"]] if options["key"] else list(lanyard_alerts.RECHECK_DAYS)
        ready = [key for key in keys if lanyard_alerts.is_configured(key)]
        for key in sorted(set(keys) - set(ready)):
            self.stdout.write("{}: provider not set up, skipped".format(key))
        due = lanyard_alerts.due_checks(now, ready)
        channels = lanyard_channels.due(now) if lanyard.type_levels_on() and not options["key"] else []
        reports = (
            lanyard_reputation.due(now)[: options["reputation_limit"]]
            if lanyard_reputation.is_configured() and not options["key"]
            else []
        )
        self.stdout.write(
            "{} due, {} online channels due, {} reputation reports due".format(len(due), len(channels), len(reports))
        )
        if options["dry_run"]:
            for channel in channels[: options["limit"]]:
                self.stdout.write(
                    "company {} channel {} ({})".format(channel.profile.company_id, channel.id, channel.kind)
                )
            for profile in reports:
                self.stdout.write("company {} reputation report".format(profile.company_id))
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
        for channel in channels[: max(0, options["limit"] - len(due))]:
            try:
                counts["channel " + lanyard_channels.recheck(channel)] += 1
            except Exception as e:
                counts["channel error"] += 1
                self.stderr.write("channel {}: {}".format(channel.id, e))
        for profile in reports:  # 6.5c, every LANYARD_REPUTATION_DAYS once a person settled the last one
            counts["reputation " + lanyard_reputation.run(profile, None, "scheduled")] += 1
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
