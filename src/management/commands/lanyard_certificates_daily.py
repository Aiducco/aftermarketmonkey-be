"""
Lanyard resale certificates, once a day (see src.api.services.lanyard_certificates.daily):
  1. certificates past their "good until" date become expired; the shop and the brand are emailed;
  2. certificates expiring within 30 days: the shop is emailed once per certificate;
  3. permits the state lookup verified since the last run: the shop is told it can now sign (once per state).

Idempotent: expired certificates are no longer current, and the alerts are recorded as Lanyard events.
--dry-run writes and sends nothing; --today YYYY-MM-DD runs as if on that day (to check the windows).
"""
import datetime

from django.conf import settings
from django.core.management.base import BaseCommand

from src.api.services import lanyard_certificates


class Command(BaseCommand):
    help = "Expire Lanyard resale certificates, warn shops before they expire, and tell shops when they can sign."

    def add_arguments(self, parser):
        parser.add_argument("--dry-run", action="store_true", help="List what would change; write and send nothing.")
        parser.add_argument("--today", help="Run as if today were this date (YYYY-MM-DD).")

    def handle(self, *args, **options):
        if not settings.LANYARD_ENABLED:
            self.stdout.write("Lanyard is off (LANYARD_ENABLED); nothing to do.")
            return
        today = datetime.date.fromisoformat(options["today"]) if options["today"] else None
        lanyard_certificates.SEND_IN_THREAD = False
        summary = lanyard_certificates.daily(today=today, dry_run=options["dry_run"])
        prefix = "[dry run] " if options["dry_run"] else ""
        self.stdout.write("{}expired: {}".format(prefix, ", ".join(summary["expired"]) or "none"))
        self.stdout.write("{}expiry alerts: {}".format(prefix, ", ".join(summary["alerted"]) or "none"))
        ready = ["company {} ({})".format(r["company_id"], ", ".join(r["states"])) for r in summary["ready"]]
        self.stdout.write("{}can now sign: {}".format(prefix, "; ".join(ready) or "none"))
