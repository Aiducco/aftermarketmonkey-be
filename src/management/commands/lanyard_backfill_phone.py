"""
Lanyard step 6: runs the phone line check (Twilio Lookup, billed per lookup) for submitted Lanyards whose phone has not
been looked up yet, e.g. the checks migration 0276 added as Pending. Then recomputes each shop's level.

--limit caps the lookups in one run (default 200). --dry-run lists who would be looked up and calls nothing.
Idempotent: a number already looked up is never looked up again.
"""

from django.core.management.base import BaseCommand, CommandError

from src import models as src_models
from src.api.services import lanyard
from src.integrations.services import twilio_lookup


class Command(BaseCommand):
    help = "Look up the business phone line type for Lanyards that haven't had it yet."

    def add_arguments(self, parser):
        parser.add_argument("--limit", type=int, default=200, help="At most this many lookups.")
        parser.add_argument("--dry-run", action="store_true", help="List who would be looked up; call nothing.")

    def handle(self, *args, **options):
        if not options["dry_run"] and not twilio_lookup.is_configured():
            raise CommandError("Twilio isn't set up (TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)")
        lanyard.SEND_IN_THREAD = False
        checks = (
            src_models.LanyardCheck.objects.filter(
                check_key=lanyard.CHECK_PHONE_LINE, location__isnull=True, evidence__isnull=True
            )
            .exclude(status=lanyard.CHECK_NOT_PROVIDED)
            .select_related("profile__company")
            .order_by("id")[: options["limit"]]
        )
        done = 0
        for check in checks:
            profile = check.profile
            number = twilio_lookup.e164(profile.company.phone)
            if options["dry_run"]:
                self.stdout.write("company {}: {}".format(profile.company_id, number or "no phone"))
                continue
            lanyard._run_phone_check(profile, force=True)
            lanyard.compute_level(profile, None)
            check.refresh_from_db()
            done += 1 if number else 0
            self.stdout.write("company {}: {}".format(profile.company_id, check.status))
        self.stdout.write("{} looked up".format(done))
