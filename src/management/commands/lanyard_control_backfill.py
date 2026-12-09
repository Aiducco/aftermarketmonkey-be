"""
CR-1 / CR-11: before LANYARD_CONTROL_CHECK goes on, every submitted Lanyard gets the control check ("Confirm you run
this business") waiting for the shop. A shop at Level 2 or above keeps its level for --days (30) while it confirms:
level_hold_until is set to then (never shortened). Turn the setting on after this has run.

Safe to run twice: a profile that already has the check is skipped. --email tells each shop's Owners and Admins (off
by default, so a seed never mails anyone). --dry-run lists what it would do and writes nothing.
"""

import datetime

from django.core.management.base import BaseCommand
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard, lanyard_control


class Command(BaseCommand):
    help = "Write the control check for submitted Lanyards and hold Level 2+ shops while they confirm."

    def add_arguments(self, parser):
        parser.add_argument("--days", type=int, default=30, help="How long a Level 2+ shop keeps its level.")
        parser.add_argument("--email", action="store_true", help="Email each shop's Owners and Admins.")
        parser.add_argument("--dry-run", action="store_true", help="List what would happen; write nothing.")

    def handle(self, *args, **options):
        lanyard.SEND_IN_THREAD = False
        now = timezone.now()
        until = now + datetime.timedelta(days=options["days"])
        profiles = (
            src_models.LanyardProfile.objects.filter(submitted_at__isnull=False)
            .exclude(checks__check_key=lanyard.CHECK_CONTROL, checks__location__isnull=True)
            .select_related("company")
            .order_by("id")
        )
        written = held = emailed = 0
        for profile in profiles:
            hold = profile.level >= 2
            self.stdout.write(
                "company {} ({}) level {}{}".format(
                    profile.company_id, profile.company.name, profile.level, ", held" if hold else ""
                )
            )
            if options["dry_run"]:
                continue
            with transaction.atomic():
                domain, _ = lanyard_control.control_domain(profile)
                note = "Confirm you run this business by {}: we email a code to an address at your website, or we call you.".format(
                    until.strftime("%b %-d, %Y")
                )
                check = lanyard_control._write(profile, lanyard.CHECK_PENDING, {"domain": domain}, note_to_shop=note)
                src_models.LanyardCheck.objects.filter(id=check.id).update(changed_at=None)
                if hold and (profile.level_hold_until is None or profile.level_hold_until < until):
                    profile.level_hold_until = until
                    profile.save(update_fields=["level_hold_until"])
                    held += 1
                lanyard.log_event(profile, None, "control_backfilled", held_until=lanyard._iso(until) if hold else None)
                written += 1
            if options["email"]:
                lanyard._email_shop(
                    profile.id, lanyard.SHOP_EMAIL_CONTROL_NEEDED, {"until": until.strftime("%b %-d, %Y")}
                )
                emailed += 1
        self.stdout.write("{} written, {} held until {}, {} emailed".format(written, held, until.date(), emailed))
