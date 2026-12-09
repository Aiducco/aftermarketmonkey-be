"""
Lanyard trade history: read new supplier email from every connected mailbox (src.api.services.lanyard_email.sync).
The first run for a mailbox is its 12-month backfill; after that only what arrived since the last history id.
Run every 15 minutes. One mailbox failing is logged and the others go on. A mailbox whose Google access was removed
becomes needs_reconnect (the shop sees Reconnect) and is skipped until the shop reconnects.

--company <id> syncs one shop.
"""

import logging

from django.conf import settings
from django.core.management.base import BaseCommand

from src import models as src_models
from src.api.services import lanyard, lanyard_email

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Read new supplier emails from shops' connected mailboxes into Lanyard trade history."

    def add_arguments(self, parser):
        parser.add_argument("--company", type=int, help="Only this company.")

    def handle(self, *args, **options):
        if not settings.LANYARD_ENABLED:
            self.stdout.write("Lanyard is off (LANYARD_ENABLED); nothing to do.")
            return
        lanyard.SEND_IN_THREAD = False
        connections = src_models.LanyardEmailConnection.objects.filter(
            status=src_models.LanyardEmailConnection.STATUS_CONNECTED
        ).order_by("last_sync_at")
        if options["company"]:
            connections = connections.filter(company_id=options["company"])
        for connection in connections:
            try:
                counts = lanyard_email.sync(connection)
            except Exception:
                logger.exception("Lanyard email sync failed for company %s", connection.company_id)
                self.stdout.write("company {}: failed".format(connection.company_id))
                continue
            connection.refresh_from_db()
            self.stdout.write(
                "company {}: {} orders, {} other, {} skipped ({})".format(
                    connection.company_id, counts["orders"], counts["read"], counts["skipped"], connection.status
                )
            )
