"""
Process the inbound emails the Resend webhook recorded: fetch, check sender and attachments, store the good files.
Runs from cron every 10 minutes and at the start of the Demon ingest (ingest_all_providers).
"""
from django.core.management.base import BaseCommand

from src.integrations.services import inbound_email


class Command(BaseCommand):
    help = (
        "Process received inbound emails (sender checks, attachment checks, store into the direct brand's file store)."
    )

    def add_arguments(self, parser):
        parser.add_argument("--limit", type=int, default=None, help="Process at most this many rows.")

    def handle(self, *args, **options):
        results = inbound_email.run(limit=options["limit"])
        for row, result in results:
            self.stdout.write("inbound id={} {}".format(row.id, result))
        self.stdout.write("processed {} inbound email(s)".format(len(results)))
