"""
Order emails (src.api.services.order_emails): read connected mailboxes' supplier order emails and fill order tracking.

Cron, every 15 minutes, no arguments: for every connected mailbox whose first read was approved, read what arrived
since the last run (one batch, newest first) and apply it. Mailboxes are read in parallel (MAILBOX_WORKERS), each under
its own lock in the cache, so a slow mailbox never holds up the others and a run still going is never doubled. A mailbox
failing is logged and the others go on; one whose Google access was removed becomes needs_reconnect and is skipped
until the shop reconnects.

A new mailbox is turned on by a person, for one company:
  --company <id> --read      read the last 90 days (Claude: this costs money), batch after batch, newest first, each
                             email stored as it is read; no order changes. Safe to stop and start again.
  --company <id> --dry-run   print what applying the stored reads would create and fill (nothing is written).
  --company <id> --approve   apply them and turn the cron on for this mailbox.
"""

import concurrent.futures
import logging

from django import db
from django.core.cache import cache
from django.core.management.base import BaseCommand, CommandError

from src import models as src_models
from src.api.services import billing, order_emails
from src.integrations.services import order_email_ai

logger = logging.getLogger(__name__)

_LOCK_KEY = "sync_order_emails:lock:{}"  # per mailbox connection
_LOCK_SECONDS = 3 * 60 * 60
MAILBOX_WORKERS = 4
# Sonnet 5.5 and Haiku 5.5 list prices per million tokens (input, output), for the cost line only.
_PRICES = {"claude-sonnet-5-5": (2.0, 10.0)}


class Command(BaseCommand):
    help = "Read supplier order emails from connected mailboxes into order tracking."

    def add_arguments(self, parser):
        parser.add_argument("--company", type=int, help="Only this company.")
        parser.add_argument("--read", action="store_true", help="Read new mail and store the reads; apply nothing.")
        parser.add_argument("--dry-run", action="store_true", help="Show what applying the stored reads would do.")
        parser.add_argument("--approve", action="store_true", help="Apply the stored reads and turn the cron on.")

    def handle(self, *args, **options):
        manual = options["read"] or options["dry_run"] or options["approve"]
        if manual and not options["company"]:
            raise CommandError("--read, --dry-run and --approve need --company.")
        if sum(bool(options[k]) for k in ("read", "dry_run", "approve")) > 1:
            raise CommandError("Pass one of --read, --dry-run, --approve.")
        if not manual:
            self._cron(options["company"])
            return
        connection = self._connection(options["company"])
        if options["dry_run"]:
            # Writes nothing, so it may run while the mailbox is being read: it shows what is stored so far.
            self._apply(options["company"], dry_run=True)
            return
        if not self._lock(connection):
            self.stdout.write("This mailbox is being read by another run; nothing to do.")
            return
        try:
            if options["read"]:
                self._read(options["company"])
            else:
                self._apply(options["company"], dry_run=options["dry_run"])
        finally:
            self._unlock(connection)

    @staticmethod
    def _lock(connection) -> bool:
        return cache.add(_LOCK_KEY.format(connection.id), "1", _LOCK_SECONDS)

    @staticmethod
    def _unlock(connection) -> None:
        cache.delete(_LOCK_KEY.format(connection.id))

    def _connection(self, company_id: int) -> src_models.MailboxConnection:
        connection = src_models.MailboxConnection.objects.filter(
            company_id=company_id, status=src_models.MailboxConnection.STATUS_CONNECTED
        ).first()
        if connection is None:
            raise CommandError("Company {} has no connected mailbox.".format(company_id))
        if not billing.has_order_tracking(company_id):
            raise CommandError("Company {}'s plan has no order tracking.".format(company_id))
        return connection

    def _read(self, company_id: int) -> None:
        connection = self._connection(company_id)
        if not order_email_ai.is_configured():
            raise CommandError("ORDER_EMAIL_ANTHROPIC_API_KEY is not set.")
        while True:
            summary = order_emails.read_new(connection)
            connection.refresh_from_db()
            self._print_read(company_id, summary, connection.status)
            if not summary.deferred or connection.status != src_models.MailboxConnection.STATUS_CONNECTED:
                break
            if not (summary.read or summary.skipped or summary.failed):
                self.stdout.write("No progress in this batch; stopping. Run --read again later.")
                break

    def _print_read(self, company_id, summary, status) -> None:
        self.stdout.write(self._read_line(company_id, summary, status))

    @staticmethod
    def _read_line(company_id, summary, status) -> str:
        price_in, price_out = _PRICES["claude-sonnet-5-5"]
        cost = summary.input_tokens / 1e6 * price_in + summary.output_tokens / 1e6 * price_out
        return (
            "company {}: {} listed, {} new, {} shortlisted, {} read ({} order emails, {} other), {} skipped, {} failed, "
            "{} left for the next run | ~${:.2f} ({} in / {} out tokens) | mailbox {}".format(
                company_id,
                summary.listed,
                summary.new,
                summary.shortlisted,
                summary.read,
                summary.orders,
                summary.not_orders,
                summary.skipped,
                summary.failed,
                summary.deferred,
                cost,
                summary.input_tokens,
                summary.output_tokens,
                status,
            )
        )

    def _apply(self, company_id: int, dry_run: bool) -> None:
        self._connection(company_id)
        report = order_emails.apply(company_id, dry_run=dry_run, approve=not dry_run)
        mode = "DRY RUN (nothing was written)" if dry_run else "APPLIED (the cron now reads this mailbox)"
        self.stdout.write("company {}: {}".format(company_id, mode))
        self.stdout.write(
            "{} order emails, {} waiting for the distributor's API (applied later), {} events, {} new boxes, "
            "{} events with no order".format(
                report.messages, report.deferred, report.events, report.packages, report.unmatched
            )
        )
        created = {c["id"] for c in report.created}
        filled = [v for k, v in report.filled.items() if not (k[0] == "ext" and k[1] in created)]
        self.stdout.write("New email orders: {}".format(len(report.created)))
        for entry in sorted(report.created, key=lambda c: (c["supplier"] or "", c["number"] or "")):
            self.stdout.write("  + {} {} (PO {})".format(entry["supplier"], entry["number"], entry["po"] or "-"))
        self.stdout.write("Orders filled in: {}".format(len(filled)))
        for entry in sorted(filled, key=lambda e: e["label"]):
            self.stdout.write(
                "  ~ {}: {} events ({})".format(entry["label"], entry["events"], ", ".join(entry["kinds"]))
            )

    def _cron(self, company_id) -> None:
        connections = src_models.MailboxConnection.objects.filter(
            status=src_models.MailboxConnection.STATUS_CONNECTED, backfill_done_at__isnull=False
        ).order_by("last_sync_at")
        if company_id:
            connections = connections.filter(company_id=company_id)
        with concurrent.futures.ThreadPoolExecutor(MAILBOX_WORKERS) as pool:
            lines = list(pool.map(self._cron_one, list(connections)))
        for line in lines:
            for text in line:
                self.stdout.write(text)

    def _cron_one(self, connection) -> list:
        """One mailbox in its own thread (and DB connection); returns the lines to print."""
        if not self._lock(connection):
            return ["company {}: still being read by an earlier run; skipped".format(connection.company_id)]
        try:
            summary, report = order_emails.sync(connection)
            connection.refresh_from_db()
            lines = [self._read_line(connection.company_id, summary, connection.status)]
            if report is not None:
                lines.append(
                    "company {}: applied {} order emails ({} events, {} new boxes, {} new orders)".format(
                        connection.company_id, report.messages, report.events, report.packages, len(report.created)
                    )
                )
            return lines
        except Exception:
            logger.exception("Order email sync failed for company %s", connection.company_id)
            return ["company {}: failed".format(connection.company_id)]
        finally:
            self._unlock(connection)
            db.connection.close()
