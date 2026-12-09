import json
import logging
import uuid

from django.conf import settings
from django.core.cache import cache
from django.core.management.base import BaseCommand, CommandError

from src.audit import scheduled_tasks
from src.integrations.carrier_tracking import base, registry
from src.integrations.services import carrier_tracking

logger = logging.getLogger(__name__)

_TASK_NAME = "poll_carrier_tracking"
_LOCK_KEY = "lock:poll_carrier_tracking"
# Above the worst run, short enough that a crashed run does not block the next ones for long. The lock holds a token,
# so a run that outlives it never frees the lock of the run that took over.
_LOCK_SECONDS = 1200
_MAX_DRY_RUN_NUMBERS = 30


class Command(BaseCommand):
    help = (
        "Poll UPS and FedEx for the boxes of orders of companies whose plan includes order tracking and write the "
        "carrier status, ETA, delivered time and scan events back (one call per distinct carrier + number; FedEx in "
        "batches of 30). Exits at once unless CARRIER_TRACKING_ENABLED is true. One run at a time (cache lock). "
        "--dry-run --carrier UPS|FEDEX --tracking-number N... (at most 30) CALLS THE CARRIER FOR REAL (one request per "
        "number for UPS, one for the batch for FedEx, spending the carrier's API quota), prints the answer and writes "
        "nothing to the database; it works while CARRIER_TRACKING_ENABLED is false. --dry-run alone lists what a run "
        "would ask without calling anyone. See carrier_tracking's module docstring."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Write nothing (no events, no package updates). With --tracking-number it still calls the carrier.",
        )
        parser.add_argument(
            "--carrier",
            type=str.lower,
            choices=[c.lower() for c in registry.tracked_carrier_codes()],
            help="ups or fedex, any case (with --dry-run).",
        )
        parser.add_argument(
            "--tracking-number",
            nargs="+",
            help="At most 30 numbers to ask the carrier about FOR REAL (with --dry-run).",
        )
        parser.add_argument("--limit", type=int, default=None, help="Most carrier requests in this run.")
        parser.add_argument(
            "--recompute",
            action="store_true",
            help="Make NO carrier call: re-run the rollup of every tracked order holding a UPS/FedEx box (use it after "
            "turning CARRIER_TRACKING_ENABLED off or on). Counts only unless --apply is given.",
        )
        parser.add_argument("--apply", action="store_true", help="With --recompute: write the recomputed rollups.")
        parser.add_argument(
            "--catch-up-company",
            type=int,
            help="One-off: ask the carrier once about this company's older stopped boxes (expired, or delivered by the "
            "distributor) that were never checked, and write their history. With --dry-run: count them only.",
        )
        parser.add_argument(
            "--days", type=int, default=120, help="With --catch-up-company: boxes shipped within this many days."
        )

    def handle(self, *args, **options):
        if options["apply"] and not options["recompute"]:
            raise CommandError("--apply only goes with --recompute.")
        if options["recompute"]:
            if options["dry_run"] or options["carrier"] or options["tracking_number"]:
                raise CommandError("--recompute takes no --dry-run, --carrier or --tracking-number.")
            result = carrier_tracking.recompute_orders(apply=options["apply"])
            self.stdout.write(
                "{}: {} order(s) hold a UPS/FedEx box; {} recomputed, {} failed. No carrier was called.".format(
                    "recompute" if options["apply"] else "recompute (dry run, nothing written; add --apply)",
                    result["orders"],
                    result["recomputed"],
                    result["failed"],
                )
            )
            return
        if options["catch_up_company"] is not None:
            return self._catch_up(options)
        if options["dry_run"]:
            return self._dry_run(options)
        if options["tracking_number"] or options["carrier"]:
            raise CommandError("--carrier and --tracking-number need --dry-run (they write nothing).")
        if not settings.CARRIER_TRACKING_ENABLED:
            self.stdout.write("CARRIER_TRACKING_ENABLED is false, exiting")
            return

        token = uuid.uuid4().hex
        try:
            acquired = cache.add(_LOCK_KEY, token, _LOCK_SECONDS)
        except Exception:
            # The cache itself is down: running unlocked could double the carrier calls, and a missed 15-minute run
            # costs nothing, so skip the run (exit 0).
            logger.warning("[CARRIER-TRACKING] Cache unavailable; skipping this run (lock unavailable).", exc_info=True)
            execution = scheduled_tasks.start_scheduled_task_execution(_TASK_NAME)
            scheduled_tasks.mark_scheduled_task_failed(execution, "lock unavailable")
            self.stdout.write("lock unavailable, skipping")
            return
        if not acquired:
            self.stdout.write("locked, exiting")
            return

        execution = scheduled_tasks.start_scheduled_task_execution(_TASK_NAME)
        try:
            summary = carrier_tracking.run(limit=options["limit"]).as_dict()
        except Exception as exc:
            scheduled_tasks.mark_scheduled_task_failed(execution, repr(exc))
            raise
        finally:
            try:
                if cache.get(_LOCK_KEY) == token:
                    cache.delete(_LOCK_KEY)
            except Exception:
                logger.warning("[CARRIER-TRACKING] Could not release the run lock.", exc_info=True)
        scheduled_tasks.mark_scheduled_task_completed(execution, json.dumps(summary, default=str, sort_keys=True))
        self.stdout.write(
            self.style.SUCCESS(
                "Selected {boxes_selected} box(es), {numbers} number(s): {calls} call(s), {updated} updated, "
                "{not_found} not found, {failed} failed, {stopped} stopped, {events_created} event(s), "
                "{rollups} rollup(s).".format(**summary)
            )
        )

    def _catch_up(self, options):
        company_id, days = options["catch_up_company"], options["days"]
        if options["tracking_number"] or options["carrier"] or options["recompute"]:
            raise CommandError("--catch-up-company takes no --carrier, --tracking-number or --recompute.")
        if options["dry_run"]:
            boxes = carrier_tracking.catch_up_candidates(company_id, days)
            counts = {}
            for pkg in boxes:
                counts[pkg.carrier_code] = counts.get(pkg.carrier_code, 0) + 1
            self.stdout.write(
                "catch-up (dry run): company {} has {} box(es) to ask about: {}".format(
                    company_id, len(boxes), json.dumps(counts, sort_keys=True)
                )
            )
            return
        if not settings.CARRIER_TRACKING_ENABLED:
            self.stdout.write("CARRIER_TRACKING_ENABLED is false, exiting")
            return
        summary = carrier_tracking.catch_up(company_id, days).as_dict()
        self.stdout.write(
            self.style.SUCCESS(
                "catch-up company {}: {{boxes_selected}} box(es), {{numbers}} number(s): {{calls}} call(s), "
                "{{updated}} updated, {{not_found}} not found, {{failed}} failed, {{events_created}} event(s), "
                "{{rollups}} rollup(s), skipped {{skipped_carriers}}.".format(company_id).format(**summary)
            )
        )

    def _dry_run(self, options):
        numbers = options["tracking_number"]
        if not numbers:
            plan = carrier_tracking.plan_run()
            self.stdout.write("dry run: a run would ask {}".format(json.dumps(plan, sort_keys=True)))
            return
        if not options["carrier"]:
            raise CommandError("--tracking-number needs --carrier ups|fedex")
        code = options["carrier"].upper()
        provider = registry.provider_for(
            code, charge_budget=False
        )  # no Postgres-backed counters: dry run writes nothing
        if provider is None or not provider.is_configured():
            raise CommandError("{} is not configured (client id, secret and base URL settings are empty).".format(code))
        numbers = list(dict.fromkeys(carrier_tracking.normalize_number(n) for n in numbers if n.strip()))
        if len(numbers) > _MAX_DRY_RUN_NUMBERS:
            raise CommandError("at most {} tracking numbers per dry run".format(_MAX_DRY_RUN_NUMBERS))
        for number in [n for n in numbers if not carrier_tracking.valid_number(n)]:
            self.stdout.write("{}: invalid (8-40 letters or digits), not sent".format(number))
        numbers = [n for n in numbers if carrier_tracking.valid_number(n)]
        for i in range(0, len(numbers), provider.max_batch):
            batch = numbers[i : i + provider.max_batch]
            self.stdout.write("dry run: asking {} about {} number(s) in one request".format(provider.key, len(batch)))
            results = provider.track(batch)
            for number in batch:
                result = results.get(number)
                if result is None:
                    self.stdout.write("{}: no answer".format(number))
                    continue
                self._print(number, result)

    def _print(self, number, result):
        self.stdout.write(
            "{}: status={} detail={!r} eta={} delivered_at={} service={}".format(
                number, result.status, result.status_detail, result.eta, result.delivered_at, result.service
            )
        )
        for event in result.events[:10]:
            self.stdout.write(
                "    event {} {} [{}] {} {}".format(
                    event.status, event.occurred_at, event.time_basis, event.description or "", event.location or ""
                )
            )
        if result.status == base.STATUS_NOT_FOUND:
            self.stdout.write("    (not_found: the carrier does not know this number)")
