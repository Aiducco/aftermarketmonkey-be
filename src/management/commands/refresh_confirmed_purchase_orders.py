import json
import logging
import uuid

from django.core.cache import cache
from django.core.management.base import BaseCommand

from src.audit import scheduled_tasks
from src.integrations.services import confirmed_purchase_order_sync

logger = logging.getLogger(__name__)

_TASK_NAME = "refresh_confirmed_purchase_orders"
_LOCK_KEY = "lock:refresh_confirmed_purchase_orders"
# Above the worst run (a full pass over every tracked connection, capped per connection), short enough that a crashed
# run does not block the next ones for long. The lock holds a token, so a run that outlives it never frees the lock
# of the run that took over.
_LOCK_SECONDS = 1200


class Command(BaseCommand):
    help = (
        "Refresh distributor order data for app-placed purchase orders. Companies whose plan includes order tracking "
        "(Hunter, Pack) get every unresolved order refreshed and written through the order tracking writer; other "
        "companies keep the CONFIRMED-only refresh. A fresh order is checked on every run within its first hour, then "
        "every 4 hours (Turn 14: hourly). One run at a time (cache lock); one ScheduledTaskExecution row per run with "
        "a JSON summary per connection. See confirmed_purchase_order_sync's module docstring."
    )

    def handle(self, *args, **options):
        token = uuid.uuid4().hex
        try:
            acquired = cache.add(_LOCK_KEY, token, _LOCK_SECONDS)
        except Exception:
            # The cache itself is down: running unlocked could double the distributor calls, and a missed 5-minute
            # run costs nothing, so skip the run (exit 0).
            logger.warning(
                "[CONFIRMED-PO-SYNC] Cache unavailable; skipping this run (lock unavailable).", exc_info=True
            )
            execution = scheduled_tasks.start_scheduled_task_execution(_TASK_NAME)
            scheduled_tasks.mark_scheduled_task_failed(execution, "lock unavailable")
            self.stdout.write("lock unavailable, skipping")
            return
        if not acquired:
            self.stdout.write("locked, exiting")
            return

        execution = scheduled_tasks.start_scheduled_task_execution(_TASK_NAME)
        try:
            result = confirmed_purchase_order_sync.refresh_confirmed_purchase_orders()
        except Exception as exc:
            scheduled_tasks.mark_scheduled_task_failed(execution, repr(exc))
            raise
        finally:
            try:
                if cache.get(_LOCK_KEY) == token:
                    cache.delete(_LOCK_KEY)
            except Exception:
                logger.warning("[CONFIRMED-PO-SYNC] Could not release the run lock.", exc_info=True)
        scheduled_tasks.mark_scheduled_task_completed(execution, json.dumps(result, default=str, sort_keys=True))
        self.stdout.write(
            self.style.SUCCESS(
                "Checked {} purchase order(s), skipped {} (not due yet).".format(result["checked"], result["skipped"])
            )
        )
