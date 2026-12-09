"""
Correct one purchase order's status by hand (order tracking, docs/plans/order-tracking.md, "Correction path").

The tracking writer only moves a PO forward, so a wrong status (a mapping that fired too early) cannot be undone by
the next sync. This command sets the status in any direction, clears ``fulfilled_at`` when leaving FULFILLED, stamps
``status_corrected_at`` (the sync then stops moving this PO's status; it still records events, packages and lines)
and writes a "Status corrected" event. ``--clear`` removes the lock so the sync may move the status again.

    manage.py correct_purchase_order_status --po-id 123 --status CONFIRMED --reason "shipped too early"            # dry run
    manage.py correct_purchase_order_status --po-id 123 --status CONFIRMED --reason "shipped too early" --apply
    manage.py correct_purchase_order_status --po-id 123 --clear --apply

Dry run by default: nothing is written without --apply. A wrong FULFILLED is fixed here, then cancelled from the app
(cancel_purchase_order refuses FULFILLED but accepts the corrected status). Setting CANCELLED here only changes the
local status; it never calls the distributor.
"""
import getpass
import typing

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.db.models import DateTimeField, F, Value
from django.db.models.functions import Coalesce
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import billing

_PO = src_enums.PurchaseOrderStatus
_TARGETS = [_PO.CONFIRMED, _PO.PARTIALLY_FULFILLED, _PO.FULFILLED, _PO.CANCELLED]
# Only a real, placed order can be corrected: the pre-order statuses (and FAILED/DISCARDED) are not tracking states.
_CORRECTABLE_FROM = {_PO.SUBMITTED, _PO.CONFIRMED, _PO.PARTIALLY_FULFILLED, _PO.FULFILLED, _PO.CANCELLED}


class Command(BaseCommand):
    help = (
        "Set a purchase order's status by hand (any direction) and lock it against the sync, or lift that lock. "
        "Dry run unless --apply is given."
    )

    def add_arguments(self, parser):
        parser.add_argument("--po-id", type=int, required=True, help="PurchaseOrder id.")
        parser.add_argument("--status", choices=[s.name for s in _TARGETS], help="The status to set.")
        parser.add_argument("--reason", type=str, help="Why (required with --status; recorded in the event).")
        parser.add_argument("--clear", action="store_true", help="Remove the lock (status_corrected_at) instead.")
        parser.add_argument("--apply", action="store_true", help="Write the change. Without it nothing is written.")

    def handle(self, *args, **options):
        po_id, apply = options["po_id"], options["apply"]
        status_name, reason, clear = options["status"], (options["reason"] or "").strip(), options["clear"]
        if clear and status_name:
            raise CommandError("--clear and --status are exclusive.")
        if not clear and not status_name:
            raise CommandError("Give --status (with --reason) or --clear.")
        if status_name and not reason:
            raise CommandError("--reason is required with --status.")

        po = src_models.PurchaseOrder.objects.filter(pk=po_id).first()
        if po is None:
            raise CommandError("PurchaseOrder {} not found.".format(po_id))
        current = _PO(po.status)
        self.stdout.write(
            "PO {} ({}): status {}, fulfilled_at {}, status_corrected_at {}".format(
                po.id, po.po_number, current.name, po.fulfilled_at, po.status_corrected_at
            )
        )

        if clear:
            self._clear(po, apply)
        else:
            self._correct(po, current, _PO[status_name], reason, apply)

    def _clear(self, po: src_models.PurchaseOrder, apply: bool) -> None:
        if po.status_corrected_at is None:
            self.stdout.write("Not locked (status_corrected_at is null); nothing to do.")
            return
        self.stdout.write("Would clear status_corrected_at: the sync may move this PO's status again.")
        if not apply:
            self.stdout.write("Dry run; nothing written. Re-run with --apply.")
            return
        src_models.PurchaseOrder.objects.filter(pk=po.pk).update(status_corrected_at=None, updated_at=timezone.now())
        self.stdout.write(self.style.SUCCESS("Cleared status_corrected_at on PO {}.".format(po.id)))

    def _correct(self, po: src_models.PurchaseOrder, current: _PO, target: _PO, reason: str, apply: bool) -> None:
        if current not in _CORRECTABLE_FROM:
            raise CommandError("PO {} is {}; only placed orders can be corrected.".format(po.id, current.name))
        tracked = billing.has_order_tracking(po.company_id)
        changes: typing.List[str] = ["status {} -> {}".format(current.name, target.name)]
        if current == _PO.FULFILLED and target != _PO.FULFILLED:
            changes.append("fulfilled_at cleared")
        if target == _PO.FULFILLED and po.fulfilled_at is None:
            changes.append("fulfilled_at set to now")
        if po.tracking_resolved_at is not None and target != _PO.CANCELLED:
            changes.append("tracking_resolved_at cleared (the sync asks the distributor again)")
        changes.append("status_corrected_at set (the sync stops moving the status)")
        changes.append("'Status corrected' event written" if tracked else "no event (plan without order tracking)")
        if current == _PO.CANCELLED or target == _PO.CANCELLED:
            changes.append("NOTE: local status only; no distributor call is made")
        for change in changes:
            self.stdout.write("  - " + change)
        if not apply:
            self.stdout.write("Dry run; nothing written. Re-run with --apply.")
            return

        now = timezone.now()
        with transaction.atomic():
            locked = src_models.PurchaseOrder.objects.select_for_update().get(pk=po.pk)
            old = _PO(locked.status)
            fields: typing.Dict[str, typing.Any] = {
                "status": target.value,
                "status_name": target.name,
                "status_corrected_at": now,
                "updated_at": now,
            }
            if target == _PO.FULFILLED:
                fields["fulfilled_at"] = Coalesce(F("fulfilled_at"), Value(now, output_field=DateTimeField()))
            else:
                fields["fulfilled_at"] = None
            if locked.tracking_resolved_at is not None and target != _PO.CANCELLED:
                fields["tracking_resolved_at"] = None
                fields["tracking_next_check_at"] = None
            src_models.PurchaseOrder.objects.filter(pk=locked.pk).update(**fields)
            if tracked:
                src_models.OrderEvent.objects.create(
                    company_id=locked.company_id,
                    purchase_order=locked,
                    kind=src_enums.OrderEventKind.STATUS_CORRECTED.value,
                    kind_name=src_enums.OrderEventKind.STATUS_CORRECTED.name,
                    source=src_enums.OrderEventSource.AFTERMARKETSCOUT.value,
                    source_name="AftermarketScout",
                    label="Status corrected",
                    detail="Status corrected to {}".format(target.name),
                    data={"from": old.name, "to": target.name, "reason": reason, "operator": getpass.getuser()},
                    occurred_at=now,
                    time_basis="utc",
                    sort_at=now,
                    seen=False,
                    dedup_key="STATUS_CORRECTED:{}:{}->{}:{}".format(
                        src_enums.OrderEventSource.AFTERMARKETSCOUT.value,
                        old.name,
                        target.name,
                        now.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    ),
                )
        self.stdout.write(self.style.SUCCESS("PO {} set to {} and locked against the sync.".format(po.id, target.name)))
