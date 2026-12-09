"""
Order tracking success metrics per distributor (read-only; docs/plans/order-tracking.md, BE-13 and the spec's
"Success metric").

    manage.py report_order_tracking --days 30

For app-placed, API-channel purchase orders of tracked companies submitted in the window (channel by
``_po_fulfillment_channel``, exactly), per distributor:
  - orders: how many;
  - shipped: those the distributor shipped at least in part (PARTIALLY_FULFILLED or FULFILLED);
  - with ship date and tracking state: shipped orders with a package that has a ship date and a stored tracking state;
  - within 24 h: of those, the first package was recorded no later than the end of the day after its ship date. The
    ship date is a day, not an instant, so this is the closest "within 24 hours of shipping" the stored data allows;
  - carrier delivered (Phase 2): UPS/FedEx packages placed in the window that carry a carrier delivered date; n/a until
    the carrier delivered column exists.
Nothing is written.
"""
import collections
import datetime
import typing

from django.core.management.base import BaseCommand
from django.db.models import Min
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import billing

_PO = src_enums.PurchaseOrderStatus
_PLACED = [_PO.SUBMITTED.value, _PO.CONFIRMED.value, _PO.PARTIALLY_FULFILLED.value, _PO.FULFILLED.value]
_SHIPPED = [_PO.PARTIALLY_FULFILLED.value, _PO.FULFILLED.value]
_BATCH = 500


def _pct(part: int, whole: int) -> str:
    return "n/a" if not whole else "{:.0f}%".format(100.0 * part / whole)


class Command(BaseCommand):
    help = "Read-only order tracking success metrics per distributor for the last N days."

    def add_arguments(self, parser):
        parser.add_argument("--days", type=int, default=30, help="Orders submitted in the last N days (default 30).")

    def handle(self, *args, **options):
        from src.api.services import purchase_orders as purchase_orders_service

        days = options["days"]
        since = timezone.now() - datetime.timedelta(days=days)
        plan_cache: typing.Dict[int, bool] = {}
        stats: typing.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
        by_po: typing.Dict[int, str] = {}

        qs = src_models.PurchaseOrder.objects.filter(status__in=_PLACED, submitted_at__gte=since).select_related(
            "company_provider__provider"
        )
        for po in qs.order_by("id").iterator(chunk_size=_BATCH):
            if po.company_id not in plan_cache:
                plan_cache[po.company_id] = billing.has_order_tracking(po.company_id)
            if not plan_cache[po.company_id] or purchase_orders_service._po_fulfillment_channel(po) != "api":
                continue
            name = po.company_provider.provider.name
            stats[name]["orders"] += 1
            if po.status in _SHIPPED:
                stats[name]["shipped"] += 1
                by_po[po.id] = name

        tracking_state = self._states(by_po)
        ids = list(by_po)
        for start in range(0, len(ids), _BATCH):
            chunk = ids[start : start + _BATCH]
            first = (
                src_models.OrderPackage.objects.filter(purchase_order_id__in=chunk, ship_date__isnull=False)
                .values("purchase_order_id")
                .annotate(ship=Min("ship_date"), recorded=Min("created_at"))
            )
            for row in first:
                po_id = row["purchase_order_id"]
                if not tracking_state.get(po_id):
                    continue
                name = by_po[po_id]
                stats[name]["with_ship_and_state"] += 1
                deadline = datetime.datetime.combine(
                    row["ship"] + datetime.timedelta(days=1), datetime.time(23, 59, 59)
                )
                if row["recorded"] <= deadline:
                    stats[name]["within_24h"] += 1

        self.stdout.write("Order tracking success metrics, orders submitted in the last {} days:".format(days))
        self.stdout.write(
            "  {:<28} {:>7} {:>8} {:>20} {:>14}".format(
                "distributor", "orders", "shipped", "ship date + state", "within 24 h"
            )
        )
        for name in sorted(stats):
            s = stats[name]
            self.stdout.write(
                "  {:<28} {:>7} {:>8} {:>12} ({:>4}) {:>8} ({:>4})".format(
                    name[:28],
                    s["orders"],
                    s["shipped"],
                    s["with_ship_and_state"],
                    _pct(s["with_ship_and_state"], s["shipped"]),
                    s["within_24h"],
                    _pct(s["within_24h"], s["shipped"]),
                )
            )
        if not stats:
            self.stdout.write("  (no tracked API-channel orders in the window)")

        carrier_field = "carrier_delivered_at"
        packages = src_models.OrderPackage.objects.filter(created_at__gte=since, carrier_code__in=["UPS", "FEDEX"])
        total = packages.count()
        if carrier_field in {f.name for f in src_models.OrderPackage._meta.get_fields()}:
            delivered = packages.filter(**{carrier_field + "__isnull": False}).count()
            self.stdout.write(
                "UPS/FedEx packages with a carrier delivered date: {} of {} ({})".format(
                    delivered, total, _pct(delivered, total)
                )
            )
        else:
            self.stdout.write(
                "UPS/FedEx packages with a carrier delivered date: n/a (carrier tracking not built; {} UPS/FedEx "
                "packages in the window)".format(total)
            )

    @staticmethod
    def _states(by_po: typing.Dict[int, str]) -> typing.Dict[int, typing.Optional[str]]:
        ids = list(by_po)
        out: typing.Dict[int, typing.Optional[str]] = {}
        for start in range(0, len(ids), _BATCH):
            chunk = ids[start : start + _BATCH]
            out.update(src_models.PurchaseOrder.objects.filter(id__in=chunk).values_list("id", "tracking_state"))
        return out
