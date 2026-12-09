"""
Backfill order tracking for orders that existed before the feature (docs/plans/order-tracking.md, BE-12).

For tracked companies only (Hunter, Pack, Hunter trial), it rebuilds fulfilment, packages, events and the rollup from
what is ALREADY STORED: ``raw_response`` of the distributor orders, the stored invoices, Keystone's stage rows, and
the stored external orders. It never calls a distributor or a carrier. Only times the distributor reported are
written (a fact with no reported time is not given one: no "seen" events), so an order whose stored data has no
times gets no events.

    manage.py backfill_order_tracking --settings=...                       # dry run, last 60 days
    manage.py backfill_order_tracking --days 60 --apply                    # perform exactly what the dry run printed
    manage.py backfill_order_tracking --company-id 12 --days 30

Dry run (the default) runs the very same writer code for each order inside a transaction it then rolls back, so the
report is exactly what ``--apply`` will do, and nothing is stored. The PO status transitions are printed on their own
so the human can approve them before ``--apply``. Safe to repeat: the writer is idempotent (events and packages are
keyed, status only moves forward), so a second ``--apply`` creates nothing.

Postgres safety: candidate ids are read in batches (``--batch-size``), each order is written in its own short
transaction (one row lock, no network call inside), and the candidate counts are printed before anything is written.
The CSV of affected ids goes to ``--csv-path`` (default: the system temp directory).
"""
import collections
import csv
import datetime
import os
import tempfile
import typing

from django.core.management.base import BaseCommand
from django.db import transaction
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import billing
from src.integrations.orders import keystone as keystone_orders
from src.integrations.orders import meyer as meyer_orders
from src.integrations.orders import premier as premier_orders
from src.integrations.orders import turn_14 as turn_14_orders
from src.integrations.orders.history_readers import premier as premier_reader
from src.integrations.orders.history_readers import turn_14 as turn_14_reader
from src.integrations.services import order_tracking

_K = src_enums.BrandProviderKind
_PO = src_enums.PurchaseOrderStatus
_PLACED = [_PO.SUBMITTED.value, _PO.CONFIRMED.value, _PO.PARTIALLY_FULFILLED.value, _PO.FULFILLED.value]
# Distributors whose stored data can be rebuilt into a status without a call.
_PO_KINDS = {_K.TURN_14.value, _K.KEYSTONE.value, _K.MEYER.value, _K.PREMIER_PERFORMANCE.value}
_EXTERNAL_KINDS = _PO_KINDS


class _Rollback(Exception):
    """Ends the dry-run transaction of one order."""


class Stats:
    def __init__(self) -> None:
        self.seen = 0
        self.no_evidence = 0
        self.unsupported = 0
        self.errors = 0
        self.po_status = collections.Counter()  # "CONFIRMED -> FULFILLED"
        self.pdo_status = collections.Counter()
        self.line_status = collections.Counter()
        self.unmatched = 0
        self.events = 0
        self.packages = 0
        self.fulfillment = collections.Counter()  # external: "None -> shipped"
        self.invoices_filled = 0
        self.date_marked = 0
        self.changed = 0


class Command(BaseCommand):
    help = (
        "Rebuild order tracking (events, packages, fulfilment, rollup) for tracked companies' existing orders from "
        "stored data only. Dry run unless --apply is given. Never calls a distributor or a carrier."
    )

    def add_arguments(self, parser):
        parser.add_argument("--days", type=int, default=60, help="Orders from the last N days (default 60).")
        parser.add_argument("--company-id", type=int, help="Only this company.")
        parser.add_argument("--apply", action="store_true", help="Write. Without it nothing is stored.")
        parser.add_argument("--batch-size", type=int, default=200, help="Candidate ids read per batch (default 200).")
        parser.add_argument("--csv-path", type=str, help="Where to write the CSV of affected ids.")

    # -- entry -----------------------------------------------------------------------------------------------------

    def handle(self, *args, **options):
        self.apply = options["apply"]
        self.batch = max(1, options["batch_size"])
        self.csv_path = options["csv_path"]
        days = options["days"]
        company_id = options["company_id"]
        now = timezone.now()
        since = now - datetime.timedelta(days=days)
        self._plan_cache: typing.Dict[int, bool] = {}
        self.csv_rows: typing.List[typing.List[typing.Any]] = []

        po_qs = src_models.PurchaseOrder.objects.filter(
            status__in=_PLACED, submitted_at__gte=since, distributor_orders__isnull=False
        ).distinct()
        ext_qs = src_models.ExternalPurchaseOrder.objects.filter(order_date__gte=since.date()).exclude(
            source=src_models.ExternalPurchaseOrder.SOURCE_EMAIL
        )
        if company_id:
            po_qs = po_qs.filter(company_id=company_id)
            ext_qs = ext_qs.filter(company_id=company_id)

        mode = "APPLY" if self.apply else "DRY RUN (nothing is written; pass --apply to perform it)"
        self.stdout.write("backfill_order_tracking: {} | last {} days (since {})".format(mode, days, since.date()))
        self.stdout.write(
            "Candidates before filtering by plan: {} app-placed purchase orders, {} external orders.".format(
                po_qs.count(), ext_qs.count()
            )
        )

        po_stats: typing.Dict[str, Stats] = collections.defaultdict(Stats)
        ext_stats: typing.Dict[str, Stats] = collections.defaultdict(Stats)
        self._run_purchase_orders(po_qs, now, po_stats)
        self._run_external(ext_qs, now, ext_stats)
        self._report(po_stats, ext_stats)
        self._write_csv()

    # -- plan gate -------------------------------------------------------------------------------------------------

    def _tracked(self, company_id: int) -> bool:
        if company_id not in self._plan_cache:
            self._plan_cache[company_id] = billing.has_order_tracking(company_id)
        return self._plan_cache[company_id]

    # -- app-placed orders -----------------------------------------------------------------------------------------

    def _run_purchase_orders(self, qs, now, stats) -> None:
        from src.api.services import purchase_orders as purchase_orders_service

        last_id = 0
        tracked_total = 0
        while True:
            ids = list(qs.filter(id__gt=last_id).order_by("id").values_list("id", flat=True)[: self.batch])
            if not ids:
                break
            last_id = ids[-1]
            for po in (
                src_models.PurchaseOrder.objects.filter(id__in=ids)
                .select_related("company_provider__provider")
                .order_by("id")
            ):
                if not self._tracked(po.company_id):
                    continue
                if purchase_orders_service._po_fulfillment_channel(po) != "api":
                    continue
                tracked_total += 1
                kind = po.company_provider.provider.kind
                name = po.company_provider.provider.name
                st = stats[name]
                st.seen += 1
                if kind not in _PO_KINDS:
                    st.unsupported += 1
                    continue
                try:
                    self._one_po(po, kind, name, now, st)
                except Exception as error:  # one bad order never stops the run
                    st.errors += 1
                    self.stderr.write("purchase order {}: {}: {}".format(po.id, type(error).__name__, error))
        self.stdout.write("Tracked, API-channel purchase orders in scope: {}.".format(tracked_total))

    def _statuses(self, po, kind):
        statuses = []
        for pdo in po.distributor_orders.all():
            raw = pdo.raw_response if isinstance(pdo.raw_response, dict) else {}
            status = None
            if kind == _K.TURN_14.value:
                from src.integrations.services import (
                    confirmed_purchase_order_sync as sync,
                )

                entry = raw if raw.get("type") == "Order" and raw.get("attributes") else None
                status = turn_14_orders.build_distributor_order_status(
                    pdo.distributor_order_number, entry, sync._t14_stored_invoice_entries(po, pdo)
                )
            elif kind == _K.KEYSTONE.value:
                rows = raw.get("rows") if isinstance(raw.get("rows"), list) else []
                status = keystone_orders.build_tracked_status(pdo.distributor_order_number, rows) if rows else None
            elif kind == _K.MEYER.value and raw:
                status = meyer_orders.build_tracked_status(
                    dict(raw, OrderNumber=raw.get("OrderNumber") or pdo.distributor_order_number), []
                )
            elif kind == _K.PREMIER_PERFORMANCE.value:
                entries = raw.get("tracking")
                full_order = raw.get("order") if isinstance(raw.get("order"), dict) else None
                if isinstance(entries, list) and (entries or full_order):
                    status = premier_orders.build_tracked_status(
                        pdo.distributor_order_number, entries, full_order, None
                    )
            if status is not None:
                statuses.append(status)
        return statuses

    def _snapshot(self, po):
        return {
            "po": po.status_name,
            "pdo": {p.id: p.status_name for p in po.distributor_orders.all()},
            "lines": {li.id: li.status_name for li in po.line_items.all()},
            "events": po.events.count(),
            "packages": po.packages.count(),
        }

    def _one_po(self, po, kind, name, now, st) -> None:
        statuses = self._statuses(po, kind)
        if not statuses:
            st.no_evidence += 1
            return
        outcome = {}
        try:
            with transaction.atomic():
                before = self._snapshot(po)
                result = order_tracking.apply_distributor_status(
                    po, statuses, None, now, provider_kind=kind, record_seen=False
                )
                po.refresh_from_db()
                after = self._snapshot(po)
                outcome = {"before": before, "after": after, "result": result}
                if not self.apply:
                    raise _Rollback()
        except _Rollback:
            pass
        before, after, result = outcome["before"], outcome["after"], outcome["result"]
        st.unmatched += result.unmatched_distributor_lines + result.unmatched_po_lines
        events = after["events"] - before["events"]
        packages = after["packages"] - before["packages"]
        st.events += events
        st.packages += packages
        changed = bool(events or packages)
        if before["po"] != after["po"]:
            st.po_status["{} -> {}".format(before["po"], after["po"])] += 1
            changed = True
        for pdo_id, was in before["pdo"].items():
            if after["pdo"].get(pdo_id) != was:
                st.pdo_status["{} -> {}".format(was, after["pdo"].get(pdo_id))] += 1
                changed = True
        for line_id, was in before["lines"].items():
            if after["lines"].get(line_id) != was:
                st.line_status["{} -> {}".format(was, after["lines"].get(line_id))] += 1
                changed = True
        if changed:
            st.changed += 1
            self.csv_rows.append(
                ["purchase_order", po.id, po.company_id, name, before["po"], after["po"], events, packages]
            )

    # -- external orders -------------------------------------------------------------------------------------------

    def _run_external(self, qs, now, stats) -> None:
        last_id = 0
        tracked_total = 0
        while True:
            rows = list(
                qs.filter(id__gt=last_id)
                .select_related("company_provider__provider", "company_provider__company")
                .order_by("id")[: self.batch]
            )
            if not rows:
                break
            last_id = rows[-1].id
            for row in rows:
                if not self._tracked(row.company_provider.company.customer_company.id):
                    continue
                tracked_total += 1
                kind = row.company_provider.provider.kind
                name = row.company_provider.provider.name
                st = stats[name]
                st.seen += 1
                if kind not in _EXTERNAL_KINDS:
                    st.unsupported += 1
                    continue
                try:
                    self._one_external(row, kind, name, now, st)
                except Exception as error:
                    st.errors += 1
                    self.stderr.write("external order {}: {}: {}".format(row.id, type(error).__name__, error))
        self.stdout.write("Tracked external orders in scope: {}.".format(tracked_total))

    def _one_external(self, row, kind, name, now, st) -> None:
        raw = row.raw_response if isinstance(row.raw_response, dict) else {}
        events_before = row.events.count()
        packages_before = row.packages.count()
        state_before = row.fulfillment_state
        filled = marked = False
        try:
            with transaction.atomic():
                updates: typing.Dict[str, typing.Any] = {}
                # BE-10a gap: a stored row that predates the ``invoices`` column; rebuilt from the stored raw invoices.
                if not row.invoices and isinstance(raw.get("invoices"), list) and raw["invoices"]:
                    reader = turn_14_reader if kind == _K.TURN_14.value else premier_reader
                    if kind in (_K.TURN_14.value, _K.PREMIER_PERFORMANCE.value):
                        entries = reader._invoice_entries(raw["invoices"])
                        if entries:
                            updates["invoices"] = entries
                            filled = True
                # A Turn 14 row built from invoices only keeps the invoice date, labelled as such, until a lookup.
                if (
                    kind == _K.TURN_14.value
                    and row.order_date_source is None
                    and raw.get("invoices")
                    and not raw.get("attributes")
                ):
                    updates["order_date_source"] = "invoice"
                    marked = True
                if updates:
                    src_models.ExternalPurchaseOrder.objects.filter(pk=row.pk).update(**updates)
                    for key, value in updates.items():
                        setattr(row, key, value)
                state = order_tracking.apply_external_evidence(row, kind, now, record_seen=False)
                events = row.events.count() - events_before
                packages = row.packages.count() - packages_before
                if not self.apply:
                    raise _Rollback()
        except _Rollback:
            pass
        if state is None and not (filled or marked):
            st.no_evidence += 1
            return
        st.events += events
        st.packages += packages
        st.invoices_filled += int(filled)
        st.date_marked += int(marked)
        changed = bool(events or packages or filled or marked)
        if state is not None and state != state_before:
            st.fulfillment["{} -> {}".format(state_before, state)] += 1
            changed = True
        if changed:
            st.changed += 1
            self.csv_rows.append(
                ["external_order", row.id, row.company_id, name, state_before, state or state_before, events, packages]
            )

    # -- output ----------------------------------------------------------------------------------------------------

    def _report(self, po_stats, ext_stats) -> None:
        verb = "performed" if self.apply else "would be performed"
        out = self.stdout.write
        out("")
        out("=== App-placed purchase orders ({}) ===".format(verb))
        for name in sorted(po_stats):
            st = po_stats[name]
            out(
                "{}: seen={} no stored evidence={} not rebuildable (no stored-data reader)={} errors={} changed={}".format(
                    name, st.seen, st.no_evidence, st.unsupported, st.errors, st.changed
                )
            )
            out("    PO status transitions (human approves before --apply):")
            for key, count in sorted(st.po_status.items()):
                out("        {}: {}".format(key, count))
            if not st.po_status:
                out("        none: 0")
            for label, counter in (
                ("distributor order transitions", st.pdo_status),
                ("line transitions", st.line_status),
            ):
                out("    {}: {}".format(label, dict(sorted(counter.items())) or "0"))
            out(
                "    unmatched lines={} events to create={} packages to create={}".format(
                    st.unmatched, st.events, st.packages
                )
            )
        out("")
        out("=== External orders ({}) ===".format(verb))
        for name in sorted(ext_stats):
            st = ext_stats[name]
            out(
                "{}: seen={} no stored evidence={} not rebuildable={} errors={} changed={}".format(
                    name, st.seen, st.no_evidence, st.unsupported, st.errors, st.changed
                )
            )
            out("    fulfilment_state changes: {}".format(dict(sorted(st.fulfillment.items())) or "0"))
            out(
                "    invoices filled from stored data={} order_date_source marked invoice={} events to create={} "
                "packages to create={}".format(st.invoices_filled, st.date_marked, st.events, st.packages)
            )
        total_events = sum(s.events for s in po_stats.values()) + sum(s.events for s in ext_stats.values())
        total_pk = sum(s.packages for s in po_stats.values()) + sum(s.packages for s in ext_stats.values())
        out("")
        out(
            "{}: created events={} packages={}".format(
                "TOTAL" if self.apply else "TOTAL (would create)", total_events, total_pk
            )
        )

    def _write_csv(self) -> None:
        path = self.csv_path or os.path.join(
            tempfile.gettempdir(), "backfill_order_tracking_{}.csv".format(timezone.now().strftime("%Y%m%d_%H%M%S"))
        )
        with open(path, "w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(
                ["kind", "id", "company_id", "distributor", "status_before", "status_after", "events", "packages"]
            )
            writer.writerows(self.csv_rows)
        self.stdout.write("CSV of {} affected orders: {}".format(len(self.csv_rows), path))
