"""
Single scheduled entrypoint: all distributor **source fetches** sequentially, then
``sync_all_master_parts_global`` (catalog + inventory, no pricing), then pricing jobs
enqueued for all active company-providers, then Meilisearch zero-downtime reindex.

Architecture overview:
  Phase 1 — Source fetch (all providers sequential):
    All distributors (Turn14, Keystone, Meyer, A-Tech, Rough Country, DLG, S&B, WheelPros,
    Premier) run one-at-a-time with memory reclaimed between each to stay within
    server RAM limits. Per-company pricing is no longer embedded here, so each
    provider only loads its own catalog/inventory — much lighter than before.
    WheelPros fetches its three feeds (wheel / tire / accessories) concurrently
    internally, but the provider itself still runs sequentially relative to others.

  Phase 2 — Global catalog + inventory sync:
    ``sync_all_master_parts_global()`` upserts MasterPart / ProviderPart / ProviderPartInventory
    for every provider. Turn14 always runs first inside this function; all other providers
    follow sequentially with memory reclamation between each. No pricing in this phase.

  Phase 3 — Enqueue per-company pricing jobs:
    ``enqueue_all_active_company_provider_pricing_jobs()`` creates an
    ``IntegrationPricingSyncJob`` row for every active company-provider. The
    ``process_integration_pricing_sync_jobs`` management command (run by a separate cron)
    picks these up and runs per-company pricing syncs asynchronously, decoupling them from
    the long catalog sync window.

  Phase 4 — Meilisearch zero-downtime reindex (nightly, via index_parts_meilisearch):
    ``reindex_all_master_parts_zero_downtime()`` indexes into a staging index then
    atomically swaps it with the live index so users never see an empty search.
    This phase is intentionally **disabled** here and runs from its own nightly cron
    to avoid OOM during the 4-hour ingest window.

Creates a parent ``ScheduledTaskExecution`` for the whole run and a **child** execution per
sub-step so the admin panel shows start/finish of each part.
"""
import concurrent.futures
import contextlib
import logging
import typing

from django.core.management import call_command, get_commands
from django.db import connection

from django.core.management.base import BaseCommand

from src.audit import scheduled_tasks as audit_scheduled_tasks
from src.integrations import rate_limit as rate_limit_base
from src.integrations.services import (
    allpro,
    atd,
    atech,
    demon,
    dlg,
    elite_wheel,
    helmet_house,
    integration_pricing_sync_jobs,
    keystone,
    master_parts,
    meyer,
    motorstate,
    motorstate_feed,
    ntw,
    premier,
    quadratec,
    rough_country,
    sb,
    the_wheel_group,
    thoroughbred,
    tirerack,
    tristate,
    vossen,
    randys,
    wheelpros,
    wheelpros_products,
    wps,
    xdp,
)
from src.search import direct_brands_index
from src.search.meilisearch_client import is_configured, reindex_all_master_parts_zero_downtime

logger = logging.getLogger(__name__)

_TASK_NAME = "ingest_all_providers"


class Command(BaseCommand):
    help = (
        "Source fetch for all distributors (sequential, with memory reclamation between each), "
        "then sync_all_master_parts_global (catalog + inventory, no pricing), then enqueue "
        "per-company pricing jobs, then Meilisearch zero-downtime reindex (skipped here; run "
        "index_parts_meilisearch nightly)."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--skip-meilisearch",
            action="store_true",
            help="Complete DB ingest and master sync; skip the final full Meilisearch reindex.",
        )
        parser.add_argument(
            "--reindex-batch-size",
            type=int,
            default=None,
            help="Override documents per Meilisearch batch (default: MEILISEARCH_REINDEX_BATCH_SIZE / settings).",
        )
        parser.add_argument(
            "--reindex-upload-workers",
            type=int,
            default=None,
            help="Override parallel Meilisearch upload workers (default: MEILISEARCH_REINDEX_UPLOAD_WORKERS / settings).",
        )

    def _ingest_log(self, message: str) -> None:
        """Log line for scheduled/operational monitoring (file + console)."""
        line = "[{}] {}".format(_TASK_NAME, message)
        logger.info(line)
        self.stdout.write(line)

    @contextlib.contextmanager
    def _audited_step(
        self,
        task_name: str,
        success_message: str,
        continue_on_error: bool = False,
        meter: typing.Optional[rate_limit_base.UsageMeter] = None,
    ) -> typing.Iterator[None]:
        """
        ``start_scheduled_task_execution`` at entry, ``mark_scheduled_task_completed`` or
        ``mark_scheduled_task_failed`` on exit. Yields so the block runs the work.

        If ``continue_on_error=True`` the exception is swallowed after being recorded so the
        parent run can continue with the next provider.

        This command's own version (rather than delegating to the simpler
        audit_scheduled_tasks.audited_step, added alongside this for master_parts.
        sync_all_master_parts_global's per-provider steps) because of the extra cron-log lines
        and optional UsageMeter support below, neither of which the shared primitive needs.
        """
        ex = audit_scheduled_tasks.start_scheduled_task_execution(task_name)
        self._ingest_log("subtask started | task_name={}".format(task_name))
        try:
            if meter is not None:
                with meter:
                    yield
            else:
                yield
        except Exception as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(ex, error_message=str(e) or repr(e))
            self._ingest_log("subtask failed | task_name={} | error={!s}".format(task_name, e))
            if not continue_on_error:
                raise
            self._ingest_log("subtask failure ignored (continue_on_error=True) | task_name={}".format(task_name))
            return
        message = success_message
        if meter is not None:
            message = "{} || {}".format(success_message, meter.summary("api_usage"))
            self._ingest_log("subtask usage | task_name={} | {}".format(task_name, meter.summary("api_usage")))
        audit_scheduled_tasks.mark_scheduled_task_completed(ex, message=message)
        self._ingest_log("subtask completed | task_name={}".format(task_name))

    def handle(self, *args, **options):
        audit_scheduled_tasks.cleanup_stale_started_executions([
            _TASK_NAME,
            "ingest_all_providers_keystone",
            "ingest_all_providers_meyer",
            "ingest_all_providers_atech",
            "ingest_all_providers_rough_country",
            "ingest_all_providers_dlg",
            "ingest_all_providers_wheelpros",
            "ingest_all_providers_premier",
            "ingest_all_providers_vossen",
            "ingest_all_providers_tirerack",
            "ingest_all_providers_quadratec",
            "ingest_all_providers_elite_wheel",
            "ingest_all_providers_the_wheel_group",
            "ingest_all_providers_helmet_house",
            "ingest_all_providers_tristate",
            "ingest_all_providers_allpro",
            "ingest_all_providers_thoroughbred",
            "ingest_all_providers_xdp",
            "ingest_all_providers_randys",
            "ingest_all_providers_sb",
            "ingest_all_providers_demon",
            "ingest_all_providers_sync_all_master_parts",
            "ingest_all_providers_enqueue_pricing_jobs",
            "ingest_all_providers_meilisearch_reindex",
            # One per-provider row each, now that sync_all_master_parts_global's Phase 2 audits
            # each provider's propagation into MasterPart/ProviderPart/inventory individually
            # instead of bundling all 24 into the single "sync_all_master_parts" row above.
            "sync_all_master_parts_turn14",
            "sync_all_master_parts_keystone",
            "sync_all_master_parts_meyer",
            "sync_all_master_parts_atech",
            "sync_all_master_parts_rough_country",
            "sync_all_master_parts_dlg",
            "sync_all_master_parts_wheelpros",
            "sync_all_master_parts_premier",
            "sync_all_master_parts_vossen",
            "sync_all_master_parts_tirerack",
            "sync_all_master_parts_quadratec",
            "sync_all_master_parts_elite_wheel",
            "sync_all_master_parts_motorstate",
            "sync_all_master_parts_wps",
            "sync_all_master_parts_helmet_house",
            "sync_all_master_parts_the_wheel_group",
            "sync_all_master_parts_tristate",
            "sync_all_master_parts_allpro",
            "sync_all_master_parts_sb",
            "sync_all_master_parts_atd",
            "sync_all_master_parts_thoroughbred",
            "sync_all_master_parts_xdp",
            "sync_all_master_parts_randys",
            "sync_all_master_parts_ntw",
        ])
        self._ingest_log("start")
        execution = audit_scheduled_tasks.start_scheduled_task_execution(_TASK_NAME)
        try:
            # ----------------------------------------------------------------
            # Phase 1: All providers fetch sequentially.
            # Memory is reclaimed between each provider so the process stays
            # within server RAM limits. Per-company pricing is no longer done
            # here (moved to Phase 3 pricing jobs), so each fetch only loads
            # catalog + inventory — much lighter than before.
            # WheelPros fetches its three feeds concurrently internally but
            # is still sequential relative to every other provider.
            # ----------------------------------------------------------------
            self._ingest_log("phase 1 | starting sequential source fetches for all providers")
            # Turn14 is deliberately not in this list: it now runs entirely through dedicated
            # scheduled commands (sync_turn14_global_sweep daily, fetch_turn_14_items_updates
            # 4-hourly, fetch_turn_14_inventory_updates every 10min, sync_turn14_fitment_sweep
            # weekly), per Dan Ziegler's cadence proposal — see docs/TURN14_HANDOFF.md and
            # docs/TURN14_INTEGRATION_PLAN.md. Order-status refresh for confirmed Turn14 POs is
            # its own thing entirely: refresh_confirmed_purchase_orders (a separate command,
            # shared with every other distributor). Running any of this here too would duplicate
            # those fetches against the same rate budget.
            phase1_providers: typing.List[typing.Tuple[str, typing.Callable[[], None]]] = [
                ("keystone",      self._run_keystone),
                ("meyer",         self._run_meyer),
                ("atech",         self._run_atech),
                ("rough_country", self._run_rough_country),
                ("dlg",           self._run_dlg),
                ("wheelpros",     self._run_wheelpros),
                ("premier",       self._run_premier),
                ("vossen",        self._run_vossen),
                ("tirerack",      self._run_tirerack),
                ("quadratec",     self._run_quadratec),
                ("elite_wheel",   self._run_elite_wheel),
                ("motorstate",    self._run_motorstate),
                ("wps",           self._run_wps),
                ("the_wheel_group", self._run_the_wheel_group),
                ("helmet_house",  self._run_helmet_house),
                ("tristate",      self._run_tristate),
                ("allpro",        self._run_allpro),
                ("sb",           self._run_sb),
                ("demon",        self._run_demon),
                ("atd",          self._run_atd),
                ("thoroughbred", self._run_thoroughbred),
                ("xdp",          self._run_xdp),
                ("randys",       self._run_randys),
                ("ntw",          self._run_ntw),
            ]
            for name, run_fn in phase1_providers:
                self._ingest_log("phase 1 | starting {} fetch".format(name))
                try:
                    run_fn()
                    self._ingest_log("phase 1 | {} fetch complete".format(name))
                except Exception as exc:  # noqa: BLE001 – _audited_step already swallows; belt-and-suspenders
                    self._ingest_log("phase 1 | {} fetch failed: {!s}".format(name, exc))
                master_parts._reclaim_memory()
                connection.close()

            self._ingest_log("phase 1 | all provider source fetches complete")

            # ----------------------------------------------------------------
            # Phase 2: Global catalog + inventory sync (Turn14 first inside).
            # No pricing — pricing is handled per-company via the job queue.
            # ----------------------------------------------------------------
            with self._audited_step(
                "ingest_all_providers_sync_all_master_parts",
                "Global catalog + inventory sync (all providers, no pricing) complete.",
            ):
                self._ingest_log(
                    "phase 2 | running sync_all_master_parts_global() "
                    "(Turn14 first, then others; no pricing)"
                )
                master_parts.sync_all_master_parts_global()
            self.stdout.write(self.style.SUCCESS("Master parts global sync completed."))

            # Direct-brand search index (Demon's own filters on parts search): small, rebuilt right after the
            # global sync so the hourly Demon import (stock, prices, fitment) shows up without the nightly reindex.
            with self._audited_step(
                "ingest_all_providers_direct_brand_index",
                "Direct-brand search index rebuilt.",
                continue_on_error=True,
            ):
                uploaded, deleted = direct_brands_index.reindex()
                self._ingest_log("direct-brand search index: {} parts, {} removed".format(uploaded, deleted))

            # ----------------------------------------------------------------
            # Phase 3: Enqueue per-company pricing sync jobs.
            # ----------------------------------------------------------------
            with self._audited_step(
                "ingest_all_providers_enqueue_pricing_jobs",
                "Per-company pricing sync jobs enqueued for all active company-providers.",
            ):
                self._ingest_log("phase 3 | enqueueing pricing sync jobs for all active company-providers")
                n_jobs = integration_pricing_sync_jobs.enqueue_all_active_company_provider_pricing_jobs()
                self._ingest_log("phase 3 | enqueued {} pricing sync job(s)".format(n_jobs))
            self.stdout.write(self.style.SUCCESS("Pricing sync jobs enqueued: {}.".format(n_jobs)))

            # ----------------------------------------------------------------
            # Phase 4: Meilisearch zero-downtime reindex.
            # Intentionally disabled here — run ``index_parts_meilisearch`` from its
            # own nightly cron to avoid OOM during the 4-hour ingest window.
            # ----------------------------------------------------------------
            ex = audit_scheduled_tasks.start_scheduled_task_execution(
                "ingest_all_providers_meilisearch_reindex"
            )
            audit_scheduled_tasks.mark_scheduled_task_skipped(
                ex, message="Meilisearch reindex disabled in ingest_all_providers; run index_parts_meilisearch separately."
            )
            self._ingest_log("phase 4 | Meilisearch reindex skipped (run index_parts_meilisearch nightly)")

            end_msg = (
                "Completed full scheduled ingest, global master parts sync, and pricing job enqueueing "
                "(Meilisearch reindex runs separately via nightly cron)."
            )
            audit_scheduled_tasks.mark_scheduled_task_completed(execution, message=end_msg)
            self._ingest_log("run completed successfully")
            self.stdout.write(self.style.SUCCESS("Successfully completed {}.".format(_TASK_NAME)))
        except Exception as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(execution, error_message=str(e))
            self.stdout.write(self.style.ERROR("Error: {}".format(str(e))))
            raise

    def _run_keystone(self) -> None:
        with self._audited_step(
            "ingest_all_providers_keystone",
            "Keystone source fetch complete: brands, parts (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Keystone: brands + parts fetches only")
            keystone.fetch_and_save_keystone_brands()
            keystone.sync_unmapped_keystone_brands_to_brands()
            keystone.fetch_and_save_all_keystone_brand_parts()

    def _run_meyer(self) -> None:
        with self._audited_step(
            "ingest_all_providers_meyer",
            "Meyer source fetch complete: catalog, unmapped brand sync (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Meyer: SFTP catalog + unmapped brand sync")
            meyer.fetch_and_save_meyer_catalog_and_inventory(force_download=False)
            meyer.sync_unmapped_meyer_brands_to_brands()

    def _run_atech(self) -> None:
        with self._audited_step(
            "ingest_all_providers_atech",
            "A-Tech source fetch complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("A-Tech: feed download + upsert")
            atech.fetch_and_save_atech_catalog(force_download=False)

    def _run_rough_country(self) -> None:
        with self._audited_step(
            "ingest_all_providers_rough_country",
            "Rough Country source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Rough Country: feed + unmapped brand sync")
            rough_country.fetch_and_save_rough_country(
                file_url=None,
                local_file_path=None,
                download=True,
            )
            rough_country.sync_unmapped_rough_country_brands_to_brands()

    def _run_quadratec(self) -> None:
        with self._audited_step(
            "ingest_all_providers_quadratec",
            "Quadratec source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Quadratec: feeds + unmapped brand sync")
            quadratec.fetch_and_save_quadratec()
            quadratec.sync_unmapped_quadratec_brands_to_brands()

    def _run_motorstate(self) -> None:
        with self._audited_step(
            "ingest_all_providers_motorstate",
            "Motor State source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # One FTP file carries the whole catalog, so the nightly pass reads it end to end --
            # no availability spine, no per-part hydrate. Brands come from the feed too (the
            # API's brand list runs behind it). Per-company pricing is not pulled here; that
            # belongs to the pricing-job queue (see integration_pricing_sync_jobs).
            self._ingest_log("Motor State: FTP catalog feed + unmapped brand sync")
            motorstate_feed.fetch_and_save_motorstate_catalog_from_feed(force_download=True)
            motorstate_feed.sync_motorstate_content_from_feed(force_download=True)
            motorstate.sync_unmapped_motorstate_brands_to_brands()

    def _run_wps(self) -> None:
        with self._audited_step(
            "ingest_all_providers_wps",
            "WPS source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # Brands/warehouses/products are small and cheap to re-read; items run incrementally
            # off filter[updated_at][gt] so the nightly pass moves only what changed. Per-company
            # pricing is not fetched here -- that belongs to the pricing-job queue.
            self._ingest_log("WPS: brands + warehouses + products + item updates")
            wps.fetch_and_save_wps_brands()
            wps.fetch_and_save_wps_warehouses()
            wps.fetch_and_save_wps_products()
            wps.fetch_and_save_wps_items_updates()
            wps.sync_unmapped_wps_brands_to_brands()

    def _run_helmet_house(self) -> None:
        with self._audited_step(
            "ingest_all_providers_helmet_house",
            "Helmet House source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # One ~10 MB CSV holds the whole catalog and it is rewritten once a day, so there is
            # no incremental path to take -- the nightly pass just re-reads it. force_download is
            # left on so the nightly run never syncs yesterday's cached copy. Per-company pricing
            # is not fetched here; that belongs to the pricing-job queue.
            self._ingest_log("Helmet House: catalog CSV + unmapped brand sync")
            helmet_house.fetch_and_save_helmet_house_catalog(force_download=True)
            helmet_house.sync_unmapped_helmet_house_brands_to_brands()

    def _run_the_wheel_group(self) -> None:
        with self._audited_step(
            "ingest_all_providers_the_wheel_group",
            "The Wheel Group source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("The Wheel Group: mastersheet + unmapped brand sync")
            the_wheel_group.fetch_and_save_the_wheel_group()
            the_wheel_group.sync_unmapped_the_wheel_group_brands_to_brands()

    def _run_elite_wheel(self) -> None:
        with self._audited_step(
            "ingest_all_providers_elite_wheel",
            "Elite Wheel source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Elite Wheel: workbook + unmapped brand sync")
            elite_wheel.fetch_and_save_elite_wheel()
            elite_wheel.sync_unmapped_elite_wheel_brands_to_brands()

    def _run_dlg(self) -> None:
        with self._audited_step(
            "ingest_all_providers_dlg",
            "DLG source fetch complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("DLG: inventory SFTP + upsert")
            dlg.fetch_and_save_dlg_catalog(force_download=False)
            dlg.sync_unmapped_dlg_brands_to_brands()

    def _run_sb(self) -> None:
        with self._audited_step(
            "ingest_all_providers_sb",
            "S&B source fetch + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # Two shared Google Sheets hold the whole S&B/JLT catalog, pricing and fitment, so
            # there is nothing per-company to iterate here. force_download is deliberately OFF:
            # this command runs hourly, the client caches both workbooks for six hours, and S&B
            # revise their price sheet a handful of times a year -- pulling 2 MB from Google every
            # hour would buy nothing and invite throttling. Same reasoning as Rough Country, whose
            # client caches for the same six hours. Use ``sync_sb --force-download`` for an
            # immediate refresh after S&B announce a price change.
            self._ingest_log("S&B: dealer workbooks + unmapped brand sync")
            sb.fetch_and_save_sb(force_download=False)
            sb.sync_unmapped_sb_brands_to_brands()
            # Live inventory is the per-company half: each dealer's forwarded file on their own
            # relay folder. Cached the same way, so an hourly pass is a cheap stat() unless a new
            # file has actually landed.
            self._ingest_log("S&B: live inventory relay sweep")
            sb.fetch_and_save_sb_inventory(force_download=False)

    def _run_demon(self) -> None:
        with self._audited_step(
            "ingest_all_providers_demon",
            "Demon inbound mail + file ingest into the raw tables complete.",
            continue_on_error=True,
        ):
            # Inbound mail first, so files that arrived by email are in the store before the ingest reads it.
            # The command lands with the inbound-email work; until it exists this step only ingests the store.
            inbound_error: typing.Optional[Exception] = None
            if "process_inbound_emails" in get_commands():
                self._ingest_log("Demon: processing inbound emails")
                try:
                    call_command("process_inbound_emails")
                except Exception as e:
                    inbound_error = e
                    self._ingest_log(
                        "Demon: process_inbound_emails failed ({!s}); ingesting the store anyway".format(e)
                    )
            else:
                self._ingest_log("Demon: process_inbound_emails command not installed; skipping inbound mail")
            self._ingest_log("Demon: file store ingest")
            result = demon.fetch_and_save_demon(force=False)
            for line in result.lines:
                self._ingest_log("Demon: {}".format(line))
            if inbound_error is not None:
                raise inbound_error
            if result.errors:
                raise RuntimeError("Demon ingest errors: {}".format("; ".join(result.errors)))

    def _run_tristate(self) -> None:
        with self._audited_step(
            "ingest_all_providers_tristate",
            "TSE relay feed check + catalog copy from tristate_parts + unmapped brand sync "
            "complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # Tri-State's feed is a relay delivery (Meyer's shape) and no rep has set one up
            # yet, so this call normally finds nothing and logs that. It is in the hourly cycle
            # anyway because that is what turns the first real delivery into the logged layout
            # the parser still needs -- see the placeholder note in services/tristate.py. It
            # never raises on an undelivered feed, only on a relay we cannot reach.
            self._ingest_log("TSE: relay feed check")
            tristate.fetch_and_save_tristate_catalog_and_inventory(force_download=False)
            # The catalog itself still comes from the PACE-sourced seed table, DB to DB -- no
            # credentials, no network, and unrelated to the relay above.
            self._ingest_log("TSE: copying catalog from tristate_parts seed + unmapped brand sync")
            tristate.sync_unmapped_tse_brands_to_brands()
            tristate.sync_tse_parts_from_tristate_part_seed()

    def _run_atd(self) -> None:
        with self._audited_step(
            "ingest_all_providers_atd",
            "ATD unmapped brand sync complete (catalog/pricing/stock fetched per-company via the "
            "pricing job queue, not here -- see integration_pricing_sync_jobs' ATD branch).",
            continue_on_error=True,
        ):
            # No shared/primary account to crawl here -- ATD ties catalog, cost AND stock all to
            # the dealer's own locationnumber, so there is nothing to fetch without a specific
            # company's credentials. Each active connection's own full sweep runs from the
            # per-company pricing job queue instead (see _fetch_raw_pricing's ATD branch). This
            # step only maps whatever ATDBrand rows those sweeps have discovered so far.
            self._ingest_log("ATD: unmapped brand sync (catalog/pricing fetched per-company)")
            atd.sync_unmapped_atd_brands_to_brands()

    def _run_allpro(self) -> None:
        with self._audited_step(
            "ingest_all_providers_allpro",
            "AllPro FTP brand + catalog/inventory sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            primary_cp = allpro.primary_allpro_company_provider()
            if not primary_cp:
                self._ingest_log("AllPro: no active primary connection -- skipping.")
                return
            self._ingest_log("AllPro: fetching brands + unmapped brand sync + catalog/inventory (FTP)")
            allpro.fetch_and_save_allpro_brands(primary_cp.id)
            allpro.sync_unmapped_allpro_brands_to_brands()
            allpro.fetch_and_save_allpro_catalog(primary_cp.id)

    def _run_thoroughbred(self) -> None:
        with self._audited_step(
            "ingest_all_providers_thoroughbred",
            "Thoroughbred Diesel public HawkSearch catalog fetch + unmapped brand sync "
            "complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # No credentials needed at all -- the catalog is fully public. Unlike AllPro/TSE
            # there is no "primary connection" to check first.
            self._ingest_log("Thoroughbred: fetching public HawkSearch catalog + unmapped brand sync")
            thoroughbred.fetch_and_save_thoroughbred_catalog()
            thoroughbred.sync_unmapped_thoroughbred_brands_to_brands()

    def _run_xdp(self) -> None:
        with self._audited_step(
            "ingest_all_providers_xdp",
            "XDP public SearchSpring catalog sweep + Miva weight enrichment + house-brand "
            "dealer feed + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # The catalog needs no credentials -- it is swept from the public SearchSpring index
            # brand by brand (the index enforces a 10,000-result window, so brand is the
            # partition key; see services/xdp.py:fetch_and_save_xdp_catalog).
            self._ingest_log("XDP: sweeping public SearchSpring catalog")
            xdp.fetch_and_save_xdp_catalog()
            self._ingest_log("XDP: enriching weights from Miva json.mvc")
            xdp.enrich_xdp_catalog_from_json_mvc()
            # Only XDP's own brand has a real dealer feed, and only the primary connection's
            # copy fills the XDP-wide columns. No connection, or no feed_url on it, is a logged
            # no-op -- the public catalog above is unaffected either way, and those parts simply
            # get markup-derived cost like every resold brand.
            self._ingest_log("XDP: reading primary connection's house-brand dealer feed")
            xdp.fetch_and_save_xdp_dealer_feed()
            self._ingest_log("XDP: unmapped brand sync")
            xdp.sync_unmapped_xdp_brands_to_brands()

    def _run_randys(self) -> None:
        with self._audited_step(
            "ingest_all_providers_randys",
            "RANDYS public Convermax catalogue sweep + Shopify enrichment + inventory push + "
            "unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            # Catalogue and fitment need no credentials -- RANDYS' Convermax index answers
            # without auth and its item count matches their Shopify catalogue exactly, so this
            # runs whether or not anyone has connected RANDYS.
            self._ingest_log("RANDYS: sweeping public Convermax catalogue")
            randys.fetch_and_save_randys_catalog()
            self._ingest_log("RANDYS: enriching descriptions/images/weights from Shopify")
            randys.enrich_randys_catalog_from_shopify()
            # Stock is the one part that needs a connection. No connection, or no file delivered
            # yet, is a logged no-op -- the catalogue above is unaffected either way.
            self._ingest_log("RANDYS: applying newest inventory push")
            randys.apply_randys_inventory_file()
            self._ingest_log("RANDYS: unmapped brand sync")
            randys.sync_unmapped_randys_brands_to_brands()

    def _run_wheelpros(self) -> None:
        with self._audited_step(
            "ingest_all_providers_wheelpros",
            "WheelPros source fetch (wheel, tire, accessories) + unmapped brand sync complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("WheelPros: wheel, tire, accessories (parallel) + unmapped brand sync")

            def _fetch_feed(ft: str) -> None:
                self._ingest_log("WheelPros: fetching feed={}".format(ft))
                wheelpros.fetch_and_save_wheelpros(
                    local_file_path=None,
                    download=True,
                    local_only=False,
                    feed_type=ft,
                )
                connection.close()

            with concurrent.futures.ThreadPoolExecutor(
                max_workers=3,
                thread_name_prefix="wheelpros_feed",
            ) as wp_pool:
                futs = {wp_pool.submit(_fetch_feed, ft): ft for ft in ("wheel", "tire", "accessories")}
                for fut in concurrent.futures.as_completed(futs):
                    ft = futs[fut]
                    try:
                        fut.result()
                        self._ingest_log("WheelPros: feed={} finished".format(ft))
                    except Exception as exc:  # noqa: BLE001
                        self._ingest_log("WheelPros: feed={} failed: {!s}".format(ft, exc))

            # The Product API pass runs *after* the three CSV feeds so there are rows to enrich,
            # and *before* the brand sync so any brand it creates gets mapped in the same run.
            # Deliberately swallowed: the API is a separate entitlement on a separate transport,
            # and it going down must not cost us the SFTP catalog we just ingested or the brand
            # sync below. Failures are logged and the next night retries -- the upsert makes a
            # partial pass harmless.
            try:
                self._ingest_log("WheelPros: Product API enrichment (images, UPC, nip, inventory)")
                api_stats = wheelpros_products.run(
                    wheelpros_products.get_product_api_client(),
                    progress=lambda message: None,
                )
                self._ingest_log(
                    "WheelPros: Product API done -- {} enriched, {} inserted, {} slices ({} failed)".format(
                        api_stats.parts_updated, api_stats.parts_inserted,
                        api_stats.slices_done, api_stats.slices_skipped,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                self._ingest_log("WheelPros: Product API enrichment failed: {!s}".format(exc))

            wheelpros.sync_unmapped_wheelpros_brands_to_brands()

    def _run_premier(self) -> None:
        with self._audited_step(
            "ingest_all_providers_premier",
            "Premier source fetch complete: brands, parts (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Premier: brands + parts fetches only")
            premier.fetch_and_save_premier_brands()
            premier.sync_unmapped_premier_brands_to_brands()
            premier.fetch_and_save_all_premier_brand_parts()

    def _run_vossen(self) -> None:
        with self._audited_step(
            "ingest_all_providers_vossen",
            "Vossen source fetch + brand mapping complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("Vossen: feed + brand mapping")
            vossen.fetch_and_save_vossen(
                file_url=None,
                local_file_path=None,
                download=True,
            )
            vossen.ensure_vossen_brand_and_mapping()

    def _run_ntw(self) -> None:
        with self._audited_step(
            "ingest_all_providers_ntw",
            "NTW source fetch + brand mapping complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("NTW: feed + brand mapping")
            ntw.fetch_and_save_ntw_catalog()
            ntw.sync_unmapped_ntw_brands_to_brands()

    def _run_tirerack(self) -> None:
        with self._audited_step(
            "ingest_all_providers_tirerack",
            "TireRack source fetch + brand mapping complete (derived in sync_all).",
            continue_on_error=True,
        ):
            self._ingest_log("TireRack: feed + brand mapping")
            tirerack.fetch_and_save_tirerack_catalog()
            tirerack.sync_unmapped_tirerack_brands_to_brands()
