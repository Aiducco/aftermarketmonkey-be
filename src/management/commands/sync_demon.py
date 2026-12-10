"""
Ingest Demon's files (price list, fitment workbooks, optional stock file) from the file store into the raw tables.

After the ingest the raw tables are propagated into MasterPart / ProviderPart / inventory / house price / fitment
(``master_parts.sync_derived_from_demon``). ``--purge`` undoes that propagation (rollback aid).
"""
from django.core.management.base import BaseCommand, CommandError

from src.audit import scheduled_tasks as audit_scheduled_tasks
from src.integrations.clients.demon import exceptions as demon_exceptions
from src.integrations.services import demon, master_parts
from src.search import direct_brands_index


class Command(BaseCommand):
    help = (
        "Ingest the newest Demon files from the file store into DirectBrandPart / DirectBrandFitment "
        "(unchanged files are skipped; a large price change or a thin stock file is held for review)."
    )

    def add_arguments(self, parser):
        parser.add_argument("--force", action="store_true", help="Re-ingest files even if their sha256 is unchanged.")
        parser.add_argument(
            "--apply-held-price-list",
            action="store_true",
            help="Apply the price list that was held for review (large price change or dropped SKUs).",
        )
        parser.add_argument(
            "--apply-held-stock",
            action="store_true",
            help="Apply the stock file that was held for review (it named under 50%% of active SKUs).",
        )
        parser.add_argument(
            "--purge",
            action="store_true",
            help="Rollback aid: undo the propagation (Demon provider parts, house prices, Demon fitment and owners, "
            "masters Demon created that nothing else references). Raw tables are kept.",
        )
        parser.add_argument("--dry-run", action="store_true", help="With --purge: print what would be deleted.")
        parser.add_argument(
            "--stock-file",
            type=str,
            default=None,
            help="Name of a file in the Demon store to use as the stock file (default: the newest file matching the stock pattern).",
        )

    def handle(self, *args, **options):
        if options.get("dry_run") and not options.get("purge"):
            raise CommandError("--dry-run only applies to --purge.")
        if options.get("purge"):
            for line in demon.purge_demon(dry_run=bool(options.get("dry_run"))):
                self.stdout.write(line)
            return
        audit_scheduled_tasks.cleanup_stale_started_executions("sync_demon")
        execution = audit_scheduled_tasks.start_scheduled_task_execution("sync_demon")
        try:
            result = demon.fetch_and_save_demon(
                force=bool(options.get("force")),
                apply_held_price_list=bool(options.get("apply_held_price_list")),
                apply_held_stock=bool(options.get("apply_held_stock")),
                stock_file=options.get("stock_file"),
            )
            for line in result.lines:
                self.stdout.write(line)
            if result.errors:
                raise CommandError("Demon ingest finished with errors: {}".format("; ".join(result.errors)))
            for line in master_parts.sync_derived_from_demon():
                self.stdout.write(line)
                result.lines.append(line)
            # Demon's own filters on parts search read the small direct-brand index; refresh it now so stock,
            # prices and fitment match this import. A failure here must not fail the import itself.
            try:
                uploaded, deleted = direct_brands_index.reindex()
                line = "direct-brand search index: {} parts, {} removed".format(uploaded, deleted)
            except Exception as e:  # noqa: BLE001
                line = "direct-brand search index refresh failed: {!s}".format(e)
            self.stdout.write(line)
            result.lines.append(line)
            audit_scheduled_tasks.mark_scheduled_task_completed(execution, message=" | ".join(result.lines)[:2000])
        except demon_exceptions.DemonException as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(execution, error_message=str(e))
            raise CommandError(str(e))
        except Exception as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(execution, error_message=str(e) or repr(e))
            raise
