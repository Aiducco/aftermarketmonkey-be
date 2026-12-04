"""
Ingest Demon's files (price list, fitment workbooks, optional stock file) from the file store into the raw tables.

Propagation into MasterPart / ProviderPart / pricing is a separate step (BE-7 adds ``sync_derived_from_demon``
and calls it from here after the ingest).
"""
from django.core.management.base import BaseCommand, CommandError

from src.audit import scheduled_tasks as audit_scheduled_tasks
from src.integrations.clients.demon import exceptions as demon_exceptions
from src.integrations.services import demon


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
            "--stock-file",
            type=str,
            default=None,
            help="Name of a file in the Demon store to use as the stock file (the catalog has no stock pattern yet).",
        )

    def handle(self, *args, **options):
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
            # BE-7 hook: propagate into MasterPart / ProviderPart / pricing here (sync_derived_from_demon).
            audit_scheduled_tasks.mark_scheduled_task_completed(execution, message=" | ".join(result.lines)[:2000])
        except demon_exceptions.DemonException as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(execution, error_message=str(e))
            raise CommandError(str(e))
        except Exception as e:
            audit_scheduled_tasks.mark_scheduled_task_failed(execution, error_message=str(e) or repr(e))
            raise
