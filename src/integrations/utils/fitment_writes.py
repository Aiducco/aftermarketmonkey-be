"""
The one writer for MasterPartFitment rows from every source.

A master part a direct brand owns (a row in direct_brand_fitment_owners) keeps only that brand's fitment, so other
sources' rows for it are dropped here instead of written. Writer batches take a shared Postgres advisory lock for the
length of their transaction; the direct-brand reconcile takes the same key exclusively, so the two never overlap.
"""
import logging
import typing

import pgbulk
from django.db import connection, transaction

from src import models as src_models

logger = logging.getLogger(__name__)

# Shared with the direct-brand reconcile, which takes pg_advisory_xact_lock on the same key.
DIRECT_BRAND_FITMENT_LOCK = 7420260112


def upsert_master_part_fitments(
    rows: typing.List[src_models.MasterPartFitment],
    *,
    unique_fields: typing.List[str],
    update_fields: typing.List[str],
    **upsert_kwargs: typing.Any,
) -> int:
    """pgbulk.upsert of MasterPartFitment rows, minus rows on direct-brand-owned masters. Returns the skipped count."""
    with transaction.atomic():
        if connection.vendor == "postgresql":
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock_shared(%s)", [DIRECT_BRAND_FITMENT_LOCK])
        master_part_ids = {row.master_part_id for row in rows}
        owned = set(
            src_models.DirectBrandFitmentOwner.objects.filter(master_part_id__in=master_part_ids).values_list(
                "master_part_id", flat=True
            )
        )
        skipped = 0
        if owned:
            kept = [row for row in rows if row.master_part_id not in owned]
            skipped = len(rows) - len(kept)
            rows = kept
            logger.info("skipped {} rows on direct-brand masters".format(skipped))
        if rows:
            pgbulk.upsert(
                src_models.MasterPartFitment,
                rows,
                unique_fields=unique_fields,
                update_fields=update_fields,
                **upsert_kwargs,
            )
    return skipped
