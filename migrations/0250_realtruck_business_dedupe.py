# Business-level dedupe for realtruck_leads. Additive and nullable (business_key) or defaulted
# (is_primary_location), so it applies to the existing 6,495 rows with no backfill: every row
# stays exactly as it is until the dedupe_realtruck_businesses command groups them. The grouping
# itself is a data change and lives in that command, not here -- it needs union-find over shared
# domains and normalised names, which is not expressible as a RunPython one-liner and is cheap to
# re-run as the scraper adds dealers.
#
# The two indexes are on a 12 MB table, so neither build is a locking concern.
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0249_plan_expiry_downgrade"),
    ]

    operations = [
        migrations.AddField(
            model_name="realtrucklead",
            name="business_key",
            field=models.TextField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="realtrucklead",
            name="is_primary_location",
            field=models.BooleanField(default=False),
        ),
        migrations.AddIndex(
            model_name="realtrucklead",
            index=models.Index(fields=["business_key"], name="realtruck_leads_bizkey_idx"),
        ),
        migrations.AddIndex(
            model_name="realtrucklead",
            index=models.Index(fields=["is_primary_location"], name="realtruck_leads_primary_idx"),
        ),
    ]
