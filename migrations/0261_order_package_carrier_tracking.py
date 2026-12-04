# Order tracking, Phase 2 schema (docs/plans/order-tracking.md, Data model, "Phase 2"): live UPS / FedEx tracking
# columns on `order_packages`, plus a partial index on the next check time for boxes still being polled. EVERY new
# column is NULLABLE with NO default, so code from before this change can still insert rows after a code-only revert
# (the deploy also runs new code briefly on the old schema). Schema only: nothing is backfilled and existing rows are
# untouched; Postgres adds nullable columns as metadata, no table rewrite. The index is on a small table
# (hundreds of orders a month, 1-4 boxes each), so building it is instant. No Postgres-only SQL.
# Note: the plan calls the JSON column `carrier_raw`, but `order_packages.carrier_raw` already exists (the distributor's
# spelling of the carrier), so the new one is `carrier_tracking_raw`.
# Reverse: drops the index and the 12 columns; carrier tracking data is lost. Only run it by name if this is the last
# applied migration on the target (`showmigrations src`), otherwise leave the nullable columns in place.
import django.core.serializers.json
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0260_order_tracking_schema"),
    ]

    operations = [
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_tracking_provider",
            field=models.CharField(blank=True, max_length=24, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_status",
            field=models.CharField(blank=True, max_length=24, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_status_detail",
            field=models.CharField(blank=True, max_length=255, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_eta",
            field=models.DateField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_delivered_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_last_event",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_checked_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_changed_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_next_check_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_not_found_count",
            field=models.SmallIntegerField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_stopped_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_stopped_reason",
            field=models.CharField(blank=True, max_length=32, null=True),
        ),
        migrations.AddField(
            model_name="orderpackage",
            name="carrier_tracking_raw",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddIndex(
            model_name="orderpackage",
            index=models.Index(
                condition=models.Q(("carrier_stopped_at__isnull", True)),
                fields=["carrier_next_check_at"],
                name="order_pkg_carrier_due_idx",
            ),
        ),
    ]
