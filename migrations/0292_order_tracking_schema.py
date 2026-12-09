# Order tracking, Phase 1 schema (docs/plans/order-tracking.md, Data model). Two new tables: `order_packages` (one box
# per order, keyed by tracking number or `truck:<distributor order>`) and `order_events` (the timeline; idempotent
# through a partial unique on (order, dedup_key)); each carries a CheckConstraint "exactly one of purchase_order /
# external_purchase_order". Plus tracking columns on purchase_orders, external_purchase_orders and
# purchase_order_distributor_orders. EVERY new column on an existing table is NULLABLE with NO default, so code from
# before the feature can still insert rows after a code-only revert (the deploy also runs new code briefly on the old
# schema, `docker compose up -d` before `migrate`). Schema only: nothing is backfilled here (the backfill is a
# command). Existing rows are untouched; Postgres adds nullable columns as metadata, no table rewrite.
# Reverse: drops the two tables and the added columns/indexes; tracking data is lost. Only run it by name if this is
# the last applied migration on the target (`showmigrations src`), otherwise leave the nullable columns in place.
import django.core.serializers.json
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0291_lanyard_level1_marks_and_state"),
    ]

    operations = [
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_state",
            field=models.CharField(blank=True, max_length=24, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="has_backorder",
            field=models.BooleanField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_eta",
            field=models.DateField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_delivered_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_summary",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_updated_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_resolved_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_next_check_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="tracking_failure_count",
            field=models.PositiveSmallIntegerField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="status_corrected_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorder",
            name="fulfilled_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddIndex(
            model_name="purchaseorder",
            index=models.Index(fields=["company", "tracking_state"], name="po_company_tracking_state_idx"),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_state",
            field=models.CharField(blank=True, max_length=24, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="has_backorder",
            field=models.BooleanField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_eta",
            field=models.DateField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_delivered_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_summary",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_updated_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="tracking_resolved_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="fulfillment_state",
            field=models.CharField(blank=True, max_length=24, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="invoices",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="order_date_source",
            field=models.CharField(blank=True, max_length=16, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="distributor_detail_fetched_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="distributor_rechecked_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddIndex(
            model_name="externalpurchaseorder",
            index=models.Index(fields=["company", "tracking_state"], name="ext_po_company_tracking_idx"),
        ),
        migrations.AddField(
            model_name="purchaseorderdistributororder",
            name="fulfillment_lines",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorderdistributororder",
            name="estimated_ship_date",
            field=models.DateField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorderdistributororder",
            name="delivered_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorderdistributororder",
            name="detail_fetched_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="purchaseorderdistributororder",
            name="invoiced_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="OrderPackage",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("package_key", models.CharField(max_length=128)),
                ("tracking_number", models.CharField(blank=True, max_length=64, null=True)),
                ("carrier_code", models.CharField(max_length=24)),
                ("carrier_raw", models.CharField(blank=True, max_length=128, null=True)),
                ("service", models.CharField(blank=True, max_length=64, null=True)),
                ("ship_date", models.DateField(blank=True, null=True)),
                (
                    "items",
                    models.JSONField(blank=True, default=list, encoder=django.core.serializers.json.DjangoJSONEncoder),
                ),
                ("distributor_status", models.CharField(blank=True, max_length=64, null=True)),
                ("distributor_delivered_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "company",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="order_packages",
                        to="src.company",
                    ),
                ),
                (
                    "distributor_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="packages",
                        to="src.purchaseorderdistributororder",
                    ),
                ),
                (
                    "external_purchase_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="packages",
                        to="src.externalpurchaseorder",
                    ),
                ),
                (
                    "purchase_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="packages",
                        to="src.purchaseorder",
                    ),
                ),
            ],
            options={
                "db_table": "order_packages",
            },
        ),
        migrations.CreateModel(
            name="OrderEvent",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.PositiveSmallIntegerField()),
                ("kind_name", models.CharField(max_length=32)),
                ("source", models.PositiveSmallIntegerField()),
                ("source_name", models.CharField(blank=True, max_length=128, null=True)),
                ("label", models.CharField(max_length=64)),
                ("detail", models.TextField(blank=True, null=True)),
                ("occurred_at", models.DateTimeField()),
                ("time_basis", models.CharField(max_length=8)),
                ("sort_at", models.DateTimeField()),
                ("seen", models.BooleanField(default=False)),
                ("seen_at", models.DateTimeField(blank=True, null=True)),
                ("dedup_key", models.CharField(max_length=255)),
                (
                    "data",
                    models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
                ),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "company",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="order_events",
                        to="src.company",
                    ),
                ),
                (
                    "distributor_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="events",
                        to="src.purchaseorderdistributororder",
                    ),
                ),
                (
                    "external_purchase_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="events",
                        to="src.externalpurchaseorder",
                    ),
                ),
                (
                    "package",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="events",
                        to="src.orderpackage",
                    ),
                ),
                (
                    "purchase_order",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="events",
                        to="src.purchaseorder",
                    ),
                ),
            ],
            options={
                "db_table": "order_events",
            },
        ),
        migrations.AddIndex(
            model_name="orderpackage",
            index=models.Index(fields=["carrier_code", "tracking_number"], name="order_pkg_carrier_number_idx"),
        ),
        migrations.AddConstraint(
            model_name="orderpackage",
            constraint=models.CheckConstraint(
                check=models.Q(
                    models.Q(("external_purchase_order__isnull", True), ("purchase_order__isnull", False)),
                    models.Q(("external_purchase_order__isnull", False), ("purchase_order__isnull", True)),
                    _connector="OR",
                ),
                name="order_pkg_exactly_one_order",
            ),
        ),
        migrations.AddConstraint(
            model_name="orderpackage",
            constraint=models.UniqueConstraint(
                condition=models.Q(("purchase_order__isnull", False)),
                fields=("purchase_order", "package_key"),
                name="order_pkg_po_key_uniq",
            ),
        ),
        migrations.AddConstraint(
            model_name="orderpackage",
            constraint=models.UniqueConstraint(
                condition=models.Q(("external_purchase_order__isnull", False)),
                fields=("external_purchase_order", "package_key"),
                name="order_pkg_ext_po_key_uniq",
            ),
        ),
        migrations.AddIndex(
            model_name="orderevent",
            index=models.Index(fields=["purchase_order", "sort_at"], name="order_event_po_sort_idx"),
        ),
        migrations.AddIndex(
            model_name="orderevent",
            index=models.Index(fields=["external_purchase_order", "sort_at"], name="order_event_ext_po_sort_idx"),
        ),
        migrations.AddConstraint(
            model_name="orderevent",
            constraint=models.CheckConstraint(
                check=models.Q(
                    models.Q(("external_purchase_order__isnull", True), ("purchase_order__isnull", False)),
                    models.Q(("external_purchase_order__isnull", False), ("purchase_order__isnull", True)),
                    _connector="OR",
                ),
                name="order_event_exactly_one_order",
            ),
        ),
        migrations.AddConstraint(
            model_name="orderevent",
            constraint=models.UniqueConstraint(
                condition=models.Q(("purchase_order__isnull", False)),
                fields=("purchase_order", "dedup_key"),
                name="order_event_po_dedup_uniq",
            ),
        ),
        migrations.AddConstraint(
            model_name="orderevent",
            constraint=models.UniqueConstraint(
                condition=models.Q(("external_purchase_order__isnull", False)),
                fields=("external_purchase_order", "dedup_key"),
                name="order_event_ext_po_dedup_uniq",
            ),
        ),
    ]
