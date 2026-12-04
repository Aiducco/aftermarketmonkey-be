# Direct brands, step 1 of 2 (schema only; 0263 seeds the Demon provider). New tables: direct_brands,
# direct_brand_parts, direct_brand_fitments, direct_brand_fitment_owners, inbound_emails. New NULLable columns on
# integration_requests (access-request status; NULL = a legacy "notify me" row, no backfill, so code from before the
# feature keeps working) and on part_request_audit (a plain integer, no FK, no index, no default: a metadata-only add
# on a large table, so no rewrite). No Positive*Field anywhere (they emit CHECK constraints). Nothing alters
# master_parts, provider_parts or master_part_fitments; the only reference to master_parts is the owner table's FK.
# The migration is one transaction: SET LOCAL lock_timeout bounds the wait for the part_request_audit and
# integration_requests locks (on timeout nothing is applied and `migrate` is simply re-run off-peak).
# Reverse drops the new tables and columns.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0259_merge_realtruck_and_spaces"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="integrationrequest",
            name="status",
            field=models.CharField(
                blank=True,
                choices=[
                    ("pending", "Pending"),
                    ("approved", "Approved"),
                    ("declined", "Declined"),
                    ("revoked", "Revoked"),
                ],
                max_length=16,
                null=True,
            ),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="requested_by",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="direct_brand_requests",
                to=settings.AUTH_USER_MODEL,
            ),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="requested_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="decided_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="updated_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="decided_by",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="direct_brand_decisions",
                to=settings.AUTH_USER_MODEL,
            ),
        ),
        migrations.AddField(
            model_name="integrationrequest",
            name="decline_reason",
            field=models.TextField(blank=True, null=True),
        ),
        migrations.AddIndex(
            model_name="integrationrequest",
            index=models.Index(fields=["provider", "status"], name="integration_req_prov_status"),
        ),
        migrations.AddField(
            model_name="partrequestaudit",
            name="direct_brand_provider_id",
            field=models.IntegerField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="DirectBrand",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("order_email", models.CharField(blank=True, max_length=255, null=True)),
                ("inbound_sender_emails", models.JSONField(blank=True, default=list)),
                ("ingest_state", models.JSONField(blank=True, default=dict)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "provider",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.PROTECT,
                        related_name="direct_brand_config",
                        to="src.providers",
                    ),
                ),
                (
                    "house_company",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.PROTECT,
                        related_name="direct_brands_housed",
                        to="src.company",
                    ),
                ),
                (
                    "brand_company",
                    models.OneToOneField(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.PROTECT,
                        related_name="direct_brand_as_brand",
                        to="src.company",
                    ),
                ),
            ],
            options={"db_table": "direct_brands"},
        ),
        migrations.CreateModel(
            name="DirectBrandPart",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("line", models.CharField(max_length=32)),
                ("sku", models.CharField(max_length=255)),
                ("upc", models.TextField(blank=True, null=True)),
                ("category", models.TextField(blank=True, null=True)),
                ("description", models.TextField(blank=True, null=True)),
                ("dealer_price", models.DecimalField(decimal_places=2, max_digits=10)),
                ("msrp", models.DecimalField(blank=True, decimal_places=2, max_digits=10, null=True)),
                ("weight", models.DecimalField(blank=True, decimal_places=3, max_digits=10, null=True)),
                ("length", models.DecimalField(blank=True, decimal_places=3, max_digits=10, null=True)),
                ("width", models.DecimalField(blank=True, decimal_places=3, max_digits=10, null=True)),
                ("height", models.DecimalField(blank=True, decimal_places=3, max_digits=10, null=True)),
                ("image_url", models.TextField(blank=True, null=True)),
                ("bullet_features", models.TextField(blank=True, null=True)),
                ("long_description", models.TextField(blank=True, null=True)),
                ("one_line_fitment", models.TextField(blank=True, null=True)),
                ("raw_data", models.JSONField(blank=True, default=dict)),
                ("active", models.BooleanField(default=True)),
                ("stock_qty", models.IntegerField(blank=True, null=True)),
                ("stock_synced_at", models.DateTimeField(blank=True, null=True)),
                ("stock_source_filename", models.CharField(blank=True, max_length=255, null=True)),
                ("created_master_part_id", models.BigIntegerField(blank=True, null=True)),
                ("source_filename", models.CharField(blank=True, default="", max_length=255)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="direct_brand_parts",
                        to="src.providers",
                    ),
                ),
            ],
            options={"db_table": "direct_brand_parts", "unique_together": {("provider", "sku")}},
        ),
        migrations.CreateModel(
            name="DirectBrandFitment",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("sku", models.CharField(max_length=255)),
                ("year_start", models.IntegerField(blank=True, null=True)),
                ("year_end", models.IntegerField(blank=True, null=True)),
                ("all_years", models.BooleanField(default=False)),
                ("make", models.CharField(blank=True, default="", max_length=255)),
                ("model_group", models.CharField(blank=True, default="", max_length=255)),
                ("model", models.CharField(blank=True, default="", max_length=255)),
                ("submodel", models.CharField(blank=True, default="", max_length=255)),
                ("vehicle_type", models.CharField(blank=True, default="", max_length=255)),
                ("position", models.CharField(blank=True, default="", max_length=255)),
                ("note", models.TextField(blank=True, default="")),
                ("engine_base_id", models.CharField(blank=True, default="", max_length=255)),
                ("source_file", models.CharField(max_length=32)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="direct_brand_fitments",
                        to="src.providers",
                    ),
                ),
            ],
            options={"db_table": "direct_brand_fitments"},
        ),
        migrations.AddIndex(
            model_name="directbrandfitment",
            index=models.Index(fields=["provider", "sku"], name="dbf_provider_sku_idx"),
        ),
        migrations.CreateModel(
            name="DirectBrandFitmentOwner",
            fields=[
                (
                    "master_part",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.CASCADE,
                        primary_key=True,
                        related_name="direct_brand_fitment_owner",
                        serialize=False,
                        to="src.masterpart",
                    ),
                ),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="direct_brand_fitment_owners",
                        to="src.providers",
                    ),
                ),
            ],
            options={"db_table": "direct_brand_fitment_owners"},
        ),
        migrations.CreateModel(
            name="InboundEmail",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("event_id", models.CharField(max_length=255, unique=True)),
                ("email_id", models.CharField(blank=True, default="", max_length=255)),
                ("from_email", models.CharField(blank=True, default="", max_length=255)),
                ("to_emails", models.JSONField(blank=True, default=list)),
                ("subject", models.CharField(blank=True, default="", max_length=998)),
                ("status", models.CharField(default="received", max_length=32)),
                ("attempts", models.IntegerField(default=0)),
                ("next_attempt_at", models.DateTimeField(blank=True, null=True)),
                ("processing_started_at", models.DateTimeField(blank=True, null=True)),
                ("attachments", models.JSONField(blank=True, default=list)),
                ("error", models.TextField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "direct_brand",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="inbound_emails",
                        to="src.directbrand",
                    ),
                ),
            ],
            options={"db_table": "inbound_emails"},
        ),
        migrations.AddIndex(
            model_name="inboundemail",
            index=models.Index(fields=["status", "next_attempt_at"], name="inbound_status_next_idx"),
        ),
    ]
