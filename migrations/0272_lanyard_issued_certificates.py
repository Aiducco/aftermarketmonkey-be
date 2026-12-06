# Lanyard resale certificates, part 3: the certificates shops sign for suppliers.
# New table lanyard_issued_certificates (empty). direct_brands gains needed_states (JSON, default []) and
# accepts_multistate (default true): constant defaults, so on Postgres 11+ the add is a metadata change and existing
# brands read as "the shop's own states, multistate allowed". SET LOCAL lock_timeout bounds the lock wait on
# direct_brands. Reverse drops the table and the two columns.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0271_lanyard_certificate_templates_seed"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="directbrand",
            name="needed_states",
            field=models.JSONField(blank=True, default=list),
        ),
        migrations.AddField(
            model_name="directbrand",
            name="accepts_multistate",
            field=models.BooleanField(default=True),
        ),
        migrations.CreateModel(
            name="LanyardIssuedCertificate",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.CharField(max_length=16)),
                ("states", models.JSONField(default=list)),
                ("fields_snapshot", models.JSONField(blank=True, default=dict)),
                ("statement_text", models.TextField(blank=True, null=True)),
                ("pdf_file_key", models.CharField(blank=True, max_length=512, null=True)),
                ("sha256", models.CharField(blank=True, max_length=64, null=True)),
                ("status", models.CharField(default="draft", max_length=24)),
                ("signer_name", models.CharField(blank=True, max_length=128, null=True)),
                ("signer_title", models.CharField(blank=True, max_length=128, null=True)),
                ("signer_ip", models.CharField(blank=True, max_length=64, null=True)),
                ("signer_user_agent", models.CharField(blank=True, max_length=512, null=True)),
                ("signed_at", models.DateTimeField(blank=True, null=True)),
                ("valid_from", models.DateField(blank=True, null=True)),
                ("valid_until", models.DateField(blank=True, null=True)),
                ("revoked_at", models.DateTimeField(blank=True, null=True)),
                ("status_reason", models.TextField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "created_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="issued_certificates",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.PROTECT, related_name="+", to="src.providers"
                    ),
                ),
                (
                    "signer",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "state_issued_document",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.lanyarddocument",
                    ),
                ),
                (
                    "superseded_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.lanyardissuedcertificate",
                    ),
                ),
                (
                    "template",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.PROTECT,
                        related_name="+",
                        to="src.lanyardcertificatetemplate",
                    ),
                ),
            ],
            options={"db_table": "lanyard_issued_certificates"},
        ),
        migrations.AddIndex(
            model_name="lanyardissuedcertificate",
            index=models.Index(fields=["profile", "provider", "status"], name="lanyard_cert_profile_provider"),
        ),
        migrations.AddIndex(
            model_name="lanyardissuedcertificate",
            index=models.Index(fields=["provider", "status"], name="lanyard_cert_provider_status"),
        ),
    ]
