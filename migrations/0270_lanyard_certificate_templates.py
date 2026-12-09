# Lanyard resale certificates, part 2: the forms Lanyard fills in.
# New table lanyard_certificate_templates, empty here and seeded by 0271 (MTC and SST). No existing table changes.
# Reverse drops the table.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0269_lanyard_tax_registrations_backfill"),
    ]

    operations = [
        migrations.CreateModel(
            name="LanyardCertificateTemplate",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("code", models.CharField(max_length=32)),
                ("version", models.PositiveIntegerField(default=1)),
                ("name", models.CharField(max_length=128)),
                ("covers_states", models.JSONField(blank=True, default=list)),
                ("pdf_template_key", models.CharField(max_length=512)),
                ("pdf_file_name", models.CharField(blank=True, max_length=255, null=True)),
                ("field_map", models.JSONField(blank=True, default=dict)),
                ("statement_text", models.TextField()),
                ("validity_rule", models.JSONField(blank=True, default=dict)),
                ("accepts_electronic_signature", models.BooleanField(default=True)),
                ("active", models.BooleanField(default=True)),
                ("notes", models.TextField(blank=True, null=True)),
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
            ],
            options={"db_table": "lanyard_certificate_templates"},
        ),
        migrations.AddConstraint(
            model_name="lanyardcertificatetemplate",
            constraint=models.UniqueConstraint(fields=("code", "version"), name="lanyard_certificate_template_version"),
        ),
    ]
