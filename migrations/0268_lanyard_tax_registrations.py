# Lanyard resale certificates, part 1: tax details.
# New table lanyard_tax_registrations (a location's permit number, proof and state-issued certificate), empty here and
# filled by 0269. Nullable adds lanyard_profiles.resale_business_type and resale_items_description (metadata only,
# existing rows stay NULL). SET LOCAL lock_timeout bounds the lock wait on lanyard_profiles.
# Reverse drops the table and the columns.
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0267_lanyard_review"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="lanyardprofile",
            name="resale_business_type",
            field=models.CharField(blank=True, max_length=64, null=True),
        ),
        migrations.AddField(
            model_name="lanyardprofile",
            name="resale_items_description",
            field=models.TextField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="LanyardTaxRegistration",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("state", models.CharField(max_length=8)),
                ("permit_number", models.CharField(blank=True, max_length=64, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "location",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="+", to="src.companylocation"
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="tax_registrations",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "proof_document",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.lanyarddocument",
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
            ],
            options={"db_table": "lanyard_tax_registrations"},
        ),
        migrations.AddConstraint(
            model_name="lanyardtaxregistration",
            constraint=models.UniqueConstraint(
                fields=("profile", "location"), name="lanyard_tax_registration_location"
            ),
        ),
    ]
