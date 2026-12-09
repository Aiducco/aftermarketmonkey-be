# Lanyard, build step 1: the shop's verified business profile.
# New tables lanyard_profiles (one per company), lanyard_documents, lanyard_checks and lanyard_events; all start empty
# (a profile is created the first time an admin opens Settings, Lanyard).
# Nullable adds on company (phone, website: shared with General Info) and company_locations (its Google listing, shop
# type and the stored address check): metadata only, no rewrite, existing rows stay NULL. SET LOCAL lock_timeout bounds the
# lock wait on those two tables (on timeout nothing is applied and `migrate` is simply re-run).
# Reverse drops the tables and the columns.
import django.core.serializers.json
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0265_integration_request_dealer_account_number"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="company",
            name="phone",
            field=models.CharField(blank=True, max_length=32, null=True),
        ),
        migrations.AddField(
            model_name="company",
            name="website",
            field=models.CharField(blank=True, max_length=255, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="google_place_id",
            field=models.CharField(blank=True, max_length=255, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="google_place",
            field=models.JSONField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="location_type",
            field=models.CharField(blank=True, max_length=32, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="address_type",
            field=models.CharField(blank=True, max_length=16, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="is_mailbox",
            field=models.BooleanField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="address_checked_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="companylocation",
            name="address_check",
            field=models.JSONField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="LanyardProfile",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                (
                    "status",
                    models.CharField(
                        choices=[
                            ("draft", "Draft"),
                            ("in_review", "In review"),
                            ("needs_info", "Needs info"),
                            ("verified", "Verified"),
                            ("not_verified", "Not verified"),
                        ],
                        default="draft",
                        max_length=16,
                    ),
                ),
                ("level", models.PositiveSmallIntegerField(default=0)),
                ("legal_name", models.CharField(blank=True, max_length=255, null=True)),
                ("entity_type", models.CharField(blank=True, max_length=32, null=True)),
                ("ein_encrypted", models.TextField(blank=True, null=True)),
                ("ein_last4", models.CharField(blank=True, max_length=4, null=True)),
                ("registration_state", models.CharField(blank=True, max_length=8, null=True)),
                ("founded_year", models.PositiveSmallIntegerField(blank=True, null=True)),
                ("ap_email", models.CharField(blank=True, max_length=255, null=True)),
                ("submitted_at", models.DateTimeField(blank=True, null=True)),
                ("attested_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "company",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.CASCADE, related_name="lanyard_profile", to="src.company"
                    ),
                ),
                (
                    "main_contact",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.userprofile",
                    ),
                ),
                (
                    "submitted_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "lanyard_profiles"},
        ),
        migrations.CreateModel(
            name="LanyardDocument",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("type", models.CharField(max_length=32)),
                ("state", models.CharField(blank=True, max_length=8, null=True)),
                ("form", models.CharField(blank=True, max_length=16, null=True)),
                ("number", models.CharField(blank=True, max_length=64, null=True)),
                ("issued_on", models.DateField(blank=True, null=True)),
                ("expires_on", models.DateField(blank=True, null=True)),
                ("file_key", models.CharField(max_length=512)),
                ("file_name", models.CharField(blank=True, max_length=255, null=True)),
                ("mime", models.CharField(blank=True, max_length=128, null=True)),
                ("size", models.PositiveIntegerField(blank=True, null=True)),
                ("sha256", models.CharField(blank=True, max_length=64, null=True)),
                ("extracted", models.JSONField(blank=True, null=True)),
                ("status", models.CharField(default="uploaded", max_length=16)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "location",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.companylocation",
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="documents",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "uploaded_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "lanyard_documents"},
        ),
        migrations.AddIndex(
            model_name="lanyarddocument",
            index=models.Index(fields=["profile", "type"], name="lanyard_doc_profile_type"),
        ),
        migrations.CreateModel(
            name="LanyardCheck",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("check_key", models.CharField(max_length=48)),
                ("level", models.PositiveSmallIntegerField()),
                ("status", models.CharField(default="pending", max_length=16)),
                ("value_checked", models.JSONField(blank=True, null=True)),
                ("evidence", models.JSONField(blank=True, null=True)),
                ("provider", models.CharField(blank=True, max_length=32, null=True)),
                ("checked_at", models.DateTimeField(blank=True, null=True)),
                ("expires_at", models.DateTimeField(blank=True, null=True)),
                ("changed_at", models.DateTimeField(blank=True, null=True)),
                ("note_to_shop", models.TextField(blank=True, null=True)),
                ("note_internal", models.TextField(blank=True, null=True)),
                (
                    "checked_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "location",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="lanyard_checks",
                        to="src.companylocation",
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="checks", to="src.lanyardprofile"
                    ),
                ),
            ],
            options={"db_table": "lanyard_checks"},
        ),
        migrations.AddConstraint(
            model_name="lanyardcheck",
            constraint=models.UniqueConstraint(
                fields=("profile", "location", "check_key"), name="lanyard_check_location_key"
            ),
        ),
        migrations.AddConstraint(
            model_name="lanyardcheck",
            constraint=models.UniqueConstraint(
                condition=models.Q(("location__isnull", True)),
                fields=("profile", "check_key"),
                name="lanyard_check_profile_key",
            ),
        ),
        migrations.CreateModel(
            name="LanyardEvent",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("action", models.CharField(max_length=48)),
                (
                    "details",
                    models.JSONField(blank=True, default=dict, encoder=django.core.serializers.json.DjangoJSONEncoder),
                ),
                ("at", models.DateTimeField(auto_now_add=True)),
                (
                    "actor",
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
                        on_delete=django.db.models.deletion.CASCADE, related_name="events", to="src.lanyardprofile"
                    ),
                ),
            ],
            options={"db_table": "lanyard_events"},
        ),
        migrations.AddIndex(
            model_name="lanyardevent",
            index=models.Index(fields=["profile", "at"], name="lanyard_event_profile_at"),
        ),
    ]
