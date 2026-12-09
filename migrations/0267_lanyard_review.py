# Lanyard, build step 2: our review.
# New table lanyard_requests (what a reviewer asked the shop for), empty. Nullable add lanyard_profiles.level_hold_until
# (metadata only, existing rows stay NULL). SET LOCAL lock_timeout bounds the lock wait on lanyard_profiles.
# Reverse drops the table and the column.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0266_lanyard"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="lanyardprofile",
            name="level_hold_until",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="LanyardRequest",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("message", models.TextField()),
                ("asked_at", models.DateTimeField(auto_now_add=True)),
                ("reply", models.TextField(blank=True, null=True)),
                ("answered_at", models.DateTimeField(blank=True, null=True)),
                ("closed_at", models.DateTimeField(blank=True, null=True)),
                (
                    "answered_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "asked_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "check_item",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="requests",
                        to="src.lanyardcheck",
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="requests", to="src.lanyardprofile"
                    ),
                ),
            ],
            options={
                "db_table": "lanyard_requests",
                "indexes": [models.Index(fields=["profile", "asked_at"], name="lanyard_request_profile_at")],
            },
        ),
    ]
