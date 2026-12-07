# Lanyard step 6.2, keep it current: lanyard_checks gains last_rechecked_at (nullable, so the add is a metadata change
# and existing checks read as "never re-checked"), and a new empty table lanyard_brand_alerts holds what brands are
# told when a shop that shares with them drops a level. SET LOCAL lock_timeout bounds the lock wait on lanyard_checks.
# Reverse drops the table and the column.
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("src", "0276_lanyard_phone_photos_checks")]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="lanyardcheck",
            name="last_rechecked_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.CreateModel(
            name="LanyardBrandAlert",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.CharField(max_length=24)),
                ("level_from", models.PositiveSmallIntegerField()),
                ("level_to", models.PositiveSmallIntegerField()),
                ("message", models.TextField()),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("read_at", models.DateTimeField(blank=True, null=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="brand_alerts",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="lanyard_alerts", to="src.providers"
                    ),
                ),
                (
                    "request",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="lanyard_alerts",
                        to="src.integrationrequest",
                    ),
                ),
            ],
            options={"db_table": "lanyard_brand_alerts"},
        ),
        migrations.AddIndex(
            model_name="lanyardbrandalert",
            index=models.Index(fields=["provider", "created_at"], name="lanyard_alert_provider_at"),
        ),
    ]
