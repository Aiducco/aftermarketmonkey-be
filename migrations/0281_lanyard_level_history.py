# Lanyard levels review, Part 0: lanyard_profiles.level_changed_at (nullable) and a new empty table
# lanyard_level_history. Existing rows get NULL; 0282 fills both from the level_changed events. Reverse drops them.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0280_lanyard_level3_since"),
    ]

    operations = [
        migrations.AddField(
            model_name="lanyardprofile", name="level_changed_at", field=models.DateTimeField(blank=True, null=True)
        ),
        migrations.CreateModel(
            name="LanyardLevelHistory",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("from_level", models.PositiveSmallIntegerField()),
                ("to_level", models.PositiveSmallIntegerField()),
                ("cause_check_keys", models.JSONField(blank=True, default=list)),
                ("at", models.DateTimeField()),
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
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="level_history",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={"db_table": "lanyard_level_history"},
        ),
        migrations.AddIndex(
            model_name="lanyardlevelhistory",
            index=models.Index(fields=["profile", "at"], name="lanyard_levelhist_profile"),
        ),
    ]
