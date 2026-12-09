# Lanyard levels review, Part 1: lanyard_profiles.ein_hash (nullable, indexed) and dba_names (JSON list, default []),
# and a new empty table lanyard_risk_flags. Existing rows get NULL / []; 0284 fills ein_hash. Reverse drops them.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0282_lanyard_level1_checks"),
    ]

    operations = [
        migrations.AddField(
            model_name="lanyardprofile",
            name="ein_hash",
            field=models.CharField(blank=True, db_index=True, max_length=64, null=True),
        ),
        migrations.AddField(
            model_name="lanyardprofile", name="dba_names", field=models.JSONField(blank=True, default=list)
        ),
        migrations.CreateModel(
            name="LanyardRiskFlag",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.CharField(max_length=32)),
                ("details", models.JSONField(blank=True, default=dict)),
                ("match_key", models.CharField(max_length=128)),
                ("status", models.CharField(default="open", max_length=16)),
                ("outcome", models.CharField(blank=True, max_length=16, null=True)),
                ("opened_at", models.DateTimeField()),
                ("decided_at", models.DateTimeField(blank=True, null=True)),
                ("note_internal", models.TextField(blank=True, null=True)),
                (
                    "decided_by",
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
                        related_name="risk_flags",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "related_profile",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={"db_table": "lanyard_risk_flags"},
        ),
        migrations.AddConstraint(
            model_name="lanyardriskflag",
            constraint=models.UniqueConstraint(
                fields=("profile", "kind", "match_key"), name="lanyard_riskflag_profile_kind_match"
            ),
        ),
        migrations.AddIndex(
            model_name="lanyardriskflag",
            index=models.Index(fields=["status"], name="lanyard_riskflag_status"),
        ),
    ]
