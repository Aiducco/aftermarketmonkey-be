# CR-1 / CR-11, "Confirm you run this business": a new empty table, lanyard_verification_attempts. No existing row
# changes. Reverse drops it.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0285_lanyard_online_stores"),
    ]

    operations = [
        migrations.CreateModel(
            name="LanyardVerificationAttempt",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("method", models.CharField(max_length=24)),
                ("status", models.CharField(max_length=16)),
                ("target", models.CharField(blank=True, max_length=254, null=True)),
                ("target_masked", models.CharField(blank=True, max_length=254, null=True)),
                ("domain", models.CharField(blank=True, max_length=253, null=True)),
                ("code_hash", models.CharField(blank=True, max_length=64, null=True)),
                ("attempts", models.PositiveSmallIntegerField(default=0)),
                ("expires_at", models.DateTimeField(blank=True, null=True)),
                ("verified_at", models.DateTimeField(blank=True, null=True)),
                ("note", models.TextField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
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
                        related_name="verification_attempts",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={
                "db_table": "lanyard_verification_attempts",
                "indexes": [models.Index(fields=["profile", "created_at"], name="lanyard_verif_profile")],
            },
        ),
    ]
