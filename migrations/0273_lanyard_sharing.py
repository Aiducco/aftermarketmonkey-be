# Lanyard step 3, brands see it: a shop shares its Lanyard with a direct brand, and a brand asks a shop a question.
# New tables lanyard_shares and lanyard_brand_questions (both empty). direct_brands gains lanyard_min_level
# (default 0): a constant default, so on Postgres 11+ the add is a metadata change and existing brands read as
# "no Lanyard needed". SET LOCAL lock_timeout bounds the lock wait on direct_brands. Reverse drops the two tables and
# the column.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0272_lanyard_issued_certificates"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="directbrand",
            name="lanyard_min_level",
            field=models.PositiveSmallIntegerField(default=0),
        ),
        migrations.CreateModel(
            name="LanyardShare",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("scopes", models.JSONField(blank=True, default=list)),
                ("message", models.TextField(blank=True, null=True)),
                ("consented_at", models.DateTimeField()),
                ("revoked_at", models.DateTimeField(blank=True, null=True)),
                (
                    "consented_by",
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
                        on_delete=django.db.models.deletion.CASCADE, related_name="shares", to="src.lanyardprofile"
                    ),
                ),
                (
                    "provider",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="lanyard_shares", to="src.providers"
                    ),
                ),
                (
                    "revoked_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "lanyard_shares"},
        ),
        migrations.AddConstraint(
            model_name="lanyardshare",
            constraint=models.UniqueConstraint(fields=("profile", "provider"), name="lanyard_share_profile_provider"),
        ),
        migrations.CreateModel(
            name="LanyardBrandQuestion",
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
                    "request",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="lanyard_questions",
                        to="src.integrationrequest",
                    ),
                ),
            ],
            options={"db_table": "lanyard_brand_questions"},
        ),
        migrations.AddIndex(
            model_name="lanyardbrandquestion",
            index=models.Index(fields=["request", "asked_at"], name="lanyard_bq_request_at"),
        ),
    ]
