# CR-11, online stores and mixed businesses: three new empty tables (lanyard_facts, lanyard_channels,
# lanyard_profile_links) and a nullable lanyard_checks.channel_id. No existing row changes. Reverse drops them.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0284_lanyard_ein_hash"),
    ]

    operations = [
        migrations.CreateModel(
            name="LanyardFact",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("key", models.CharField(max_length=48)),
                ("value", models.JSONField(blank=True, null=True)),
                ("source", models.CharField(max_length=16)),
                ("observed_at", models.DateTimeField()),
                ("is_current", models.BooleanField(default=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "location",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="+",
                        to="src.companylocation",
                    ),
                ),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="facts", to="src.lanyardprofile"
                    ),
                ),
                (
                    "verified_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "lanyard_facts"},
        ),
        migrations.AddIndex(
            model_name="lanyardfact",
            index=models.Index(fields=["profile", "key", "is_current"], name="lanyard_fact_profile_key"),
        ),
        migrations.CreateModel(
            name="LanyardChannel",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.CharField(max_length=16)),
                ("url", models.CharField(max_length=500)),
                ("seller_name", models.CharField(blank=True, max_length=200, null=True)),
                ("seller_id", models.CharField(blank=True, max_length=100, null=True)),
                ("is_primary", models.BooleanField(default=False)),
                ("status", models.CharField(default="not_checked", max_length=16)),
                ("checked_at", models.DateTimeField(blank=True, null=True)),
                ("source_label", models.CharField(blank=True, max_length=200, null=True)),
                ("result_summary", models.CharField(blank=True, max_length=200, null=True)),
                ("evidence", models.JSONField(blank=True, null=True)),
                ("sort_order", models.PositiveSmallIntegerField(default=0)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="channels", to="src.lanyardprofile"
                    ),
                ),
            ],
            options={"db_table": "lanyard_channels"},
        ),
        migrations.CreateModel(
            name="LanyardProfileLink",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("declared_name", models.CharField(max_length=200)),
                ("ein_hash", models.CharField(max_length=64)),
                ("ein_last4", models.CharField(max_length=4)),
                ("relation", models.CharField(max_length=24)),
                ("source", models.CharField(default="declared", max_length=24)),
                ("status", models.CharField(default="pending", max_length=16)),
                ("confirmed_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "confirmed_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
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
                        on_delete=django.db.models.deletion.CASCADE, related_name="links", to="src.lanyardprofile"
                    ),
                ),
                (
                    "related_profile",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="incoming_links",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={"db_table": "lanyard_profile_links"},
        ),
        migrations.AddConstraint(
            model_name="lanyardprofilelink",
            constraint=models.UniqueConstraint(fields=("profile", "ein_hash"), name="lanyard_link_profile_ein"),
        ),
        migrations.AddField(
            model_name="lanyardcheck",
            name="channel",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="+",
                to="src.lanyardchannel",
            ),
        ),
    ]
