# Order emails Part 1: `mailbox_connections`, one row per company that connected a mailbox (Gmail, read-only). Schema
# only, a new table: nothing is backfilled and no existing table is touched, so code from before this change is
# unaffected after a code-only revert. No Postgres-only SQL.
# Reverse: drops the table; stored (encrypted) refresh tokens are lost. Only run it by name if this is the last applied
# migration on the target (`showmigrations src`).
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0293_order_package_carrier_tracking"),
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
    ]

    operations = [
        migrations.CreateModel(
            name="MailboxConnection",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("kind", models.CharField(default="gmail", max_length=16)),
                ("email", models.CharField(max_length=255)),
                ("refresh_token_encrypted", models.TextField(blank=True, null=True)),
                ("status", models.CharField(default="connected", max_length=24)),
                ("status_reason", models.CharField(blank=True, max_length=255, null=True)),
                ("connected_at", models.DateTimeField()),
                ("history_id", models.CharField(blank=True, max_length=32, null=True)),
                ("backfill_done_at", models.DateTimeField(blank=True, null=True)),
                ("last_sync_at", models.DateTimeField(blank=True, null=True)),
                ("messages_read", models.PositiveIntegerField(default=0)),
                ("disconnected_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "company",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="mailbox_connection",
                        to="src.company",
                    ),
                ),
                (
                    "connected_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "mailbox_connections"},
        ),
    ]
