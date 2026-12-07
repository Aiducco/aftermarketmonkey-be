# Lanyard step 4, connections and trade history: a shop's connected mailbox (Gmail, read-only), the supplier sender
# domains we read, the order events read from supplier email, and the senders a shop excluded. Four new empty tables;
# nothing existing changes. Reverse drops them.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0273_lanyard_sharing"),
    ]

    operations = [
        migrations.CreateModel(
            name="SupplierEmailDomain",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("domain", models.CharField(max_length=255, unique=True)),
                ("supplier_name", models.CharField(max_length=128)),
                ("active", models.BooleanField(default=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "provider",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="email_domains",
                        to="src.providers",
                    ),
                ),
            ],
            options={"db_table": "supplier_email_domains"},
        ),
        migrations.CreateModel(
            name="LanyardEmailConnection",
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
                (
                    "company",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="lanyard_email_connection",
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
            options={"db_table": "lanyard_email_connections"},
        ),
        migrations.CreateModel(
            name="LanyardTradeEvent",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("supplier_name", models.CharField(max_length=128)),
                ("sender", models.CharField(max_length=255)),
                ("sender_domain", models.CharField(max_length=255)),
                ("message_id", models.CharField(max_length=64)),
                ("subject", models.CharField(blank=True, max_length=255, null=True)),
                ("kind", models.CharField(max_length=16)),
                ("order_ref", models.CharField(blank=True, max_length=128, null=True)),
                ("occurred_on", models.DateField()),
                ("amount", models.DecimalField(blank=True, decimal_places=2, max_digits=12, null=True)),
                ("item_count", models.PositiveIntegerField(blank=True, null=True)),
                ("matched", models.BooleanField(default=False)),
                ("excluded", models.BooleanField(default=False)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="trade_events",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "provider",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="src.providers",
                    ),
                ),
            ],
            options={"db_table": "lanyard_trade_events"},
        ),
        migrations.AddIndex(
            model_name="lanyardtradeevent",
            index=models.Index(fields=["profile", "occurred_on"], name="lanyard_trade_event_on"),
        ),
        migrations.AddConstraint(
            model_name="lanyardtradeevent",
            constraint=models.UniqueConstraint(fields=("profile", "message_id"), name="lanyard_trade_event_message"),
        ),
        migrations.CreateModel(
            name="LanyardExcludedSender",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("sender", models.CharField(max_length=255)),
                ("excluded_at", models.DateTimeField(auto_now_add=True)),
                (
                    "excluded_by",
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
                        related_name="excluded_senders",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={"db_table": "lanyard_excluded_senders"},
        ),
        migrations.AddConstraint(
            model_name="lanyardexcludedsender",
            constraint=models.UniqueConstraint(fields=("profile", "sender"), name="lanyard_excluded_sender_unique"),
        ),
    ]
