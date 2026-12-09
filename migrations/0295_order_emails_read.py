# Order emails Part 2 schema: orders read from a company's connected mailbox.
# - `mailbox_messages`: a new table, one row per email looked at (only what was read from it, never the email).
# - `external_purchase_orders`: `company_provider_id` and `order_account_id` become nullable (an order found only in
#   email has neither); new nullable columns `source`, `supplier_name`, `supplier_key`, `email_refs` with NO default,
#   so code from before this change still inserts rows after a code-only revert (null `source` = a distributor API
#   row, which every existing row is); and a partial unique index on (company, supplier_key, distributor_order_number)
#   for email rows only (none exist yet, so it builds instantly).
# Schema only: nothing is backfilled and existing rows are untouched. DROP NOT NULL and nullable ADD COLUMN are
# metadata changes in Postgres (no table rewrite). No Postgres-only SQL.
# Reverse: drops the table, the index and the 4 columns, and sets the two foreign keys NOT NULL again, which fails
# while an email order exists (delete those first: source = 'email'). Only run it by name if this is the last applied
# migration on the target (`showmigrations src`).
import django.core.serializers.json
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0294_mailbox_connection"),
    ]

    operations = [
        migrations.AlterField(
            model_name="externalpurchaseorder",
            name="company_provider",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.CASCADE,
                related_name="external_purchase_orders",
                to="src.companyproviders",
            ),
        ),
        migrations.AlterField(
            model_name="externalpurchaseorder",
            name="order_account",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.CASCADE,
                related_name="external_purchase_orders",
                to="src.companyproviderorderaccount",
            ),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="source",
            field=models.CharField(blank=True, max_length=8, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="supplier_name",
            field=models.CharField(blank=True, max_length=128, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="supplier_key",
            field=models.CharField(blank=True, max_length=128, null=True),
        ),
        migrations.AddField(
            model_name="externalpurchaseorder",
            name="email_refs",
            field=models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
        ),
        migrations.AddConstraint(
            model_name="externalpurchaseorder",
            constraint=models.UniqueConstraint(
                condition=models.Q(("source", "email")),
                fields=("company", "supplier_key", "distributor_order_number"),
                name="ext_po_email_order_uniq",
            ),
        ),
        migrations.CreateModel(
            name="MailboxMessage",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("message_id", models.CharField(max_length=64)),
                ("thread_id", models.CharField(blank=True, max_length=64, null=True)),
                ("sent_at", models.DateTimeField()),
                ("direction", models.CharField(max_length=8)),
                ("supplier_key", models.CharField(blank=True, max_length=128, null=True)),
                ("supplier_name", models.CharField(blank=True, max_length=128, null=True)),
                ("outcome", models.CharField(max_length=16)),
                (
                    "read",
                    models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
                ),
                ("model", models.CharField(blank=True, max_length=32, null=True)),
                ("input_tokens", models.PositiveIntegerField(blank=True, null=True)),
                ("output_tokens", models.PositiveIntegerField(blank=True, null=True)),
                ("attempts", models.PositiveSmallIntegerField(default=0)),
                ("applied_at", models.DateTimeField(blank=True, null=True)),
                (
                    "applied",
                    models.JSONField(blank=True, encoder=django.core.serializers.json.DjangoJSONEncoder, null=True),
                ),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "company",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="mailbox_messages", to="src.company"
                    ),
                ),
                (
                    "connection",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="messages",
                        to="src.mailboxconnection",
                    ),
                ),
            ],
            options={
                "db_table": "mailbox_messages",
                "unique_together": {("connection", "message_id")},
                "indexes": [
                    models.Index(fields=["company", "outcome", "applied_at"], name="mailbox_msg_apply_idx"),
                    models.Index(fields=["connection", "thread_id"], name="mailbox_msg_thread_idx"),
                ],
            },
        ),
    ]
