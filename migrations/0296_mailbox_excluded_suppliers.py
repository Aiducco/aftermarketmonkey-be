# Order emails Part 3: suppliers a shop excluded from its mailbox. Additive: one JSON column with a default (existing
# rows get []). Reverse: RemoveField.
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0295_order_emails_read"),
    ]

    operations = [
        migrations.AddField(
            model_name="mailboxconnection",
            name="excluded_suppliers",
            field=models.JSONField(blank=True, default=list),
        ),
    ]
