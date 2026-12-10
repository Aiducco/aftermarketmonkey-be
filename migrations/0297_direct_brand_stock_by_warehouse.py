# Direct brands: per-warehouse stock on the raw part row (Demon's stock file has T1 / T7 New York / T8 California
# columns). Additive: one JSON column with a default (existing rows get {}). Reverse: RemoveField.
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0296_mailbox_excluded_suppliers"),
    ]

    operations = [
        migrations.AddField(
            model_name="directbrandpart",
            name="stock_by_warehouse",
            field=models.JSONField(blank=True, default=dict),
        ),
    ]
