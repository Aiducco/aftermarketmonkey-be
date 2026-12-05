# Direct brands: IntegrationRequest.dealer_account_number, the shop's account number at the brand, set by the brand on
# approval. Nullable add on integration_requests (metadata only, no rewrite); SET LOCAL lock_timeout bounds the lock wait
# (on timeout nothing is applied and `migrate` is simply re-run). Shops already approved stay NULL until the brand adds
# their number. Reverse drops the column.
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0264_direct_brand_settings"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="integrationrequest",
            name="dealer_account_number",
            field=models.CharField(blank=True, max_length=64, null=True),
        ),
    ]
