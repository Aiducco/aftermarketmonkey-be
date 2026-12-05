# Direct brand settings: DirectBrand.shipping_policy (JSON, default {}) and settings_updated_by (NULLable FK to the auth
# user who last saved the settings). Both adds are on the small direct_brands table; SET LOCAL lock_timeout bounds the
# lock wait (on timeout nothing is applied and `migrate` is simply re-run). The data step gives the Demon direct brand
# its policy as published on demonpowersports.com, unconfirmed until a Demon user saves it; it is skipped quietly when
# there is no Demon direct brand. Reverse drops the columns (the data step reverse is a noop).
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models

DEMON_KIND = 43
DEMON_POLICY = {
    "free_shipping_threshold": "75.00",
    "standard_shipping_fee": None,
    "expedited_shipping_fee": "35.00",
    "expedited_label": "2-day delivery (lower 48 US states)",
    "handling_time": "Ships within 1-2 business days",
    "transit_time": "Delivery 1-7 days after shipment",
    "notes": (
        "Free standard shipping on orders over $75 to the lower 48 US states and non-rural areas of Canada. "
        "Expedited 2-day delivery to the lower 48 for $35 extra. Physical street address required (no PO boxes). "
        "US and Canada shipments include duties and brokerage fees."
    ),
    # Source: demonpowersports.com/pages/shipping-policy (retail policy). Unconfirmed by Demon until a brand user saves
    # it (confirmed=False shows them a "please review" notice); kept out of the notes because shops see the notes.
    "confirmed": False,
    "updated_at": None,
}


def seed_demon_policy(apps, schema_editor):
    DirectBrand = apps.get_model("src", "DirectBrand")
    direct_brand = DirectBrand.objects.filter(provider__kind=DEMON_KIND).first()
    if direct_brand is None:
        print("no Demon direct brand; shipping policy skipped")
        return
    direct_brand.shipping_policy = dict(DEMON_POLICY)
    direct_brand.save(update_fields=["shipping_policy"])


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0263_direct_brands_demon_provider"),
    ]

    operations = [
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop),
        migrations.AddField(
            model_name="directbrand",
            name="shipping_policy",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="directbrand",
            name="settings_updated_by",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="+",
                to=settings.AUTH_USER_MODEL,
            ),
        ),
        migrations.RunPython(seed_demon_policy, migrations.RunPython.noop),
    ]
