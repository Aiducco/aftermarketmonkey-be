# Lanyard 6.6, data only: a brand's minimum Lanyard level can no longer be Level 1 (brands see every shop below
# Level 2 as "Not verified yet", so the option is gone from Brand Portal and the API). A brand still at 1 moves to 2,
# the lowest level it can see. Reverse does nothing: which brands were at 1 isn't kept.
from django.db import migrations


def raise_to_two(apps, schema_editor):
    apps.get_model("src", "DirectBrand").objects.filter(lanyard_min_level=1).update(lanyard_min_level=2)


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0289_lanyard_permit_expires_at"),
    ]

    operations = [
        migrations.RunPython(raise_to_two, migrations.RunPython.noop),
    ]
