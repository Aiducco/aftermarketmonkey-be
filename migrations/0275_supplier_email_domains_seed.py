# Lanyard step 4: the first supplier sender domains we read from a connected mailbox. Each is linked to its provider by
# kind when that provider exists (no row is written for a kind that isn't there). A small, deliberate list: staff add
# more in the admin as shops' mail shows them. Reverse deletes exactly these domains.
from django.db import migrations

# (domain, supplier name, BrandProviderKind value or None)
DOMAINS = [
    ("turn14.com", "Turn 14 Distribution", 1),
    ("keystoneautomotive.com", "Keystone Automotive", 3),
    ("lkqcorp.com", "Keystone Automotive (LKQ)", 3),
    ("wheelpros.com", "Wheel Pros", 5),
    ("meyerdistributing.com", "Meyer Distributing", 6),
    ("premierwd.com", "Premier Performance", 28),
    ("roughcountry.com", "Rough Country", 4),
    ("atdonline.com", "American Tire Distributors", 9),
    ("partsauthority.com", "Parts Authority", 25),
    ("quadratec.com", "Quadratec", 37),
]


def seed(apps, schema_editor):
    Providers = apps.get_model("src", "Providers")
    SupplierEmailDomain = apps.get_model("src", "SupplierEmailDomain")
    for domain, name, kind in DOMAINS:
        provider = Providers.objects.filter(kind=kind).order_by("id").first() if kind else None
        SupplierEmailDomain.objects.get_or_create(domain=domain, defaults={"supplier_name": name, "provider": provider})


def unseed(apps, schema_editor):
    SupplierEmailDomain = apps.get_model("src", "SupplierEmailDomain")
    SupplierEmailDomain.objects.filter(domain__in=[d for d, _, _ in DOMAINS]).delete()


class Migration(migrations.Migration):
    dependencies = [("src", "0274_lanyard_trade")]

    operations = [migrations.RunPython(seed, unseed)]
