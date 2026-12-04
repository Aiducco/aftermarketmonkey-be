# Direct brands, step 2 of 2 (data only; 0262 holds the schema). Creates the Demon provider (kind 43), links it to the
# existing DEMON POWERSPORTS brand by name, and, where the AftermarketScout house company (id 58) exists, gives it the
# Demon connection (DirectBrand, primary CompanyProviders from its relay credentials, main-space SpaceProvider).
# Migration-state models have no custom save() or main_for, so every row is created explicitly.
# Brand: exactly one case-insensitive name match -> link it; several -> raise; none -> raise when company 58 exists
# (production signal: the brand must exist), else seed it (staging, dev, LP) and mark it in Brands.data so the reverse
# can tell it apart. No other Brands row is created or changed.
# Reverse removes the house connection (only when nothing else uses it), the BrandProviders link, a brand this migration
# seeded (only when unused) and the provider (only when nothing points at it). A pre-existing brand is never deleted.
from django.db import migrations

DEMON_KIND = 43
BRAND_NAME = "DEMON POWERSPORTS"
HOUSE_COMPANY_ID = 58
HOUSE_COMPANY_NAME = "AftermarketScout"
SEED_MARKER = {"created_by_migration": "0263_direct_brands_demon_provider"}


def create_demon_provider(apps, schema_editor):
    Providers = apps.get_model("src", "Providers")
    Brands = apps.get_model("src", "Brands")
    BrandProviders = apps.get_model("src", "BrandProviders")
    Company = apps.get_model("src", "Company")
    Space = apps.get_model("src", "Space")
    SpaceProvider = apps.get_model("src", "SpaceProvider")
    CompanyProviders = apps.get_model("src", "CompanyProviders")
    DirectBrand = apps.get_model("src", "DirectBrand")

    provider, _ = Providers.objects.get_or_create(
        kind=DEMON_KIND,
        defaults={
            "name": "Demon",
            "status": 1,
            "status_name": "ACTIVE",
            "type": 2,
            "type_name": "DISTRIBUTOR",
            "kind_name": "DEMON",
        },
    )

    house = Company.objects.filter(id=HOUSE_COMPANY_ID).first()

    brands = list(Brands.objects.filter(name__iexact=BRAND_NAME))
    if len(brands) > 1:
        raise RuntimeError("More than one brand named %s: %s" % (BRAND_NAME, [b.id for b in brands]))
    if brands:
        brand = brands[0]
        BrandProviders.objects.get_or_create(brand=brand, provider=provider)
        print("linked brand %s %s" % (brand.id, BRAND_NAME))
    elif house is not None:
        raise RuntimeError("%s brand not found" % BRAND_NAME)
    else:
        brand = Brands.objects.create(name=BRAND_NAME, status=1, status_name="ACTIVE", data=SEED_MARKER)
        BrandProviders.objects.get_or_create(brand=brand, provider=provider)
        print("seeded brand %s" % BRAND_NAME)

    if (
        house is None
        or house.name != HOUSE_COMPANY_NAME
        or not house.relay_sftp_username
        or not house.relay_sftp_password
    ):
        print("house company %s not found; skipped" % HOUSE_COMPANY_ID)
        return

    DirectBrand.objects.get_or_create(provider=provider, defaults={"house_company": house})
    company_provider = CompanyProviders.objects.filter(company=house, provider=provider).first()
    if company_provider is None:
        company_provider = CompanyProviders.objects.create(
            company=house,
            provider=provider,
            primary=True,
            active=True,
            credentials={
                "feed": {"sftp_user": house.relay_sftp_username, "sftp_password": house.relay_sftp_password},
                "order": {},
            },
        )
    space = Space.objects.filter(company=house, is_main=True).first()
    if space is None:
        print("no main space for %s; SpaceProvider skipped" % HOUSE_COMPANY_ID)
        return
    SpaceProvider.objects.get_or_create(space=space, provider=provider, defaults={"company_provider": company_provider})


def remove_demon_provider(apps, schema_editor):
    Providers = apps.get_model("src", "Providers")
    Brands = apps.get_model("src", "Brands")
    BrandProviders = apps.get_model("src", "BrandProviders")
    MasterPart = apps.get_model("src", "MasterPart")
    SpaceProvider = apps.get_model("src", "SpaceProvider")
    CompanyProviders = apps.get_model("src", "CompanyProviders")
    DirectBrand = apps.get_model("src", "DirectBrand")
    PurchaseOrder = apps.get_model("src", "PurchaseOrder")

    provider = Providers.objects.filter(kind=DEMON_KIND).first()
    if provider is None:
        return

    direct_brand = DirectBrand.objects.filter(provider=provider).first()
    if direct_brand is not None:
        connections = CompanyProviders.objects.filter(provider=provider)
        house_connections = connections.filter(company_id=direct_brand.house_company_id)
        others = connections.exclude(company_id=direct_brand.house_company_id).exists()
        in_use = PurchaseOrder.objects.filter(company_provider__in=house_connections).exists()
        if not others and not in_use:
            SpaceProvider.objects.filter(provider=provider).delete()
            house_connections.delete()
            direct_brand.delete()

    for link in BrandProviders.objects.filter(provider=provider):
        brand = link.brand
        link.delete()
        seeded = (
            isinstance(brand.data, dict)
            and brand.data.get("created_by_migration") == SEED_MARKER["created_by_migration"]
        )
        if (
            seeded
            and not BrandProviders.objects.filter(brand=brand).exists()
            and not MasterPart.objects.filter(brand=brand).exists()
        ):
            brand.delete()

    still_used = (
        CompanyProviders.objects.filter(provider=provider).exists()
        or DirectBrand.objects.filter(provider=provider).exists()
        or BrandProviders.objects.filter(provider=provider).exists()
    )
    if not still_used:
        provider.delete()


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0262_direct_brands_schema"),
    ]

    operations = [
        migrations.RunPython(create_demon_provider, remove_demon_provider),
    ]
