# Lanyard step 6: the business phone and the location photos join Level 2. Every submitted Lanyard gets the two new
# checks, marked changed so they show in our review queue:
# - phone_line: Pending with no number checked yet; `lanyard_backfill_phone` runs Twilio for them in batches (it is
#   billed per lookup, so not here).
# - photos: Needs review on every location that has all three photos; Not provided on the main location when it
#   doesn't.
# The level is not recomputed here. The next `refresh_lanyard_levels` run does it, and a Level 2 shop then keeps
# Level 2 for 14 days while we look (lanyard.compute_level). Reverse deletes both checks everywhere (they didn't exist
# before this migration).
from django.db import migrations
from django.utils import timezone

PHOTO_TYPES = ["photo_storefront", "photo_bays", "photo_inside"]


def _primary_id(apps, company_id):
    CompanyLocation = apps.get_model("src", "CompanyLocation")
    Space = apps.get_model("src", "Space")
    locations = CompanyLocation.objects.filter(company_id=company_id)
    location = locations.filter(is_primary=True).order_by("id").first()
    if location:
        return location.id
    main_space = Space.objects.filter(company_id=company_id, is_main=True).first()
    if main_space and main_space.location_id:
        return main_space.location_id
    oldest = locations.order_by("id").first()
    return oldest.id if oldest else None


def add_checks(apps, schema_editor):
    LanyardProfile = apps.get_model("src", "LanyardProfile")
    LanyardCheck = apps.get_model("src", "LanyardCheck")
    LanyardDocument = apps.get_model("src", "LanyardDocument")
    CompanyLocation = apps.get_model("src", "CompanyLocation")
    now = timezone.now()
    for profile in LanyardProfile.objects.filter(submitted_at__isnull=False):
        LanyardCheck.objects.get_or_create(
            profile=profile,
            location=None,
            check_key="phone_line",
            defaults={"level": 2, "status": "pending", "changed_at": now},
        )
        primary_id = _primary_id(apps, profile.company_id)
        for location in CompanyLocation.objects.filter(company_id=profile.company_id):
            newest = {}
            rows = LanyardDocument.objects.filter(location=location, type__in=PHOTO_TYPES).order_by(
                "-created_at", "-id"
            )
            for document_type, document_id in rows.values_list("type", "id"):
                newest.setdefault(document_type, document_id)
            if len(newest) == len(PHOTO_TYPES):
                defaults = {
                    "level": 2,
                    "status": "needs_review",
                    "provider": "manual",
                    "value_checked": {photo_type: newest[photo_type] for photo_type in PHOTO_TYPES},
                    "changed_at": now,
                }
            elif location.id == primary_id:
                defaults = {"level": 2, "status": "not_provided", "changed_at": now}
            else:
                continue
            LanyardCheck.objects.get_or_create(
                profile=profile, location=location, check_key="photos", defaults=defaults
            )


def remove_checks(apps, schema_editor):
    LanyardCheck = apps.get_model("src", "LanyardCheck")
    LanyardCheck.objects.filter(check_key__in=["phone_line", "photos"]).delete()


class Migration(migrations.Migration):
    dependencies = [("src", "0275_supplier_email_domains_seed")]

    operations = [migrations.RunPython(add_checks, remove_checks)]
