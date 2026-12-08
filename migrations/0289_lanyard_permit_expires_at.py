# Lanyard 6.6, data only: every resale_permit check gets the end date of the permit it checks (value_checked's
# document_id -> LanyardDocument.expires_on), as lanyard._queue_permit_check now writes it. Checks whose permit has no
# end date stay NULL (they never expire). Nothing is expired here: the next compute_level (daily
# refresh_lanyard_levels) expires a permit past its date and drops the level. Reverse clears expires_at.
import datetime

from django.db import migrations


def fill(apps, schema_editor):
    Check = apps.get_model("src", "LanyardCheck")
    Document = apps.get_model("src", "LanyardDocument")
    for check in Check.objects.filter(check_key="resale_permit").only("id", "value_checked").iterator():
        document_id = (check.value_checked or {}).get("document_id")
        if not document_id:
            continue
        expires_on = Document.objects.filter(id=document_id).values_list("expires_on", flat=True).first()
        if expires_on is None:
            continue
        expires_at = datetime.datetime.combine(expires_on, datetime.time.min, tzinfo=datetime.timezone.utc)
        Check.objects.filter(id=check.id).update(expires_at=expires_at)


def clear(apps, schema_editor):
    apps.get_model("src", "LanyardCheck").objects.filter(check_key="resale_permit").update(expires_at=None)


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0288_lanyard_registry_ofac"),
    ]

    operations = [
        migrations.RunPython(fill, clear),
    ]
