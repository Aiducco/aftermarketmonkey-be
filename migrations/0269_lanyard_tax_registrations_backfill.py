# Lanyard resale certificates, part 1: backfill tax details.
# For each location's newest confirmed or verified certificate (lanyard_documents, type resale_certificate or
# sales_tax_permit), one lanyard_tax_registrations row with its state, permit number and the document as proof.
# Small (one row per Lanyard location with a certificate). Reverse deletes the rows this created (all of them: the
# table is new in 0268).
from django.db import migrations

CERTIFICATE_TYPES = ["resale_certificate", "sales_tax_permit"]


def forwards(apps, schema_editor):
    Document = apps.get_model("src", "LanyardDocument")
    Registration = apps.get_model("src", "LanyardTaxRegistration")
    newest = {}
    documents = Document.objects.filter(
        type__in=CERTIFICATE_TYPES, status__in=["confirmed", "verified"], location__isnull=False
    ).order_by("-created_at", "-id")
    for document in documents:
        newest.setdefault((document.profile_id, document.location_id), document)
    for (profile_id, location_id), document in newest.items():
        Registration.objects.get_or_create(
            profile_id=profile_id,
            location_id=location_id,
            defaults={"state": document.state or "", "permit_number": document.number, "proof_document": document},
        )


def backwards(apps, schema_editor):
    apps.get_model("src", "LanyardTaxRegistration").objects.all().delete()


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0268_lanyard_tax_registrations"),
    ]

    operations = [
        migrations.RunPython(forwards, backwards),
    ]
