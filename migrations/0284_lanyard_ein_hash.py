# Lanyard levels review, Part 1, data only: ein_hash for every profile with an encrypted EIN, so duplicate EINs can be
# found without decrypting (lanyard_flags.ein_hash: HMAC-SHA256 of the 9 digits, keyed from LANYARD_FERNET_KEY).
# A profile whose EIN can't be decrypted is left NULL. No flags are opened here: run lanyard_flags_backfill.
# Reverse clears ein_hash.
import hashlib
import hmac

from cryptography import fernet
from django.conf import settings
from django.db import migrations


def fill(apps, schema_editor):
    key = getattr(settings, "LANYARD_FERNET_KEY", "")
    if not key:
        return
    key = key.encode() if isinstance(key, str) else key
    box = fernet.Fernet(key)
    hmac_key = hashlib.sha256(b"lanyard-ein-hash:" + key).digest()
    Profile = apps.get_model("src", "LanyardProfile")
    for profile in Profile.objects.filter(ein_encrypted__isnull=False).only("id", "ein_encrypted").iterator():
        try:
            digits = box.decrypt(profile.ein_encrypted.encode()).decode()
        except (fernet.InvalidToken, ValueError):
            continue
        value = hmac.new(hmac_key, digits.encode(), hashlib.sha256).hexdigest()
        Profile.objects.filter(id=profile.id).update(ein_hash=value)


def clear(apps, schema_editor):
    apps.get_model("src", "LanyardProfile").objects.update(ein_hash=None)


class Migration(migrations.Migration):
    dependencies = [("src", "0283_lanyard_risk_flags")]

    operations = [migrations.RunPython(fill, clear)]
