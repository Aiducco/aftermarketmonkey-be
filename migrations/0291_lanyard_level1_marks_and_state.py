# Lanyard 6.6, data only, two fixes found in the browser pass:
# - The first submit marked the Level 1 checks "email confirmed" and "can act" as changed, so every submitted shop sat
#   in the staff Changed tab and saw "Changed, we'll check it again". Those marks are cleared; a "can act" check in
#   review keeps its mark, since its 14-day grace counts from it.
# - A profile started from sign-up got the typed state name, capitalised and cut to 8 letters ("ARIZONA",
#   "CALIFORN"), as its registration state. Those become the 2-letter code; one that matches no state is cleared.
# Reverse does nothing: the old marks and names aren't kept.
from django.db import migrations

from src.domain.lanyard_lookups import STATE_NAMES


def clear_level1_marks(apps, schema_editor):
    LanyardCheck = apps.get_model("src", "LanyardCheck")
    LanyardCheck.objects.filter(check_key="email_confirmed", changed_at__isnull=False).update(changed_at=None)
    LanyardCheck.objects.filter(
        check_key="can_act", status__in=["passed", "verified"], changed_at__isnull=False
    ).update(changed_at=None)


def _code(value):
    if value in STATE_NAMES:
        return value
    matches = [code for code, name in STATE_NAMES.items() if name.upper().startswith(value)]
    return matches[0] if len(matches) == 1 else None


def state_names_to_codes(apps, schema_editor):
    LanyardProfile = apps.get_model("src", "LanyardProfile")
    for profile in LanyardProfile.objects.filter(registration_state__isnull=False).only("id", "registration_state"):
        value = " ".join(profile.registration_state.split()).upper()
        if len(value) == 2 and value == profile.registration_state:
            continue
        LanyardProfile.objects.filter(id=profile.id).update(registration_state=_code(value) if value else None)


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0290_lanyard_min_level_no_level1"),
    ]

    operations = [
        migrations.RunPython(clear_level1_marks, migrations.RunPython.noop),
        migrations.RunPython(state_names_to_codes, migrations.RunPython.noop),
    ]
