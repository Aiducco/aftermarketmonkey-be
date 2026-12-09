# Lanyard step 6.5a, data only: level3_since for every shop at Level 3 today, from its last level_changed event that
# reached Level 3 (or the profile's last update when there is none). The 90 days for Level 4 count from there.
# Touches only profiles with level >= 3. Reverse clears the column. The details JSON lookup is Postgres (SQLite
# settings run no migrations).
from django.db import migrations


def fill(apps, schema_editor):
    Profile = apps.get_model("src", "LanyardProfile")
    Event = apps.get_model("src", "LanyardEvent")
    for profile in Profile.objects.filter(level__gte=3, level3_since__isnull=True):
        event = (
            Event.objects.filter(profile_id=profile.id, action="level_changed", details__level_to=3)
            .order_by("-at")
            .first()
        )
        Profile.objects.filter(id=profile.id).update(level3_since=event.at if event else profile.updated_at)


def clear(apps, schema_editor):
    apps.get_model("src", "LanyardProfile").objects.update(level3_since=None)


class Migration(migrations.Migration):
    dependencies = [("src", "0279_lanyard_level4")]

    operations = [migrations.RunPython(fill, clear)]
