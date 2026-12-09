# Lanyard levels review, Part 0, data only:
# - lanyard_level_history from every level_changed event (no cause keys: the events didn't record them), and
#   level_changed_at from the newest one.
# - The two new Level 1 checks for every submitted profile, as passed: email_confirmed (they already sign in with
#   that email; new submits get a confirm link) and can_act (they submitted as an Owner or Admin and attested).
#   Their level is not recomputed here; refresh_lanyard_levels does it the next day.
# Reverse deletes the history rows and the two checks, and clears level_changed_at.
from django.db import migrations


def fill(apps, schema_editor):
    Profile = apps.get_model("src", "LanyardProfile")
    Event = apps.get_model("src", "LanyardEvent")
    History = apps.get_model("src", "LanyardLevelHistory")
    Check = apps.get_model("src", "LanyardCheck")
    for event in Event.objects.filter(action="level_changed").order_by("at", "id").iterator():
        details = event.details or {}
        if details.get("level_from") is None or details.get("level_to") is None:
            continue
        if details["level_from"] == details["level_to"]:
            continue
        History.objects.create(
            profile_id=event.profile_id,
            from_level=details["level_from"],
            to_level=details["level_to"],
            cause_check_keys=[],
            actor_id=event.actor_id,
            at=event.at,
        )
        Profile.objects.filter(id=event.profile_id).update(level_changed_at=event.at)
    for profile in Profile.objects.filter(submitted_at__isnull=False).select_related("submitted_by"):
        submitter = profile.submitted_by
        values = {
            "email_confirmed": {"email": submitter.email if submitter else None},
            "can_act": {"admins": None},
        }
        for key, value in values.items():
            Check.objects.get_or_create(
                profile_id=profile.id,
                location_id=None,
                check_key=key,
                defaults={
                    "level": 1,
                    "status": "passed",
                    "provider": "auto",
                    "value_checked": value,
                    "evidence": {"backfilled": True},
                    "checked_at": profile.submitted_at,
                },
            )


def clear(apps, schema_editor):
    apps.get_model("src", "LanyardLevelHistory").objects.all().delete()
    apps.get_model("src", "LanyardCheck").objects.filter(check_key__in=["email_confirmed", "can_act"]).delete()
    apps.get_model("src", "LanyardProfile").objects.update(level_changed_at=None)


class Migration(migrations.Migration):
    dependencies = [("src", "0281_lanyard_level_history")]

    operations = [migrations.RunPython(fill, clear)]
