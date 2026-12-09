# Levels review Part 4, control by the Google listing's phone (listed_phone): three nullable columns on
# lanyard_verification_attempts (the text/call channel, the place id the number came from, Twilio's verification sid).
# No existing row changes. Reverse drops them.
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0286_lanyard_verification_attempts"),
    ]

    operations = [
        migrations.AddField(
            model_name="lanyardverificationattempt",
            name="channel",
            field=models.CharField(blank=True, max_length=8, null=True),
        ),
        migrations.AddField(
            model_name="lanyardverificationattempt",
            name="place_id",
            field=models.CharField(blank=True, max_length=255, null=True),
        ),
        migrations.AddField(
            model_name="lanyardverificationattempt",
            name="provider_ref",
            field=models.CharField(blank=True, max_length=64, null=True),
        ),
    ]
