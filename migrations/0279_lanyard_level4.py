# Lanyard step 6.5a, Level 4: two nullable columns on lanyard_profiles (level3_since, level4_hold_until) and a new
# empty table lanyard_website_codes. Existing rows get NULL; 0280 fills level3_since. Reverse drops them.
import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("src", "0278_lanyard_people"),
    ]

    operations = [
        migrations.AddField(
            model_name="lanyardprofile", name="level3_since", field=models.DateTimeField(blank=True, null=True)
        ),
        migrations.AddField(
            model_name="lanyardprofile", name="level4_hold_until", field=models.DateTimeField(blank=True, null=True)
        ),
        migrations.CreateModel(
            name="LanyardWebsiteCode",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("email", models.CharField(max_length=254)),
                ("domain", models.CharField(max_length=253)),
                ("code_hash", models.CharField(max_length=64)),
                ("attempts", models.PositiveSmallIntegerField(default=0)),
                ("expires_at", models.DateTimeField()),
                ("confirmed_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="website_codes",
                        to="src.lanyardprofile",
                    ),
                ),
                (
                    "sent_by",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={"db_table": "lanyard_website_codes"},
        ),
        migrations.AddIndex(
            model_name="lanyardwebsitecode",
            index=models.Index(fields=["profile", "created_at"], name="lanyard_webcode_profile"),
        ),
    ]
