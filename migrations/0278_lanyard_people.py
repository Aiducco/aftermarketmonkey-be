# Lanyard step 6.3, People: a new empty table lanyard_people, the owners and officers a shop declares. No change to
# existing tables. Reverse drops the table.
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("src", "0277_lanyard_rechecks_alerts")]

    operations = [
        migrations.CreateModel(
            name="LanyardPerson",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("full_name", models.CharField(max_length=128)),
                ("title", models.CharField(blank=True, max_length=64, null=True)),
                ("is_owner", models.BooleanField(default=False)),
                ("is_officer", models.BooleanField(default=False)),
                ("ownership_percent", models.PositiveSmallIntegerField(blank=True, null=True)),
                ("email", models.CharField(blank=True, max_length=254, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="people", to="src.lanyardprofile"
                    ),
                ),
            ],
            options={"db_table": "lanyard_people"},
        ),
        migrations.AddIndex(
            model_name="lanyardperson",
            index=models.Index(fields=["profile", "id"], name="lanyard_person_profile"),
        ),
    ]
