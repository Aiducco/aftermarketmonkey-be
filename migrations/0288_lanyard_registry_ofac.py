# Levels review Part B (CR-9 and weekly sanctions): two new empty tables, lanyard_registry_snapshots (what the state
# registry said, per profile) and lanyard_sanctions_entries (the Treasury SDN list, loaded by lanyard_ofac_refresh).
# No existing row changes. Reverse drops both.
import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0287_lanyard_attempt_phone"),
    ]

    operations = [
        migrations.CreateModel(
            name="LanyardRegistrySnapshot",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("state", models.CharField(blank=True, max_length=8, null=True)),
                ("entity_number", models.CharField(blank=True, max_length=64, null=True)),
                ("status", models.CharField(blank=True, max_length=64, null=True)),
                ("formation_date", models.DateField(blank=True, null=True)),
                ("officers", models.JSONField(blank=True, default=list)),
                ("registered_agent", models.CharField(blank=True, max_length=255, null=True)),
                ("source_label", models.CharField(blank=True, max_length=128, null=True)),
                ("record", models.JSONField(blank=True, default=dict)),
                ("fetched_at", models.DateTimeField()),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "profile",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="registry_snapshots",
                        to="src.lanyardprofile",
                    ),
                ),
            ],
            options={
                "db_table": "lanyard_registry_snapshots",
                "indexes": [models.Index(fields=["profile", "fetched_at"], name="lanyard_registry_profile")],
            },
        ),
        migrations.CreateModel(
            name="LanyardSanctionsEntry",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("uid", models.IntegerField()),
                ("name", models.CharField(max_length=512)),
                ("name_key", models.CharField(db_index=True, max_length=512)),
                ("sdn_type", models.CharField(blank=True, max_length=32, null=True)),
                ("programs", models.CharField(blank=True, max_length=255, null=True)),
                ("is_alias", models.BooleanField(default=False)),
                ("loaded_at", models.DateTimeField()),
            ],
            options={"db_table": "lanyard_sanctions_entries"},
        ),
    ]
