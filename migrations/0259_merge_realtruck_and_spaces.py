# Merge migration, no operations. Production applied 0250_realtruck_business_dedupe (hotfix line on main) while
# staging built the multi-spaces chain 0250_company_space_allowance .. 0258 on the same parent, 0249. This joins
# the two leaves so `migrate` has a single head on both databases. The two chains touch unrelated tables
# (realtruck_leads vs company/space/shop-system tables), so their order does not matter.
from django.db import migrations


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0250_realtruck_business_dedupe"),
        ("src", "0258_shop_systems_not_null"),
    ]

    operations = []
