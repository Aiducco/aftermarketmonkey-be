# Lanyard resale certificates, part 2: seed the two multistate forms, version 1 of each.
# Inserts two rows into lanyard_certificate_templates (MTC and SST); touches nothing else. The blank PDFs are bundled in
# src/integrations/services/lanyard_forms. Field names were read from the official fillable PDFs: the MTC Uniform
# Sales & Use Tax Resale Certificate (revised Oct 14, 2022) and the SST Certificate of Exemption (F0003, revised
# Dec 21, 2021). Reverse deletes version 1 of both.
import re

from django.db import migrations

MTC_STATES = [
    "AK", "AL", "AR", "AZ", "CA", "CO", "CT", "FL", "GA", "HI", "ID", "IL", "IA", "KS", "KY", "ME", "MD", "MI", "MN",
    "MO", "NE", "NV", "NJ", "NM", "NC", "ND", "OH", "OK", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "WA", "WI",
]  # fmt: skip
SST_STATES = [
    "AR", "GA", "IA", "IN", "KS", "KY", "MI", "MN", "NC", "ND", "NE", "NJ", "NV", "OH", "OK", "RI", "SD", "TN", "UT",
    "VT", "WA", "WI", "WV", "WY",
]  # fmt: skip

# The MTC permit boxes carry the state plus the number of its note, e.g. "...PurchaserAZ 3", "...PurchaserNM 521".
MTC_PERMIT_FIELDS = [
    "State Registration Sellers Permit or ID Number of Purchaser" + suffix
    for suffix in (
        "AKARSSTC 1", "MO 19", "AL 2", "NE", "AR", "NV 20", "AZ 3", "NJ", "CA 4", "NM 521", "CO 56", "NC 22", "CT 7",
        "ND", "FL8", "OH23", "GA9", "OK 24", "HI 510", "PA 25", "ID11", "RI 26", "IL 512", "SC", "IA", "SD 27", "KS13",
        "TN 28", "KY14", "TX 29", "ME 15", "UT", "MD 16", "VT 30", "MI 17", "WA 31", "MN 18", "WI 32",
    )
]  # fmt: skip


def _mtc_map():
    fields = {
        "Issued to Seller": "seller.name",
        "Address": "seller.address",
        "Name of Firm Buyer": "buyer.name",
        "Address_2": "buyer.street",
        "1": "buyer.city_line",
        "Retailer": "=/On",
        "Description of Business": "business_type",
        "General description of tangible property or taxable services to be purchased from the Seller 1": (
            "items_description.1"
        ),
        "General description of tangible property or taxable services to be purchased from the Seller 2": (
            "items_description.2"
        ),
        "Title": "signer.title",
        "Date": "signed_on",
    }
    for name in MTC_PERMIT_FIELDS:
        state = re.match(r"[A-Z]{2}", name.rsplit("Purchaser", 1)[1]).group(0)
        fields[name] = "permit." + state
    # The signature box is a digital-signature field, which can't hold text: write over it instead.
    return {"fields": fields, "overlays": [{"page": 0, "x": 245, "y": 107, "size": 9, "value": "signature"}]}


def _sst_map():
    fields = {
        "Item.Your.Name": "buyer.name",
        "Item.BusinessAddress": "buyer.street",
        "Item.City": "buyer.city",
        "Item.PurchaserStateCountry": "buyer.state",
        "Item.Country": "buyer.country",
        "Item.BusinessPostalcode": "buyer.zip",
        "Item.NameofSeller": "seller.name",
        "Item.SellersAddress": "seller.street",
        "Item.SellersCity": "seller.city",
        "Item.SellersStateCountry": "seller.state",
        "Item.SellerCountry": "seller.country",
        "Item.SellersPostalCode": "seller.zip",
        # Section 3, type of business: 10 Retail trade. Section 4, reason: G Resale.
        "Item.Checkbox": "=/Retail trade",
        "Item.Checkbox2": "=/resale",
        "Item.PrintName": "signer.name",
        "Item.Title": "signer.title",
        "Item.Date": "signed_on",
    }
    for state in SST_STATES:
        fields["Item.{}IdentificationNumber".format(state)] = "permit." + state
        fields["Item.{} ID Source".format(state)] = "state." + state
        fields["Item.{}exemption".format(state)] = "reason." + state
    # The form prints its own footer at the usual spot, so the e-signature line goes below it.
    return {
        "fields": fields,
        "overlays": [{"page": 0, "x": 40, "y": 30, "size": 9, "value": "signature"}],
        "footer": {"x": 36, "y": 4, "size": 6.5},
    }


TEMPLATES = [
    {
        "code": "MTC",
        "name": "Uniform Sales & Use Tax Resale Certificate (Multistate Tax Commission)",
        "covers_states": MTC_STATES,
        "pdf_template_key": "builtin/mtc-2022-10-14.pdf",
        "pdf_file_name": "Unif-Resale-Cert-revised-10-14-22.pdf",
        "field_map": _mtc_map(),
        "statement_text": (
            "I certify that the business named above is registered for sales and use tax in the states listed, and "
            "that what it buys from this seller is for resale in the normal course of business. If anything bought "
            "tax-free is used or consumed so that tax applies, the business will pay that tax. Under penalties of "
            "perjury, I swear or affirm that the information on this form is true and correct as to every material "
            "matter. I'm signing it electronically."
        ),
        "notes": "Revised Oct 14, 2022. Florida and some other states also ask for their own certificate; see the form's notes.",
    },
    {
        "code": "SST",
        "name": "Streamlined Sales Tax Certificate of Exemption (SSTGB F0003)",
        "covers_states": SST_STATES,
        "pdf_template_key": "builtin/sst-f0003-2021-12-21.pdf",
        "pdf_file_name": "SST-F0003-Exemption-Certificate.pdf",
        "field_map": _sst_map(),
        "statement_text": (
            "I declare that the information on this certificate is correct and complete to the best of my knowledge "
            "and belief, and that what the business buys from this seller is for resale (reason G). The business is "
            "liable for any tax, interest and penalties if it isn't eligible for this exemption. I'm signing it "
            "electronically."
        ),
        "notes": "Revised Dec 21, 2021. The form says a signature isn't required in electronic form.",
    },
]


def seed(apps, schema_editor):
    Template = apps.get_model("src", "LanyardCertificateTemplate")
    for row in TEMPLATES:
        Template.objects.update_or_create(code=row["code"], version=1, defaults=row)


def unseed(apps, schema_editor):
    Template = apps.get_model("src", "LanyardCertificateTemplate")
    Template.objects.filter(code__in=[row["code"] for row in TEMPLATES], version=1).delete()


class Migration(migrations.Migration):
    dependencies = [
        ("src", "0270_lanyard_certificate_templates"),
    ]

    operations = [migrations.RunPython(seed, unseed)]
