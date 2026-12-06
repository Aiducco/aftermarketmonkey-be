"""Resale certificate rules for Lanyard: pure data and decisions, no database.

States that issue their own resale certificate share that document as is; every other state gets a certificate
Lanyard fills in per supplier (the multistate MTC or Streamlined form for now; a state's own form once its template
is added).
"""

# The state itself issues the shop's resale certificate: Florida's Annual Resale Certificate, Washington's reseller
# permit, Louisiana's and Maine's resale certificates, and a copy of Mississippi's sales tax permit.
STATE_ISSUED_STATES = {
    "FL": "Florida Annual Resale Certificate",
    "WA": "Washington reseller permit",
    "LA": "Louisiana resale certificate",
    "ME": "Maine resale certificate",
    "MS": "Mississippi sales tax permit",
}

# The type of business written on the certificate, from the shop type picked on the location.
BUSINESS_TYPE_BY_LOCATION_TYPE = {
    "shop_bays": "Automotive repair shop",
    "mobile": "Mobile automotive repair",
    "retail": "Automotive parts retailer",
    "online": "Online automotive parts retailer",
}
DEFAULT_BUSINESS_TYPE = "Automotive repair shop"
DEFAULT_ITEMS_DESCRIPTION = "Automotive, truck, off-road and powersports parts and accessories"


def is_state_issued(state: str | None) -> bool:
    return (state or "").upper() in STATE_ISSUED_STATES


def default_business_type(location_type: str | None) -> str:
    return BUSINESS_TYPE_BY_LOCATION_TYPE.get(location_type or "", DEFAULT_BUSINESS_TYPE)
