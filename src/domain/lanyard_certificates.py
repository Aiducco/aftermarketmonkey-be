"""Resale certificate rules for Lanyard: pure data and decisions, no database.

States that issue their own resale certificate share that document as is; every other state gets a certificate
Lanyard fills in per supplier (the multistate MTC or Streamlined form for now; a state's own form once its template
is added).
"""

import calendar
import dataclasses
import datetime
import typing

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


# ---------------------------------------------------------------------------------------------------------------------
# Forms and validity
# ---------------------------------------------------------------------------------------------------------------------

FORM_MTC = "MTC"
FORM_SST = "SST"

# The states each multistate form lists as accepting it, read from the forms themselves: the MTC Uniform Sales & Use
# Tax Resale Certificate (revised Oct 14, 2022; AK means the ARSSTC) and the Streamlined Certificate of Exemption
# (SSTGB F0003, revised Dec 21, 2021). The live list per template is LanyardCertificateTemplate.covers_states; these
# seed it.
MTC_STATES = (
    "AK", "AL", "AR", "AZ", "CA", "CO", "CT", "FL", "GA", "HI", "ID", "IL", "IA", "KS", "KY", "ME", "MD", "MI", "MN",
    "MO", "NE", "NV", "NJ", "NM", "NC", "ND", "OH", "OK", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "WA", "WI",
)  # fmt: skip
SST_STATES = (
    "AR", "GA", "IA", "IN", "KS", "KY", "MI", "MN", "NC", "ND", "NE", "NJ", "NV", "OH", "OK", "RI", "SD", "TN", "UT",
    "VT", "WA", "WI", "WV", "WY",
)  # fmt: skip

# How long a resale certificate is good for, by state, where the state sets a limit. Florida's annual certificate runs
# to Dec 31; the rest count from the day it is signed. Other states: until revoked.
VALIDITY_BY_STATE = {
    "FL": {"until": "dec31"},
    "AZ": {"months": 12},
    "IL": {"months": 36},
    "IA": {"months": 36},
    "MO": {"months": 60},
}


def _add_months(day: datetime.date, months: int) -> datetime.date:
    month_index = day.month - 1 + months
    year, month = day.year + month_index // 12, month_index % 12 + 1
    last_day = calendar.monthrange(year, month)[1]
    return datetime.date(year, month, min(day.day, last_day))


def _until(rule: dict | None, signed_on: datetime.date) -> datetime.date | None:
    if not rule:
        return None
    if rule.get("until") == "dec31":
        return datetime.date(signed_on.year, 12, 31)
    months = rule.get("months")
    if isinstance(months, int) and months > 0:
        return _add_months(signed_on, months) - datetime.timedelta(days=1)
    return None


def valid_until(
    states: typing.Iterable[str], signed_on: datetime.date, template_rule: dict | None = None
) -> datetime.date | None:
    """The last day a certificate signed on `signed_on` is good for: the template's own rule if it sets one, else the
    shortest limit among its states, else None (good until revoked)."""
    own = _until(template_rule, signed_on)
    if own is not None:
        return own
    dates = [d for d in (_until(VALIDITY_BY_STATE.get(s.upper()), signed_on) for s in states) if d is not None]
    return min(dates) if dates else None


# ---------------------------------------------------------------------------------------------------------------------
# Which certificates a supplier gets
# ---------------------------------------------------------------------------------------------------------------------

PERMIT_VALIDATED = "validated"
PERMIT_CHECKING = "checking"
PERMIT_MISSING = "missing"

MISSING_NO_PERMIT = "no_permit"  # no location in the state, or no permit number yet
MISSING_CHECKING = "checking"  # a permit is in, our check isn't done
MISSING_STATE_COPY = "no_state_copy"  # the state issues its own certificate and the shop hasn't uploaded it
MISSING_NO_FORM = "no_form"  # no form we can fill covers this state yet

KIND_FORM = "form"
KIND_STATE_ISSUED = "state_issued"


@dataclasses.dataclass(frozen=True)
class FormOption:
    """A fillable form: its code and the states it covers. Multistate forms cover several; a state's own form, one."""

    code: str
    states: frozenset[str]

    @property
    def multistate(self) -> bool:
        return len(self.states) > 1


@dataclasses.dataclass
class PlannedCertificate:
    kind: str
    states: list[str]
    form: str | None = None


@dataclasses.dataclass
class CertificatePlan:
    certificates: list[PlannedCertificate]
    missing: list[dict]


def _form_for_one(state: str, forms: list[FormOption]) -> FormOption | None:
    """The form for a certificate made out for one state: the state's own form, else SST, else MTC."""
    own = [f for f in forms if not f.multistate and state in f.states]
    if own:
        return own[0]
    for code in (FORM_SST, FORM_MTC):
        for form in forms:
            if form.code == code and state in form.states:
                return form
    return None


def plan_certificates(
    needed_states: typing.Iterable[str],
    permits: dict[str, str],
    state_copies: typing.Iterable[str],
    forms: typing.Iterable[FormOption],
    accepts_multistate: bool = True,
) -> CertificatePlan:
    """The certificates to make for one supplier.

    needed_states: the states the supplier wants a certificate for. permits: state -> PERMIT_* for the shop's
    permits. state_copies: states whose state-issued certificate the shop has uploaded. forms: the active fillable
    forms. A state-issued state gets its uploaded copy. The rest, when the supplier takes multistate forms: one SST if
    every state is an SST member, else one MTC if every state takes the MTC, else SST for the SST states and MTC for
    what's left, and a state's own form for anything neither covers. When it doesn't: one certificate per state.
    States without a validated permit are listed as missing, never on a certificate."""
    forms = list(forms)
    copies = {s.upper() for s in state_copies}
    certificates: list[PlannedCertificate] = []
    missing: list[dict] = []
    fillable: list[str] = []
    for state in dict.fromkeys(s.upper() for s in needed_states):
        status = permits.get(state, PERMIT_MISSING)
        if status != PERMIT_VALIDATED:
            missing.append(
                {"state": state, "reason": MISSING_CHECKING if status == PERMIT_CHECKING else MISSING_NO_PERMIT}
            )
        elif is_state_issued(state):
            if state in copies:
                certificates.append(PlannedCertificate(kind=KIND_STATE_ISSUED, states=[state]))
            else:
                missing.append({"state": state, "reason": MISSING_STATE_COPY})
        else:
            fillable.append(state)

    def single(state: str) -> None:
        form = _form_for_one(state, forms)
        if form is None:
            missing.append({"state": state, "reason": MISSING_NO_FORM})
        else:
            certificates.append(PlannedCertificate(kind=KIND_FORM, states=[state], form=form.code))

    if not accepts_multistate or len(fillable) < 2:
        for state in fillable:
            single(state)
        return CertificatePlan(certificates=certificates, missing=missing)

    by_code = {f.code: f for f in forms if f.multistate}
    for code in (FORM_SST, FORM_MTC):
        form = by_code.get(code)
        if form and all(s in form.states for s in fillable):
            certificates.append(PlannedCertificate(kind=KIND_FORM, states=fillable, form=code))
            return CertificatePlan(certificates=certificates, missing=missing)
    left = list(fillable)
    for code in (FORM_SST, FORM_MTC):
        form = by_code.get(code)
        if not form:
            continue
        covered = [s for s in left if s in form.states]
        if covered:
            certificates.append(PlannedCertificate(kind=KIND_FORM, states=covered, form=code))
            left = [s for s in left if s not in covered]
    for state in left:
        single(state)
    return CertificatePlan(certificates=certificates, missing=missing)


# ---------------------------------------------------------------------------------------------------------------------
# What goes on a form
# ---------------------------------------------------------------------------------------------------------------------


@dataclasses.dataclass
class Party:
    name: str
    street: str = ""
    city: str = ""
    state: str = ""
    zip: str = ""
    country: str = "USA"

    @property
    def city_line(self) -> str:
        return " ".join(p for p in (", ".join(p for p in (self.city, self.state) if p), self.zip) if p)

    @property
    def one_line(self) -> str:
        return ", ".join(p for p in (self.street, self.city_line) if p)


def _split_line(text: str, width: int) -> tuple[str, str]:
    """The text split at a word boundary so the first part fits `width` characters (the form's short first line)."""
    if len(text) <= width:
        return text, ""
    cut = text.rfind(" ", 0, width + 1)
    cut = cut if cut > 0 else width
    return text[:cut].rstrip(), text[cut:].strip()


SAMPLE_SIGNER = ("Jordan Sample", "Owner")


def certificate_values(
    seller: Party,
    buyer: Party,
    permits: dict[str, str],
    business_type: str,
    items_description: str,
    signer_name: str = "",
    signer_title: str = "",
    signed_on: datetime.date | None = None,
    certificate_ref: str = "",
    reason_code: str = "G",
) -> dict[str, str]:
    """The value keys a template's field_map can use, for one certificate. permits: state -> permit number, for the
    states this certificate covers only. `signature` stays empty until it is signed."""
    first, rest = _split_line(items_description, 40)
    values = {
        "seller.name": seller.name,
        "seller.address": seller.one_line,
        "seller.street": seller.street,
        "seller.city": seller.city,
        "seller.state": seller.state,
        "seller.zip": seller.zip,
        "seller.country": seller.country,
        "buyer.name": buyer.name,
        "buyer.address": buyer.one_line,
        "buyer.street": buyer.street,
        "buyer.city": buyer.city,
        "buyer.city_line": buyer.city_line,
        "buyer.state": buyer.state,
        "buyer.zip": buyer.zip,
        "buyer.country": buyer.country,
        "business_type": business_type,
        "items_description": items_description,
        "items_description.1": first,
        "items_description.2": rest,
        "signer.name": signer_name,
        "signer.title": signer_title,
        "signed_on": signed_on.strftime("%m/%d/%Y") if signed_on else "",
        "signature": "/s/ {} (signed electronically)".format(signer_name) if signed_on and signer_name else "",
        "certificate.ref": certificate_ref,
    }
    for state, number in permits.items():
        state = state.upper()
        values["permit." + state] = number
        values["state." + state] = state
        values["reason." + state] = reason_code
    return values


def signature_footer(signer_name: str, signer_title: str, signed_on: datetime.date, certificate_ref: str) -> str:
    return "Signed electronically in AftermarketScout Lanyard by {}, {}, on {}. Certificate {}.".format(
        signer_name, signer_title, "{:%B} {}, {}".format(signed_on, signed_on.day, signed_on.year), certificate_ref
    )


# The value keys a field_map can use, for the admin templates screen. "XX" is a state code.
VALUE_KEYS = [
    ("seller.name", "Supplier's name"),
    ("seller.address", "Supplier's address, one line"),
    ("seller.street / .city / .state / .zip / .country", "Supplier's address, by part"),
    ("buyer.name", "Shop's legal name"),
    ("buyer.address", "Shop's address, one line"),
    ("buyer.street / .city / .state / .zip / .country / .city_line", "Shop's address, by part"),
    ("business_type", "Type of business"),
    ("items_description", "What the shop buys for resale (.1 and .2 split it over two lines)"),
    ("permit.XX", "The shop's permit number in state XX, when XX is on the certificate"),
    ("state.XX", "XX, when XX is on the certificate"),
    ("reason.XX", "The exemption reason letter (G, resale), when XX is on the certificate"),
    ("signer.name / signer.title", "Who signed"),
    ("signed_on", "Date signed, MM/DD/YYYY"),
    ("signature", '"/s/ Name (signed electronically)", once signed'),
    ("certificate.ref", "The certificate's reference, e.g. LC-000123"),
    ("=value", "A fixed value; for a checkbox, its on-state, e.g. =/On"),
]
