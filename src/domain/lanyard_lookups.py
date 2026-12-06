"""Where a Lanyard reviewer checks a shop by hand: the state's business registry, its sales tax permit lookup and the
sanctions list. Until a state's official page is confirmed and added to the tables below, the link is a web search
for it."""

from urllib.parse import quote_plus

STATE_NAMES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado",
    "CT": "Connecticut", "DE": "Delaware", "DC": "District of Columbia", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas", "KY": "Kentucky",
    "LA": "Louisiana", "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota",
    "MS": "Mississippi", "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire",
    "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York", "NC": "North Carolina", "ND": "North Dakota",
    "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island",
    "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
    "PR": "Puerto Rico",
}  # fmt: skip

# Official pages, added as a reviewer confirms each one: state -> URL.
REGISTRY_SEARCH_PAGES: dict[str, str] = {}
PERMIT_LOOKUP_PAGES: dict[str, str] = {}

OFAC_SEARCH_URL = "https://sanctionssearch.ofac.treas.gov/"


def _search(query: str) -> str:
    return "https://www.google.com/search?q={}".format(quote_plus(query))


def registry_search(state: str | None) -> dict | None:
    """{label, url, official}: where to look up the business's registration in its state."""
    name = STATE_NAMES.get((state or "").upper())
    if not name:
        return None
    url = REGISTRY_SEARCH_PAGES.get(state.upper())
    return {
        "label": "{} business search".format(name),
        "url": url or _search("{} secretary of state business entity search".format(name)),
        "official": bool(url),
    }


def permit_lookup(state: str | None) -> dict | None:
    """{label, url, official}: where to verify a sales tax permit or resale certificate number in that state."""
    name = STATE_NAMES.get((state or "").upper())
    if not name:
        return None
    url = PERMIT_LOOKUP_PAGES.get(state.upper())
    return {
        "label": "{} permit lookup".format(name),
        "url": url or _search("{} verify sales tax permit number".format(name)),
        "official": bool(url),
    }


def sanctions_search() -> dict:
    return {"label": "OFAC sanctions search", "url": OFAC_SEARCH_URL, "official": True}
