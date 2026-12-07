"""
CR-2 / CR-11, What you do: facts about the business that aren't checks. Its type (which picks its Level 2 path once
LANYARD_TYPE_LEVELS is on), the segments it serves with their shares, its services, where it sells, and for an online
store or a mixed business whether it keeps stock.

A fact is a row per key and source. Saving a different value marks the old row not current and writes a new one, so
the history stays. Only the shop's own answers are written here; Google and reviewer facts come later (Part 3).

Type, segments and where it sells are needed to submit a new profile. A profile submitted before this shipped gets
"What you do" as a to-do instead, and counts as an installer shop until it answers.
"""

from django.contrib.auth import models as auth_models
from django.db import transaction
from django.utils import timezone

from src import models as src_models
from src.api.services import lanyard

LanyardError = lanyard.LanyardError

KEY_BUSINESS_TYPE = "business_type"
KEY_SEGMENTS = "segments"
KEY_SERVICES = "services"
KEY_SALES_CHANNELS = "sales_channels"
KEY_FULFILLMENT = "fulfillment"

TYPE_INSTALLER = "installer_shop"
TYPE_RETAIL = "retail_store"
TYPE_ONLINE = "online_store"
TYPE_MOBILE = "mobile_installer"
TYPE_MIXED = "mixed"
BUSINESS_TYPES = [TYPE_INSTALLER, TYPE_RETAIL, TYPE_ONLINE, TYPE_MOBILE, TYPE_MIXED]

SEGMENTS = ["auto", "truck_4x4", "powersports", "marine", "rv", "12_volt", "other"]
SERVICES = ["installation", "repair", "fabrication", "tires_wheels", "tuning", "parts_sales", "other"]
SALES_CHANNELS = ["in_person", "own_website", "marketplaces", "social", "phone_orders", "wholesale", "other"]
FULFILLMENT_STOCKS = "stocks_inventory"
FULFILLMENT_DROPSHIP = "dropship_only"
FULFILLMENT_BOTH = "both"
FULFILLMENT = [FULFILLMENT_STOCKS, FULFILLMENT_DROPSHIP, FULFILLMENT_BOTH]

# Facts read from a provider, not given by the shop (levels review Part 3).
KEY_HOURS = "hours"  # per location, from its Google listing
KEY_GOOGLE_TYPE = "google_primary_type"  # per location, from its Google listing
KEY_PHONE_LINE_TYPE = "phone_line_type"  # the business phone, from Twilio Lookup
SOURCE_TWILIO = "twilio"

KEYS = [KEY_BUSINESS_TYPE, KEY_SEGMENTS, KEY_SERVICES, KEY_SALES_CHANNELS, KEY_FULFILLMENT]
# Needed to submit a new profile; an online store also needs a channel and, with a stock answer, fulfillment.
REQUIRED = [KEY_BUSINESS_TYPE, KEY_SEGMENTS, KEY_SALES_CHANNELS]
# Types that sell online and are asked "Do you keep stock?".
SELLS_ONLINE = (TYPE_ONLINE, TYPE_MIXED)

EVENT_FACTS_SAVED = "facts_saved"


def current(profile: src_models.LanyardProfile) -> dict[str, src_models.LanyardFact]:
    """The current business-wide fact of each key; the shop's answer wins over other sources."""
    rows = profile.facts.filter(location__isnull=True, is_current=True).order_by("observed_at", "id")
    found: dict[str, src_models.LanyardFact] = {}
    for row in rows:
        if row.key not in found or row.source == src_models.LanyardFact.SOURCE_SHOP:
            found[row.key] = row
    return found


def payload(profile: src_models.LanyardProfile) -> dict:
    return {
        key: {
            "value": row.value,
            "source": row.source,
            "observed_at": row.observed_at.isoformat() if row.observed_at else None,
        }
        for key, row in current(profile).items()
    }


def business_type(profile: src_models.LanyardProfile) -> str | None:
    """The business type the shop gave, or None when it hasn't answered yet."""
    row = current(profile).get(KEY_BUSINESS_TYPE)
    return row.value if row and row.value in BUSINESS_TYPES else None


def effective_type(profile: src_models.LanyardProfile) -> str:
    """The type the level rules use: the shop's answer, else an installer shop (the path every shop took before)."""
    return business_type(profile) or TYPE_INSTALLER


def missing(profile: src_models.LanyardProfile, facts: dict | None = None) -> list[str]:
    """What's still needed for "What you do" to be done (channels included)."""
    facts = payload(profile) if facts is None else facts
    gaps = [key for key in REQUIRED if not (facts.get(key) or {}).get("value")]
    kind = (facts.get(KEY_BUSINESS_TYPE) or {}).get("value")
    if kind in SELLS_ONLINE and not (facts.get(KEY_FULFILLMENT) or {}).get("value"):
        gaps.append(KEY_FULFILLMENT)
    if kind == TYPE_ONLINE and not profile.channels.exists():
        gaps.append("channels")
    return gaps


def _clean_list(value, allowed: list[str], field: str, label: str) -> list[str]:
    if not isinstance(value, list) or not value:
        raise LanyardError("Pick at least one {}".format(label), lanyard.ERROR_INVALID_FIELD, 400, field=field)
    cleaned = []
    for item in value:
        if item not in allowed:
            raise LanyardError("Pick from the list", lanyard.ERROR_INVALID_FIELD, 400, field=field)
        if item not in cleaned:
            cleaned.append(item)
    return cleaned


def _clean_segments(value) -> list[dict]:
    """Segments with whole-percent shares that add up to 100."""
    if not isinstance(value, list) or not value:
        raise LanyardError("Pick at least one segment", lanyard.ERROR_INVALID_FIELD, 400, field=KEY_SEGMENTS)
    cleaned, seen, total = [], set(), 0
    for item in value:
        segment = (item or {}).get("segment") if isinstance(item, dict) else None
        share = (item or {}).get("share_pct") if isinstance(item, dict) else None
        if segment not in SEGMENTS or segment in seen:
            raise LanyardError("Pick each segment once", lanyard.ERROR_INVALID_FIELD, 400, field=KEY_SEGMENTS)
        if not isinstance(share, int) or isinstance(share, bool) or not 1 <= share <= 100:
            raise LanyardError(
                "Give each segment a share from 1 to 100%", lanyard.ERROR_INVALID_FIELD, 400, field=KEY_SEGMENTS
            )
        seen.add(segment)
        total += share
        cleaned.append({"segment": segment, "share_pct": share})
    if total != 100:
        raise LanyardError(
            "The shares add up to {}%; make them 100%".format(total),
            lanyard.ERROR_INVALID_FIELD,
            400,
            field=KEY_SEGMENTS,
        )
    return sorted(cleaned, key=lambda entry: -entry["share_pct"])


def _clean(data: dict) -> dict:
    cleaned = {}
    if KEY_BUSINESS_TYPE in data:
        if data[KEY_BUSINESS_TYPE] not in BUSINESS_TYPES:
            raise LanyardError(
                "Pick what kind of business this is", lanyard.ERROR_INVALID_FIELD, 400, field="business_type"
            )
        cleaned[KEY_BUSINESS_TYPE] = data[KEY_BUSINESS_TYPE]
    if KEY_SEGMENTS in data:
        cleaned[KEY_SEGMENTS] = _clean_segments(data[KEY_SEGMENTS])
    if KEY_SERVICES in data:
        # Services are optional: an empty list clears them.
        cleaned[KEY_SERVICES] = (
            _clean_list(data[KEY_SERVICES], SERVICES, KEY_SERVICES, "service") if data[KEY_SERVICES] else []
        )
    if KEY_SALES_CHANNELS in data:
        cleaned[KEY_SALES_CHANNELS] = _clean_list(
            data[KEY_SALES_CHANNELS], SALES_CHANNELS, KEY_SALES_CHANNELS, "place you sell"
        )
    if KEY_FULFILLMENT in data:
        if data[KEY_FULFILLMENT] is not None and data[KEY_FULFILLMENT] not in FULFILLMENT:
            raise LanyardError("Pick one", lanyard.ERROR_INVALID_FIELD, 400, field=KEY_FULFILLMENT)
        cleaned[KEY_FULFILLMENT] = data[KEY_FULFILLMENT]
    return cleaned


def write(
    profile: src_models.LanyardProfile,
    key: str,
    value,
    source: str = src_models.LanyardFact.SOURCE_SHOP,
    location: src_models.CompanyLocation | None = None,
    verified_by: auth_models.User | None = None,
) -> bool:
    """Writes a fact when its value is new for this key and source; the old row stays as history. True if written."""
    rows = profile.facts.filter(key=key, source=source, location=location, is_current=True)
    existing = rows.order_by("-observed_at", "-id").first()
    if existing is not None and existing.value == value:
        return False
    rows.update(is_current=False)
    src_models.LanyardFact.objects.create(
        profile=profile,
        location=location,
        key=key,
        value=value,
        source=source,
        observed_at=timezone.now(),
        verified_by=verified_by,
    )
    return True


def write_google(
    profile: src_models.LanyardProfile, location: src_models.CompanyLocation, place: dict | None
) -> list[str]:
    """The listing's hours and Google type as facts of that location. Returns the keys that changed."""
    if not place:
        return []
    changed = []
    if place.get("hours") and write(profile, KEY_HOURS, place["hours"], src_models.LanyardFact.SOURCE_GOOGLE, location):
        changed.append(KEY_HOURS)
    if place.get("primary_type_code"):
        value = {"code": place["primary_type_code"], "label": place.get("primary_type")}
        if write(profile, KEY_GOOGLE_TYPE, value, src_models.LanyardFact.SOURCE_GOOGLE, location):
            changed.append(KEY_GOOGLE_TYPE)
    return changed


def write_phone_line_type(profile: src_models.LanyardProfile, number: str, result: dict | None) -> bool:
    """Twilio's answer for the business phone (line type and carrier) as a fact."""
    if not result or not result.get("valid"):
        return False
    value = {"phone": number, "line_type": result.get("line_type"), "carrier": result.get("carrier")}
    return write(profile, KEY_PHONE_LINE_TYPE, value, SOURCE_TWILIO)


def location_payload(profile: src_models.LanyardProfile, location_id: int) -> dict:
    """A location's current facts, {key: {value, source, observed_at}}."""
    rows = profile.facts.filter(location_id=location_id, is_current=True).order_by("observed_at", "id")
    return {
        row.key: {
            "value": row.value,
            "source": row.source,
            "observed_at": row.observed_at.isoformat() if row.observed_at else None,
        }
        for row in rows
    }


def set_facts(company_id: int, user: auth_models.User, data: dict) -> dict:
    """PATCH lanyard/facts/: the keys given are saved, the rest are left as they are."""
    lanyard.require_editor(user, company_id)
    cleaned = _clean(data)
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        changed = [key for key, value in cleaned.items() if write(profile, key, value)]
        if changed:
            profile.save(update_fields=["updated_at"])
            lanyard.log_event(profile, user, EVENT_FACTS_SAVED, keys=changed)
    return lanyard.profile_payload(profile, user)
