"""Google Places API (New) for Lanyard: business search (Autocomplete) and the listing (Place Details).

Called from our server only, with a session token per search so Autocomplete plus the Details call that ends it are
billed as one session, and with field masks so we pay only for the fields we use. Nothing runs without
settings.GOOGLE_PLACES_API_KEY: `is_configured()` is False and callers fall back to manual entry.
"""

import logging

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 8
_DETAILS_FIELDS = ",".join(
    [
        "id",
        "displayName",
        "formattedAddress",
        "addressComponents",
        "businessStatus",
        "rating",
        "userRatingCount",
        "primaryType",
        "primaryTypeDisplayName",
        "regularOpeningHours",
        "websiteUri",
        "nationalPhoneNumber",
        "googleMapsUri",
    ]
)


class GooglePlacesError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "GOOGLE_PLACES_API_KEY", ""))


def _headers(field_mask: str) -> dict:
    return {
        "X-Goog-Api-Key": settings.GOOGLE_PLACES_API_KEY,
        "X-Goog-FieldMask": field_mask,
        "Content-Type": "application/json",
    }


def autocomplete(query: str, session_token: str) -> list[dict]:
    """Businesses matching `query` in the US: [{place_id, name, secondary}]."""
    body = {
        "input": query,
        "sessionToken": session_token,
        "includedRegionCodes": ["us"],
        "includedPrimaryTypes": ["establishment"],
    }
    try:
        response = requests.post(
            "{}/places:autocomplete".format(settings.GOOGLE_PLACES_BASE_URL),
            json=body,
            headers=_headers(
                "suggestions.placePrediction.placeId,suggestions.placePrediction.structuredFormat,"
                "suggestions.placePrediction.text"
            ),
            timeout=_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Google Places autocomplete failed: %s", e)
        raise GooglePlacesError("Business search is not available right now") from e
    results = []
    for suggestion in response.json().get("suggestions") or []:
        prediction = suggestion.get("placePrediction") or {}
        structured = prediction.get("structuredFormat") or {}
        results.append(
            {
                "place_id": prediction.get("placeId"),
                "name": (structured.get("mainText") or {}).get("text") or (prediction.get("text") or {}).get("text"),
                "secondary": (structured.get("secondaryText") or {}).get("text") or "",
            }
        )
    return [result for result in results if result["place_id"]]


def _component(components: list[dict], kind: str, short: bool = False) -> str:
    for component in components:
        if kind in (component.get("types") or []):
            return component.get("shortText" if short else "longText") or ""
    return ""


def _address_parts(components: list[dict]) -> dict:
    street = " ".join(
        part for part in [_component(components, "street_number"), _component(components, "route")] if part
    )
    return {
        "address1": street,
        "address2": _component(components, "subpremise"),
        "city": _component(components, "locality") or _component(components, "sublocality"),
        "state": _component(components, "administrative_area_level_1", short=True),
        "postal_code": _component(components, "postal_code"),
        "country": _component(components, "country", short=True) or "US",
    }


_MINUTES_PER_WEEK = 7 * 24 * 60


def _minute_of_week(point: dict) -> int:
    return (point.get("day") or 0) * 24 * 60 + (point.get("hour") or 0) * 60 + (point.get("minute") or 0)


def _hours(raw: dict | None) -> dict | None:
    """The listing's regular hours: Google's lines per weekday, the open periods, and the hours open in a week. A
    period with no close is open around the clock."""
    if not raw or not raw.get("periods"):
        return None
    periods, minutes = [], 0
    for period in raw["periods"]:
        start, end = period.get("open") or {}, period.get("close")
        if end is None:
            minutes = _MINUTES_PER_WEEK
            periods.append({"open": start, "close": None})
            continue
        length = _minute_of_week(end) - _minute_of_week(start)
        minutes += length if length > 0 else length + _MINUTES_PER_WEEK
        periods.append({"open": start, "close": end})
    return {
        "weekday_descriptions": raw.get("weekdayDescriptions") or [],
        "periods": periods,
        "hours_per_week": round(min(minutes, _MINUTES_PER_WEEK) / 60, 1),
    }


def details(place_id: str, session_token: str | None = None) -> dict:
    """The listing as we store it on the profile (LanyardProfile.google_place)."""
    params = {"sessionToken": session_token} if session_token else {}
    try:
        response = requests.get(
            "{}/places/{}".format(settings.GOOGLE_PLACES_BASE_URL, place_id),
            params=params,
            headers=_headers(_DETAILS_FIELDS),
            timeout=_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
    except requests.RequestException as e:
        logger.warning("Google Places details failed for %s: %s", place_id, e)
        raise GooglePlacesError("We couldn't load that listing from Google") from e
    data = response.json()
    return {
        "place_id": data.get("id") or place_id,
        "name": (data.get("displayName") or {}).get("text") or "",
        "address": data.get("formattedAddress") or "",
        "address_parts": _address_parts(data.get("addressComponents") or []),
        "business_status": data.get("businessStatus"),
        "rating": data.get("rating"),
        "user_rating_count": data.get("userRatingCount"),
        "primary_type": (data.get("primaryTypeDisplayName") or {}).get("text"),
        "primary_type_code": data.get("primaryType"),
        "hours": _hours(data.get("regularOpeningHours")),
        "website": data.get("websiteUri"),
        "phone": data.get("nationalPhoneNumber"),
        "maps_url": data.get("googleMapsUri"),
    }
