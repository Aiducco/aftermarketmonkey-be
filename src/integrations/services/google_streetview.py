"""Google Street View Static API for Lanyard Level 4: is there an image at an address, and the image itself.

Called from our server only, on the Places key (settings.GOOGLE_PLACES_API_KEY with the Street View Static API turned
on). The metadata call is free; the image is billed, so callers fetch it only when the address or photo changed. The
image is kept in Lanyard's private storage and shown to our staff through a signed link, so the key never reaches a
browser.
"""

import logging

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 10
IMAGE_SIZE = "640x400"


class StreetViewError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "GOOGLE_PLACES_API_KEY", ""))


def _get(path: str, params: dict) -> requests.Response:
    url = "{}{}".format(settings.GOOGLE_STREETVIEW_BASE_URL.rstrip("/"), path)
    try:
        response = requests.get(url, params={**params, "key": settings.GOOGLE_PLACES_API_KEY}, timeout=_TIMEOUT_SECONDS)
    except requests.RequestException as e:
        raise StreetViewError("Street View didn't answer: {}".format(e.__class__.__name__))
    if response.status_code != 200:
        raise StreetViewError("Street View answered {}".format(response.status_code))
    return response


def metadata(address: str) -> dict:
    """{available, status, date, lat, lng, pano_id} for the nearest outdoor image to the address."""
    body = _get("/metadata", {"location": address, "source": "outdoor"}).json()
    status = body.get("status")
    if status not in ("OK", "ZERO_RESULTS", "NOT_FOUND"):
        raise StreetViewError("Street View: {}".format(body.get("error_message") or status))
    location = body.get("location") or {}
    return {
        "available": status == "OK",
        "status": status,
        "date": body.get("date"),
        "lat": location.get("lat"),
        "lng": location.get("lng"),
        "pano_id": body.get("pano_id"),
    }


def image(address: str) -> bytes:
    """The JPEG facing the address (Google points the camera at it)."""
    response = _get("", {"location": address, "size": IMAGE_SIZE, "source": "outdoor", "return_error_code": "true"})
    if not response.headers.get("Content-Type", "").startswith("image/"):
        raise StreetViewError("Street View didn't return an image")
    return response.content
