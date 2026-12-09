"""
Shippo tracking (https://docs.goshippo.com/tracking/tracking): one key tracks UPS, FedEx, USPS and OnTrac.

``GET /tracks/<carrier>/<number>`` answers one number per call (``max_batch`` 1), so a provider instance is bound to
one carrier (the registry builds one per carrier code). Shippo bills each tracking number not shipped through it once;
asking about it again is free. Its status words map to ours:

- PRE_TRANSIT -> label_created; TRANSIT -> in_transit, or out_for_delivery for that substatus; DELIVERED -> delivered;
  RETURNED and FAILURE -> exception.
- UNKNOWN with no scans -> not_found (the carrier doesn't know the number yet, or never will); UNKNOWN with scans
  takes the newest scan's status.

``raw`` keeps the status words, the newest description and time, the ETA, the service and the number of scans: never
the from/to addresses Shippo returns.
"""
import datetime
import logging
import typing

import requests
from django.conf import settings

from src.domain import carriers
from src.integrations.carrier_tracking import base

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 20
# carrier code -> Shippo's carrier token
SHIPPO_CARRIERS = {
    carriers.UPS: "ups",
    carriers.FEDEX: "fedex",
    carriers.USPS: "usps",
    carriers.ONTRAC: "ontrac",
}
_STATUS = {
    "PRE_TRANSIT": base.STATUS_LABEL_CREATED,
    "TRANSIT": base.STATUS_IN_TRANSIT,
    "DELIVERED": base.STATUS_DELIVERED,
    "RETURNED": base.STATUS_EXCEPTION,
    "FAILURE": base.STATUS_EXCEPTION,
}


class ShippoError(Exception):
    def __init__(self, message: str, status_code: typing.Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


def _text(value: typing.Any) -> typing.Optional[str]:
    text = str(value).strip() if value is not None else ""
    return text or None


def _substatus(entry: typing.Dict) -> typing.Optional[str]:
    sub = entry.get("substatus")
    if isinstance(sub, dict):
        return _text(sub.get("code"))
    return _text(sub)


def _map(entry: typing.Dict) -> typing.Optional[str]:
    status = _STATUS.get((_text(entry.get("status")) or "").upper())
    if status == base.STATUS_IN_TRANSIT and _substatus(entry) == "out_for_delivery":
        return base.STATUS_OUT_FOR_DELIVERY
    return status


def _time(value: typing.Any) -> typing.Optional[datetime.datetime]:
    text = _text(value)
    if not text:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return parsed


def _location(entry: typing.Dict) -> typing.Optional[str]:
    loc = entry.get("location") or {}
    if not isinstance(loc, dict):
        return None
    parts = [_text(loc.get(k)) for k in ("city", "state", "country")]
    return ", ".join(p for p in parts if p) or None


def parse_track(number: str, body: typing.Dict) -> base.TrackingResult:
    """One Shippo track response -> our result (see the module docstring for the mapping)."""
    current = body.get("tracking_status") or {}
    history = [h for h in (body.get("tracking_history") or []) if isinstance(h, dict)]
    events = []
    for entry in history:
        status = _map(entry)
        if status is None:
            continue
        events.append(
            base.TrackingEvent(
                status=status,
                occurred_at=_time(entry.get("status_date")),
                time_basis="utc",
                description=_text(entry.get("status_details")),
                location=_location(entry),
            )
        )
    events.sort(key=lambda e: e.occurred_at or datetime.datetime.min, reverse=True)
    status = _map(current) if isinstance(current, dict) else None
    if status is None:
        status = events[0].status if events else base.STATUS_NOT_FOUND
    eta = _time(body.get("eta"))
    delivered_at = _time(current.get("status_date")) if status == base.STATUS_DELIVERED else None
    service = body.get("servicelevel") or {}
    return base.TrackingResult(
        tracking_number=number,
        status=status,
        status_detail=_text(current.get("status_details")) if isinstance(current, dict) else None,
        eta=eta.date() if eta and status != base.STATUS_DELIVERED else None,
        delivered_at=delivered_at,
        events=events,
        service=_text(service.get("name")) if isinstance(service, dict) else None,
        raw={
            "status": _text(current.get("status")) if isinstance(current, dict) else None,
            "substatus": _substatus(current) if isinstance(current, dict) else None,
            "status_details": _text(current.get("status_details")) if isinstance(current, dict) else None,
            "status_date": _text(current.get("status_date")) if isinstance(current, dict) else None,
            "eta": _text(body.get("eta")),
            "scans": len(history),
        },
    )


class ShippoTrackingProvider(base.CarrierTrackingProvider):
    key = "shippo"
    max_batch = 1

    def __init__(self, carrier_code: str, charge_budget: bool = True, session: typing.Any = None) -> None:
        if carrier_code not in SHIPPO_CARRIERS:
            raise ValueError("Shippo does not track {}".format(carrier_code))
        self.carrier_code = carrier_code
        self.carriers = (carrier_code,)
        self._session = session or requests

    def is_configured(self) -> bool:
        return bool(settings.SHIPPO_API_TOKEN and settings.SHIPPO_API_BASE_URL)

    def track(self, numbers: typing.Sequence[str]) -> typing.Dict[str, base.TrackingResult]:
        if not self.is_configured():
            raise base.CarrierNotConfigured("SHIPPO_API_TOKEN is not set")
        out: typing.Dict[str, base.TrackingResult] = {}
        for number in list(dict.fromkeys(n for n in numbers if n))[: self.max_batch]:
            url = "{}/tracks/{}/{}".format(
                settings.SHIPPO_API_BASE_URL.rstrip("/"), SHIPPO_CARRIERS[self.carrier_code], number
            )
            try:
                response = self._session.get(
                    url,
                    headers={"Authorization": "ShippoToken " + settings.SHIPPO_API_TOKEN},
                    timeout=_TIMEOUT_SECONDS,
                )
            except requests.RequestException as e:
                raise ShippoError("Shippo could not be reached") from e
            if response.status_code in (400, 404):
                # Shippo's answer about this number (one it can't look up for this carrier, e.g. OnTrac's 1LS
                # numbers): not found, so the poller stops asking after its usual tries. The call itself worked.
                out[number] = base.TrackingResult(
                    tracking_number=number, status=base.STATUS_NOT_FOUND, raw={"http_status": response.status_code}
                )
                continue
            if response.status_code >= 400:
                logger.warning("Shippo track failed (%s) for a %s number", response.status_code, self.carrier_code)
                raise ShippoError("Shippo refused the request", status_code=response.status_code)
            out[number] = parse_track(number, response.json())
        return out
