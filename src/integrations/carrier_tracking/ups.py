"""
UPS provider: Track API (client in src/integrations/clients/ups/) mapped to TrackingResult.

Built from UPS's published Tracking.yaml (github.com/UPS-API/api-documentation), not yet run against UPS. CONFIRMED
by that spec: the paths, the headers, ``trackResponse.shipment[].package[]`` with ``currentStatus``/``activity``/
``deliveryDate``/``deliveryTime``/``service``, YYYYMMDD dates, HHMMSS times, ``deliveryDate.type`` SDD/RDD/DEL and
``deliveryTime.type`` DEL, 404 = "Tracking number information not found".

UNCONFIRMED until the CIE sandbox answers (each is handled defensively, never raises):
  - ``status.type`` letters. The spec shows only the example "X". Mapped from UPS's public status-code appendix as
    remembered: M label created, P pickup / I in transit / W warehousing, O out for delivery, D / DD / DO delivered,
    X exception, RS returned to shipper (exception), MV voided label (exception). Anything else falls back to words
    in ``status.description`` / ``simplifiedTextDescription``, then to in_transit.
  - Whether an unknown number answers 404, or 200 with an empty ``package`` and a ``warnings`` entry (code TW0001 as
    remembered), or 400 whose message names the tracking number. All three are treated as not_found; any other 400 is
    a failure (never not_found, so our own bad request cannot stop a box).
  - Activity ``gmtTime`` format: the spec example is "74700" (HMMSS, leading zero dropped) but "HH:MM:SS" is also
    accepted. With gmtDate and gmtTime the scan is utc; with only date/time it is "local" (as reported, no zone); with
    only a date, "date".
  - Whether a delivered package reports ``deliveryDate`` DEL / ``deliveryTime`` DEL, or only a delivered activity.
    The delivered scan's own time is used first, then DEL date + time (local), then the DEL date alone.
  - Whether ``currentStatus`` is always present (the newest activity is used when it is not).
  - How a multi-piece shipment lists packages: the package whose ``trackingNumber`` equals the inquiry is used, else
    the first.
"""
import datetime
import typing

from django.conf import settings

from src.domain import carriers
from src.integrations.carrier_tracking import base
from src.integrations.clients.ups import client as ups_client
from src.integrations.clients.ups import exceptions as ups_exceptions

_MAX_EVENTS = 50
_RAW_ACTIVITIES = 10

_TYPE_TO_STATUS = {
    "M": base.STATUS_LABEL_CREATED,
    "P": base.STATUS_IN_TRANSIT,
    "I": base.STATUS_IN_TRANSIT,
    "W": base.STATUS_IN_TRANSIT,
    "O": base.STATUS_OUT_FOR_DELIVERY,
    "D": base.STATUS_DELIVERED,
    "DD": base.STATUS_DELIVERED,
    "DO": base.STATUS_DELIVERED,
    "X": base.STATUS_EXCEPTION,
    "RS": base.STATUS_EXCEPTION,
    "MV": base.STATUS_EXCEPTION,
}
# (words in the status text, status), checked in this order when the type letter is missing or unknown.
_TEXT_TO_STATUS = (
    ("out for delivery", base.STATUS_OUT_FOR_DELIVERY),
    ("delivered", base.STATUS_DELIVERED),
    ("exception", base.STATUS_EXCEPTION),
    ("unable to deliver", base.STATUS_EXCEPTION),
    ("delay", base.STATUS_EXCEPTION),
    ("returned to sender", base.STATUS_EXCEPTION),
    ("label created", base.STATUS_LABEL_CREATED),
    ("shipper created a label", base.STATUS_LABEL_CREATED),
    ("order processed", base.STATUS_LABEL_CREATED),
    ("billing information received", base.STATUS_LABEL_CREATED),
)


def _text(value: typing.Any) -> typing.Optional[str]:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _map_status(status: typing.Any) -> typing.Optional[str]:
    """One UPS ``Status`` container -> STATUS_*, or None when it is empty."""
    if not isinstance(status, dict):
        return None
    by_type = _TYPE_TO_STATUS.get((_text(status.get("type")) or "").upper())
    if by_type:
        return by_type
    words = " ".join(
        filter(None, (_text(status.get("description")), _text(status.get("simplifiedTextDescription"))))
    ).lower()
    if not words:
        return None
    for needle, mapped in _TEXT_TO_STATUS:
        if needle in words:
            return mapped
    return base.STATUS_IN_TRANSIT


def _parse_date(value: typing.Any) -> typing.Optional[datetime.date]:
    text = _text(value)
    if not text:
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(text[:10] if "-" in text else text[:8], fmt).date()
        except ValueError:
            continue
    return None


def _parse_time(value: typing.Any) -> typing.Optional[datetime.time]:
    text = _text(value)
    if not text:
        return None
    try:
        if ":" in text:
            parts = [int(p) for p in text.split(":")[:3]]
            parts += [0] * (3 - len(parts))
            return datetime.time(*parts)
        digits = text.zfill(6)[:6]
        return datetime.time(int(digits[0:2]), int(digits[2:4]), int(digits[4:6]))
    except ValueError:
        return None


def _scan_time(activity: typing.Dict) -> typing.Tuple[typing.Optional[datetime.datetime], str]:
    """(naive datetime, time_basis) of one activity: GMT when both parts parse, else local date+time, else the date."""
    gmt_date, gmt_time = _parse_date(activity.get("gmtDate")), _parse_time(activity.get("gmtTime"))
    if gmt_date and gmt_time:
        return datetime.datetime.combine(gmt_date, gmt_time), "utc"
    day, clock = _parse_date(activity.get("date")), _parse_time(activity.get("time"))
    if day and clock:
        return datetime.datetime.combine(day, clock), "local"
    if day:
        return datetime.datetime.combine(day, datetime.time(0, 0)), "date"
    return None, "utc"


def _location(activity: typing.Dict) -> typing.Optional[str]:
    address = (activity.get("location") or {}).get("address") or {}
    parts = [_text(address.get(k)) for k in ("city", "stateProvince", "countryCode")]
    return ", ".join(p for p in parts if p) or None


def _pick_package(body: typing.Dict, number: str) -> typing.Optional[typing.Dict]:
    shipments = ((body.get("trackResponse") or {}).get("shipment")) or []
    packages = []
    for shipment in shipments:
        packages.extend(p for p in (shipment.get("package") or []) if isinstance(p, dict))
    for package in packages:
        if _text(package.get("trackingNumber")) == number:
            return package
    return packages[0] if packages else None


def parse_response(number: str, body: typing.Dict) -> base.TrackingResult:
    """UPS Track body -> TrackingResult. Never raises on a missing field (see the module docstring)."""
    package = _pick_package(body, number)
    if package is None:
        return base.TrackingResult(tracking_number=number, status=base.STATUS_NOT_FOUND, status_detail=None)

    activities = [a for a in (package.get("activity") or []) if isinstance(a, dict)]
    events: typing.List[base.TrackingEvent] = []
    for activity in activities[:_MAX_EVENTS]:
        status = _map_status(activity.get("status"))
        occurred, basis = _scan_time(activity)
        if status is None or occurred is None:
            continue
        info = activity.get("status") or {}
        events.append(
            base.TrackingEvent(
                status=status,
                occurred_at=occurred,
                time_basis=basis,
                description=_text(info.get("description")) or _text(info.get("simplifiedTextDescription")),
                location=_location(activity),
            )
        )

    current = package.get("currentStatus")
    status = _map_status(current) or (events[0].status if events else None)
    if status is None:
        return base.TrackingResult(tracking_number=number, status=base.STATUS_NOT_FOUND)
    detail = None
    if isinstance(current, dict):
        detail = _text(current.get("description")) or _text(current.get("simplifiedTextDescription"))
    if detail is None and events:
        detail = events[0].description

    dates = {}
    for item in package.get("deliveryDate") or []:
        if isinstance(item, dict) and _text(item.get("type")):
            dates[item["type"].upper()] = _parse_date(item.get("date"))
    eta = None
    delivered_at = None
    if status == base.STATUS_DELIVERED:
        # The delivered scan's own time first (GMT: the same clock as the events); else the DEL date and time.
        delivered_event = next((e for e in events if e.status == base.STATUS_DELIVERED), None)
        delivered_day = dates.get("DEL")
        delivery_time = package.get("deliveryTime") if isinstance(package.get("deliveryTime"), dict) else {}
        clock = _parse_time(delivery_time.get("endTime")) if _text(delivery_time.get("type")) == "DEL" else None
        if delivered_event is not None and delivered_event.occurred_at is not None:
            delivered_at = delivered_event.occurred_at
        elif delivered_day:
            delivered_at = datetime.datetime.combine(delivered_day, clock or datetime.time(0, 0))
    else:
        eta = dates.get("RDD") or dates.get("SDD")

    service = _text((package.get("service") or {}).get("description"))
    raw = {
        "provider": "ups",
        "tracking_number": number,
        "status": {
            k: current.get(k) for k in ("code", "type", "description", "simplifiedTextDescription", "statusCode")
        }
        if isinstance(current, dict)
        else None,
        "delivery_dates": [
            {"type": d.get("type"), "date": d.get("date")}
            for d in package.get("deliveryDate") or []
            if isinstance(d, dict)
        ],
        "service": service,
        "activity": [
            {
                "date": a.get("date"),
                "time": a.get("time"),
                "gmt_date": a.get("gmtDate"),
                "gmt_time": a.get("gmtTime"),
                "type": (a.get("status") or {}).get("type"),
                "description": (a.get("status") or {}).get("description"),
                "location": _location(a),
            }
            for a in activities[:_RAW_ACTIVITIES]
        ],
    }
    return base.TrackingResult(
        tracking_number=number,
        status=status,
        status_detail=detail[:255] if detail else None,
        eta=eta,
        delivered_at=delivered_at,
        events=events,
        service=service,
        raw=raw,
    )


class UPSTrackingProvider(base.CarrierTrackingProvider):
    key = "ups"
    carriers = (carriers.UPS,)
    max_batch = 1  # UPS Track by inquiry number is one number per request

    def __init__(self, client: typing.Optional[ups_client.UPSClient] = None, charge_budget: bool = True) -> None:
        self._client = client
        self._charge_budget = charge_budget

    def is_configured(self) -> bool:
        return self._client is not None or bool(
            settings.UPS_CLIENT_ID and settings.UPS_CLIENT_SECRET and settings.UPS_API_BASE_URL
        )

    def _get_client(self) -> ups_client.UPSClient:
        if self._client is None:
            try:
                self._client = ups_client.UPSClient(
                    settings.UPS_CLIENT_ID,
                    settings.UPS_CLIENT_SECRET,
                    settings.UPS_API_BASE_URL,
                    charge_budget=self._charge_budget,
                )
            except ups_exceptions.UPSNotConfiguredError as e:
                raise base.CarrierNotConfigured(str(e)) from None
        return self._client

    def track(self, numbers: typing.Sequence[str]) -> typing.Dict[str, base.TrackingResult]:
        results: typing.Dict[str, base.TrackingResult] = {}
        for number in numbers[: self.max_batch]:
            try:
                body = self._get_client().track(number)
            except ups_exceptions.UPSTrackingNotFoundError:
                results[number] = base.TrackingResult(tracking_number=number, status=base.STATUS_NOT_FOUND)
                continue
            results[number] = parse_response(number, body)
        return results
