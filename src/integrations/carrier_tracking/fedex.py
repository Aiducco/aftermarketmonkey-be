"""
FedEx provider: Track API (client in src/integrations/clients/fedex/) mapped to TrackingResult. Up to 30 numbers per
request (``max_batch``): the poller sends one request for a whole batch.

Built from FedEx's public Track API documentation as remembered, NOT from their spec (not readable here) and not yet
run against FedEx. Every field below is UNCONFIRMED until the sandbox answers; the parser never raises on a missing
field and a number with no usable answer is simply absent from the result (the poller treats that as a failure, never
as not found).

Response shape assumed: ``output.completeTrackResults[]`` each with ``trackingNumber`` and ``trackResults[]``; a
trackResult has ``trackingNumberInfo.trackingNumber``, ``latestStatusDetail`` {``code``, ``derivedCode``,
``statusByLocale``, ``description``}, ``dateAndTimes[]`` {``type``, ``dateTime``}, ``scanEvents[]`` {``date``,
``eventType``, ``eventDescription``, ``derivedStatusCode``, ``derivedStatus``, ``exceptionDescription``,
``scanLocation``} newest first, ``serviceDetail`` {``description``}, and ``error`` {``code``, ``message``}.
Unconfirmed, one by one:
  - ``latestStatusDetail.derivedCode`` values. Mapped as remembered: DL delivered; OD out for delivery; DE and SE
    exception; CA cancelled (exception); IN initiated and OC order created (label created); PU, IT, DP, AR, AF, AO,
    CC, HL and the rest in transit. Unknown codes fall back to words in the description, then to in_transit.
  - ``dateAndTimes[].type`` words: ACTUAL_DELIVERY (delivered time), ESTIMATED_DELIVERY (ETA).
  - Date strings are ISO 8601 WITH an offset ("2026-12-05T20:00:00-06:00"): scan and delivered instants are
    converted to naive UTC (time_basis utc); the ETA keeps the date as reported
    (2026-12-05). One without an offset is kept as reported (local); one with only a date is date.
  - The not-found marker: ``trackResults[0].error.code`` == "TRACKING.TRACKINGNUMBER.NOTFOUND" (any error code
    containing NOTFOUND, or TRACKINGNUMBER with INVALID, or a message saying "not found" / "unable to locate",
    counts). Any other per-number error is a failure, not not_found.
  - Whether ``trackResults`` can hold several entries for one number: the first without an ``error`` is used.
  - Whether the whole-request error shape (``errors[]``) comes with HTTP 4xx (it raises in the client).
"""
import datetime
import typing

from django.conf import settings

from src.domain import carriers
from src.integrations.carrier_tracking import base
from src.integrations.clients.fedex import client as fedex_client
from src.integrations.clients.fedex import exceptions as fedex_exceptions

_MAX_EVENTS = 50
_RAW_SCANS = 10

_CODE_TO_STATUS = {
    "DL": base.STATUS_DELIVERED,
    "OD": base.STATUS_OUT_FOR_DELIVERY,
    "DE": base.STATUS_EXCEPTION,
    "SE": base.STATUS_EXCEPTION,
    "CA": base.STATUS_EXCEPTION,
    "IN": base.STATUS_LABEL_CREATED,
    "OC": base.STATUS_LABEL_CREATED,
}
# A scan's own eventType wins over its derivedStatusCode: FedEx derives "IT" (in transit) for the "On FedEx vehicle
# for delivery" scan, whose eventType is "OD" (seen live 2026-12-09).
_EVENT_TYPE_TO_STATUS = {
    "OD": base.STATUS_OUT_FOR_DELIVERY,
    "DL": base.STATUS_DELIVERED,
    "DE": base.STATUS_EXCEPTION,
}
_TEXT_TO_STATUS = (
    ("out for delivery", base.STATUS_OUT_FOR_DELIVERY),
    ("on fedex vehicle for delivery", base.STATUS_OUT_FOR_DELIVERY),
    ("delivered", base.STATUS_DELIVERED),
    ("exception", base.STATUS_EXCEPTION),
    ("delay", base.STATUS_EXCEPTION),
    ("unable to deliver", base.STATUS_EXCEPTION),
    ("label created", base.STATUS_LABEL_CREATED),
    ("shipment information sent", base.STATUS_LABEL_CREATED),
    ("order created", base.STATUS_LABEL_CREATED),
)


def _text(value: typing.Any) -> typing.Optional[str]:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _map_status(code: typing.Any, description: typing.Any) -> typing.Optional[str]:
    mapped = _CODE_TO_STATUS.get((_text(code) or "").upper())
    if mapped:
        return mapped
    words = (_text(description) or "").lower()
    if not words and not _text(code):
        return None
    for needle, status in _TEXT_TO_STATUS:
        if needle in words:
            return status
    return base.STATUS_IN_TRANSIT


def _parse_dt(value: typing.Any) -> typing.Tuple[typing.Optional[datetime.datetime], str]:
    """(naive datetime, time_basis): UTC when the string has an offset, else as reported (local), else a date."""
    text = _text(value)
    if not text:
        return None, "utc"
    try:
        parsed = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None, "utc"
    if parsed.tzinfo is not None:
        return parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None), "utc"
    if len(text) <= 10 or parsed.time() == datetime.time(0, 0):
        # FedEx sends some scans ("Picked up") as a bare date written as local midnight with no offset.
        return parsed, "date"
    return parsed, "local"


def _reported_date(value: typing.Any) -> typing.Optional[datetime.date]:
    """The calendar date as the carrier wrote it (local to the destination), NOT converted to UTC: an evening
    estimate ("2026-12-05T20:00:00-06:00") is still December 5th."""
    text = _text(value)
    if not text:
        return None
    try:
        return datetime.date.fromisoformat(text[:10])
    except ValueError:
        return None


def _location(scan: typing.Dict) -> typing.Optional[str]:
    place = scan.get("scanLocation") or {}
    parts = [_text(place.get(k)) for k in ("city", "stateOrProvinceCode", "countryCode")]
    return ", ".join(p for p in parts if p) or None


def _is_not_found(error: typing.Any) -> bool:
    if not isinstance(error, dict):
        return False
    code = (_text(error.get("code")) or "").upper()
    message = (_text(error.get("message")) or "").lower()
    squashed = code.replace("_", "").replace(".", "")
    return (
        "NOTFOUND" in squashed
        or ("TRACKINGNUMBER" in squashed and "INVALID" in squashed)  # TRACKING.TRACKINGNUMBER.INVALID
        or "not found" in message
        or "unable to locate" in message
    )


def parse_track_result(number: str, results: typing.Sequence[typing.Dict]) -> typing.Optional[base.TrackingResult]:
    """The ``trackResults`` of one number -> TrackingResult, or None when there is no usable answer (a failure)."""
    usable = [r for r in results if isinstance(r, dict) and not r.get("error")]
    if not usable:
        errors = [r.get("error") for r in results if isinstance(r, dict)]
        if errors and all(_is_not_found(e) for e in errors):
            return base.TrackingResult(tracking_number=number, status=base.STATUS_NOT_FOUND)
        return None
    result = usable[0]

    events: typing.List[base.TrackingEvent] = []
    scans = [s for s in (result.get("scanEvents") or []) if isinstance(s, dict)]
    for scan in scans[:_MAX_EVENTS]:
        status = _EVENT_TYPE_TO_STATUS.get((_text(scan.get("eventType")) or "").upper()) or _map_status(
            scan.get("derivedStatusCode"), scan.get("derivedStatus") or scan.get("eventDescription")
        )
        occurred, basis = _parse_dt(scan.get("date"))
        if status is None or occurred is None:
            continue
        events.append(
            base.TrackingEvent(
                status=status,
                occurred_at=occurred,
                time_basis=basis,
                description=_text(scan.get("eventDescription")) or _text(scan.get("derivedStatus")),
                location=_location(scan),
            )
        )

    latest = result.get("latestStatusDetail") if isinstance(result.get("latestStatusDetail"), dict) else {}
    description = _text(latest.get("statusByLocale")) or _text(latest.get("description"))
    status = _map_status(latest.get("derivedCode") or latest.get("code"), description) if latest else None
    if status is None and events:
        status = events[0].status
    if status is None:
        return None

    times: typing.Dict[str, typing.Tuple[typing.Optional[datetime.datetime], str]] = {}
    reported: typing.Dict[str, typing.Optional[datetime.date]] = {}
    for item in result.get("dateAndTimes") or []:
        if isinstance(item, dict) and _text(item.get("type")):
            times[item["type"].upper()] = _parse_dt(item.get("dateTime"))
            reported[item["type"].upper()] = _reported_date(item.get("dateTime"))
    delivered_at = None
    eta = None
    if status == base.STATUS_DELIVERED:
        delivered_at = times.get("ACTUAL_DELIVERY", (None, ""))[0]
        if delivered_at is None:
            delivered_event = next((e for e in events if e.status == base.STATUS_DELIVERED), None)
            delivered_at = delivered_event.occurred_at if delivered_event else None
    else:
        eta = reported.get("ESTIMATED_DELIVERY")  # the date as reported; UTC conversion is for instants only

    service = _text((result.get("serviceDetail") or {}).get("description"))
    raw = {
        "provider": "fedex",
        "tracking_number": number,
        "status": {k: latest.get(k) for k in ("code", "derivedCode", "statusByLocale", "description")}
        if latest
        else None,
        "dates": [
            {"type": d.get("type"), "dateTime": d.get("dateTime")}
            for d in result.get("dateAndTimes") or []
            if isinstance(d, dict)
        ],
        "service": service,
        "scans": [
            {
                "date": s.get("date"),
                "event_type": s.get("eventType"),
                "description": s.get("eventDescription"),
                "derived_status_code": s.get("derivedStatusCode"),
                "location": _location(s),
            }
            for s in scans[:_RAW_SCANS]
        ],
    }
    return base.TrackingResult(
        tracking_number=number,
        status=status,
        status_detail=description[:255] if description else None,
        eta=eta,
        delivered_at=delivered_at,
        events=events,
        service=service,
        raw=raw,
    )


class FedExTrackingProvider(base.CarrierTrackingProvider):
    key = "fedex"
    carriers = (carriers.FEDEX,)
    max_batch = fedex_client.MAX_BATCH

    def __init__(self, client: typing.Optional[fedex_client.FedExClient] = None, charge_budget: bool = True) -> None:
        self._client = client
        self._charge_budget = charge_budget

    def is_configured(self) -> bool:
        return self._client is not None or bool(
            settings.FEDEX_CLIENT_ID and settings.FEDEX_CLIENT_SECRET and settings.FEDEX_API_BASE_URL
        )

    def _get_client(self) -> fedex_client.FedExClient:
        if self._client is None:
            try:
                self._client = fedex_client.FedExClient(
                    settings.FEDEX_CLIENT_ID,
                    settings.FEDEX_CLIENT_SECRET,
                    settings.FEDEX_API_BASE_URL,
                    charge_budget=self._charge_budget,
                )
            except fedex_exceptions.FedExNotConfiguredError as e:
                raise base.CarrierNotConfigured(str(e)) from None
        return self._client

    def track(self, numbers: typing.Sequence[str]) -> typing.Dict[str, base.TrackingResult]:
        batch = list(dict.fromkeys(n for n in numbers if n))[: self.max_batch]
        body = self._get_client().track(batch)
        wanted = set(batch)
        out: typing.Dict[str, base.TrackingResult] = {}
        complete = ((body.get("output") or {}).get("completeTrackResults")) or []
        for entry in complete:
            if not isinstance(entry, dict):
                continue
            number = _text(entry.get("trackingNumber"))
            if number not in wanted:
                continue
            parsed = parse_track_result(number, entry.get("trackResults") or [])
            if parsed is not None:
                out[number] = parsed
        return out
