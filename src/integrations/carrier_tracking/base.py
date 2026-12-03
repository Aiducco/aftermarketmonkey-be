"""
Carrier tracking provider interface (docs/plans/order-tracking.md, "Carrier tracking (Phase 2)"; ADR 0004 decision 5).

A provider answers "where is this box?" for tracking numbers of the carriers it covers. The poller
(src.integrations.services.carrier_tracking) never talks to a carrier directly: it asks ``registry.provider_for(code)``
for a provider and calls ``track(numbers)`` with at most ``max_batch`` numbers. A package stores its provider's ``key``
as a string, so Shippo or EasyPost can be added later without a model change.

Everything here is plain data (no Django, no I/O) except the abstract base class's contract:
  - ``track`` returns one ``TrackingResult`` per number the carrier ANSWERED for, including ``not_found``. A number
    missing from the returned dict means "no answer" (treated as a failure by the poller, never as not found).
  - ``track`` raises when the whole call failed (network, auth, rate limit); the poller keeps the last known data.
  - Times are naive UTC (``USE_TZ`` is False); a scan with no time zone is kept as reported with
    ``time_basis`` "local" (the same documented approximation as distributor events).
  - ``raw`` is a TRIMMED copy of what the carrier said (codes, descriptions, times, city/state of scans). Never tokens,
    credentials, signatures, proof-of-delivery images or street addresses.
"""
import abc
import dataclasses
import datetime
import typing

STATUS_LABEL_CREATED = "label_created"
STATUS_IN_TRANSIT = "in_transit"
STATUS_OUT_FOR_DELIVERY = "out_for_delivery"
STATUS_DELIVERED = "delivered"
STATUS_EXCEPTION = "exception"
STATUS_NOT_FOUND = "not_found"

# Order of a package's life, for choosing the "latest" status and for never moving backwards by a stale scan.
STATUSES = (
    STATUS_LABEL_CREATED,
    STATUS_IN_TRANSIT,
    STATUS_OUT_FOR_DELIVERY,
    STATUS_DELIVERED,
    STATUS_EXCEPTION,
    STATUS_NOT_FOUND,
)


class CarrierNotConfigured(Exception):
    """The carrier's credentials or base URL are not set (empty settings). The poller skips it without a call."""


@dataclasses.dataclass
class TrackingEvent:
    """One scan. ``status`` is one of the STATUS_* words (the scan's own mapped status)."""

    status: str
    occurred_at: typing.Optional[datetime.datetime]  # naive; see time_basis
    time_basis: str = "utc"  # utc | local | date
    description: typing.Optional[str] = None
    location: typing.Optional[str] = None  # "City, ST, CC": never a street address


@dataclasses.dataclass
class TrackingResult:
    tracking_number: str
    status: str  # one of STATUS_*
    status_detail: typing.Optional[str] = None  # the carrier's own description of the latest status
    eta: typing.Optional[datetime.date] = None
    delivered_at: typing.Optional[datetime.datetime] = None  # naive, as reported (see module docstring)
    events: typing.List[TrackingEvent] = dataclasses.field(default_factory=list)  # newest first
    service: typing.Optional[str] = None
    raw: typing.Optional[typing.Dict[str, typing.Any]] = None


class CarrierTrackingProvider(abc.ABC):
    key: str  # stored in OrderPackage.carrier_tracking_provider
    carriers: typing.Tuple[str, ...]  # src.domain.carriers codes this provider tracks
    max_batch: int = 1  # most numbers one track() call may take (one HTTP request)

    @abc.abstractmethod
    def is_configured(self) -> bool:
        """True when credentials and base URL are set. False means the poller skips the carrier without a call."""

    @abc.abstractmethod
    def track(self, numbers: typing.Sequence[str]) -> typing.Dict[str, TrackingResult]:
        """Track up to ``max_batch`` numbers. See the module docstring for the contract."""
