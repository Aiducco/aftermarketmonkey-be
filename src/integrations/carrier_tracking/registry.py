"""Carrier code -> tracking provider. USPS, OnTrac, distributor trucks and unknown carriers have no provider (None):
their boxes link to the carrier's public page and are never polled (AC-15). Providers are built on first use, so
importing this module reads no settings and makes no call."""
import importlib
import typing

from src.domain import carriers
from src.integrations.carrier_tracking import base

# carrier code -> (module, class). A new provider (Shippo, EasyPost) is one line here.
_PROVIDERS: typing.Dict[str, typing.Tuple[str, str]] = {
    carriers.UPS: ("src.integrations.carrier_tracking.ups", "UPSTrackingProvider"),
    carriers.FEDEX: ("src.integrations.carrier_tracking.fedex", "FedExTrackingProvider"),
}
_instances: typing.Dict[str, base.CarrierTrackingProvider] = {}


def provider_for(
    carrier_code: typing.Optional[str], charge_budget: bool = True
) -> typing.Optional[base.CarrierTrackingProvider]:
    """The provider for a carrier code. ``charge_budget=False`` (the --dry-run command) builds a fresh provider whose
    client skips the rate-limit counters, and does not cache it."""
    entry = _PROVIDERS.get(carrier_code or "")
    if entry is None:
        return None
    if not charge_budget:
        module_name, class_name = entry
        return getattr(importlib.import_module(module_name), class_name)(charge_budget=False)
    if entry[1] not in _instances:
        module_name, class_name = entry
        _instances[entry[1]] = getattr(importlib.import_module(module_name), class_name)()
    return _instances[entry[1]]


def tracked_carrier_codes() -> typing.Tuple[str, ...]:
    return tuple(_PROVIDERS)
