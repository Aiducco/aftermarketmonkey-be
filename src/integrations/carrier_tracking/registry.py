"""Carrier code -> tracking provider. UPS and FedEx have their own API; with SHIPPO_API_TOKEN set, the carriers in
CARRIER_TRACKING_SHIPPO_CARRIERS (UPS, FedEx, USPS, OnTrac by default) go through Shippo instead. Distributor trucks and
unknown carriers have no provider (None): their boxes link to the carrier's public page and are never polled (AC-15).
Providers are built on first use, so importing this module makes no call."""
import importlib
import typing

from django.conf import settings

from src.domain import carriers
from src.integrations.carrier_tracking import base

# carrier code -> (module, class) of the carrier's own API.
_DIRECT: typing.Dict[str, typing.Tuple[str, str]] = {
    carriers.UPS: ("src.integrations.carrier_tracking.ups", "UPSTrackingProvider"),
    carriers.FEDEX: ("src.integrations.carrier_tracking.fedex", "FedExTrackingProvider"),
}
_SHIPPO = ("src.integrations.carrier_tracking.shippo", "ShippoTrackingProvider")
_instances: typing.Dict[typing.Tuple[str, str], base.CarrierTrackingProvider] = {}


def _shippo_codes() -> typing.Tuple[str, ...]:
    if not settings.SHIPPO_API_TOKEN:
        return ()
    from src.integrations.carrier_tracking import shippo

    return tuple(code for code in settings.CARRIER_TRACKING_SHIPPO_CARRIERS if code in shippo.SHIPPO_CARRIERS)


def _build(carrier_code: str, charge_budget: bool) -> typing.Optional[base.CarrierTrackingProvider]:
    if carrier_code in _shippo_codes():
        module_name, class_name = _SHIPPO
        return getattr(importlib.import_module(module_name), class_name)(carrier_code, charge_budget=charge_budget)
    entry = _DIRECT.get(carrier_code)
    if entry is None:
        return None
    module_name, class_name = entry
    return getattr(importlib.import_module(module_name), class_name)(charge_budget=charge_budget)


def provider_for(
    carrier_code: typing.Optional[str], charge_budget: bool = True
) -> typing.Optional[base.CarrierTrackingProvider]:
    """The provider for a carrier code. ``charge_budget=False`` (the --dry-run command) builds a fresh provider whose
    client skips the rate-limit counters, and does not cache it."""
    code = carrier_code or ""
    if not charge_budget:
        return _build(code, charge_budget=False)
    via = "shippo" if code in _shippo_codes() else "direct"
    if (code, via) not in _instances:
        provider = _build(code, charge_budget=True)
        if provider is None:
            return None
        _instances[(code, via)] = provider
    return _instances[(code, via)]


def tracked_carrier_codes() -> typing.Tuple[str, ...]:
    """Every carrier code some provider tracks (configured or not)."""
    return tuple(dict.fromkeys(tuple(_DIRECT) + _shippo_codes()))
