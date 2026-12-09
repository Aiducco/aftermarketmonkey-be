"""
UPS Track API client (OAuth client credentials + Track by inquiry number).

Built from UPS's published OpenAPI specs (github.com/UPS-API/api-documentation: OAuthClientCredentials.yaml and
Tracking.yaml), not yet run against UPS: see src/integrations/carrier_tracking/ups.py for the fields that stay
unconfirmed until the CIE (test) credentials exist.

  - Token: POST {base}/security/v1/oauth/token, HTTP Basic (client id : secret), form ``grant_type=client_credentials``.
    The answer's ``access_token`` and ``expires_in`` (seconds, a string) are cached in the Django cache until
    ``expires_in`` minus a safety margin. The token is never logged or put in an exception message.
  - Track: GET {base}/api/track/v1/details/{inquiryNumber} with ``Authorization: Bearer``, and the required headers
    ``transId`` (unique per request) and ``transactionSrc``.
  - ``base_url`` is the host only, from UPS_API_BASE_URL: https://wwwcie.ups.com (CIE test) or
    https://onlinetools.ups.com (production). Must be https on an allowed host (ALLOWED_HOSTS); a path, a trailing
    slash or ``/api`` is dropped. Redirects are never followed (a 3xx is an error), so the credentials and token
    cannot be sent to another host.
  - Every Track call first takes a slot from ``carrier:ups:day`` and ``carrier:ups:hour`` (rate_limit.acquire raises
    RateBudgetExhausted when one is spent; nothing is sent then). A 401 gets one token refresh and one more call,
    which is charged again. There are no other retries: the poller tries the box again on its next run.
"""
import logging
import typing
import urllib.parse
import uuid

import requests
from django.conf import settings
from django.core.cache import cache

from src.integrations import rate_limit
from src.integrations.clients.ups import exceptions

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[UPS-TRACK]"

HOUR_LIMIT = 200  # our own cap (plan: carrier:ups:hour 200); the daily cap is CARRIER_UPS_DAILY_BUDGET
_TOKEN_MARGIN_SECONDS = 300
_TOKEN_MIN_TTL_SECONDS = 60
_TOKEN_DEFAULT_TTL_SECONDS = 3600  # used only when UPS sends no usable expires_in
ALLOWED_HOSTS = ("wwwcie.ups.com", "onlinetools.ups.com")  # the only hosts the credentials may be sent to
_TIMEOUT = (5, 20)  # connect, read seconds
_TRANSACTION_SRC = "aftermarketscout"
# A 400 counts as "UPS does not know this number" only when its message says so; any other 400 is OUR bad request
# and must never stop a box. Unconfirmed wording until the CIE sandbox (see carrier_tracking/ups.py).
_NOT_FOUND_400_HINTS = ("tracking number", "no tracking information", "not found")


def _checked_base_url(base_url: str) -> str:
    """``https://<allowed host>`` or UPSNotConfiguredError: the client id and secret go to this host, so a setting
    that is not https or names another host (typo, hostile override) must never be used."""
    parsed = urllib.parse.urlparse((base_url or "").strip())
    try:
        port = parsed.port
    except ValueError:
        port = -1
    if (
        parsed.scheme != "https"
        or (parsed.hostname or "").lower() not in ALLOWED_HOSTS
        or parsed.username is not None
        or port not in (None, 443)
    ):
        raise exceptions.UPSNotConfiguredError(
            "UPS_API_BASE_URL must be https on one of: {}.".format(", ".join(ALLOWED_HOSTS))
        )
    return "https://" + parsed.hostname.lower()


def buckets() -> typing.List[rate_limit.Bucket]:
    return [
        rate_limit.Bucket("carrier:ups:day", "platform", int(settings.CARRIER_UPS_DAILY_BUDGET), 86400),
        rate_limit.Bucket("carrier:ups:hour", "platform", HOUR_LIMIT, 3600),
    ]


def _error_messages(body: typing.Any) -> typing.List[str]:
    """The ``response.errors[].message`` texts of an UPS error body (Tracking.yaml ``Response``), else []."""
    try:
        errors = body["response"]["errors"]
        return [str(e.get("message") or "") for e in errors if isinstance(e, dict)]
    except (KeyError, TypeError, AttributeError):
        return []


class UPSClient:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        base_url: str,
        session: typing.Optional[typing.Any] = None,
        charge_budget: bool = True,
    ) -> None:
        if not (client_id and client_secret and base_url):
            raise exceptions.UPSNotConfiguredError("UPS client id, secret and base URL must all be set.")
        base = _checked_base_url(base_url)  # host only: a trailing slash or /api in the setting is dropped
        self._client_id = client_id
        self._client_secret = client_secret
        self._base = base
        self._charge_budget = charge_budget  # False only for the --dry-run command (no Postgres-backed counters)
        self._session = session or requests.Session()
        self._cache_key = "carrier:ups:token:{}".format(rate_limit.identity_for(client_id + "|" + base))

    # -- token ------------------------------------------------------------------------------------------------

    def _cached_token(self) -> typing.Optional[str]:
        try:
            return cache.get(self._cache_key)
        except Exception:
            return None  # cache down: fetch a token (rare call), never fail the check for it

    def _drop_token(self) -> None:
        try:
            cache.delete(self._cache_key)
        except Exception:
            pass

    def _fetch_token(self) -> str:
        url = self._base + "/security/v1/oauth/token"
        try:
            response = self._session.post(
                url,
                data={"grant_type": "client_credentials"},
                auth=(self._client_id, self._client_secret),
                headers={"Accept": "application/json"},
                timeout=_TIMEOUT,
                allow_redirects=False,
            )
        except requests.RequestException as e:
            raise exceptions.UPSAPIError("UPS token request failed: {}".format(type(e).__name__)) from None
        if response.status_code == 429:
            raise exceptions.UPSRateLimitError("UPS token endpoint rate limited", _retry_after(response))
        if response.status_code in (400, 401, 403):
            raise exceptions.UPSAuthError("UPS rejected the client credentials (HTTP {})".format(response.status_code))
        if response.status_code != 200:
            raise exceptions.UPSAPIError(
                "UPS token request returned HTTP {}".format(response.status_code), response.status_code
            )
        try:
            body = response.json()
            token = body["access_token"]
        except (ValueError, KeyError, TypeError):
            raise exceptions.UPSAPIError("UPS token response had no access_token", response.status_code) from None
        try:
            ttl = int(float(body.get("expires_in"))) - _TOKEN_MARGIN_SECONDS
        except (TypeError, ValueError):
            ttl = _TOKEN_DEFAULT_TTL_SECONDS - _TOKEN_MARGIN_SECONDS
        try:
            cache.set(self._cache_key, token, max(ttl, _TOKEN_MIN_TTL_SECONDS))
        except Exception:
            pass
        logger.info(
            "{} Fetched a new access token (cached for {}s).".format(_LOG_PREFIX, max(ttl, _TOKEN_MIN_TTL_SECONDS))
        )
        return token

    def _token(self) -> str:
        cached = self._cached_token()
        if cached:
            return cached
        try:
            return self._fetch_token()
        except exceptions.UPSException as e:
            e.token_stage = True  # no Track call was made
            raise

    # -- track ------------------------------------------------------------------------------------------------

    def track(self, inquiry_number: str) -> typing.Dict[str, typing.Any]:
        """The decoded Track response for one number. Raises UPSTrackingNotFoundError when UPS does not know it."""
        number = (inquiry_number or "").strip()
        if not number:
            raise exceptions.UPSTrackingNotFoundError("empty tracking number")
        url = "{}/api/track/v1/details/{}".format(self._base, urllib.parse.quote(number, safe=""))
        refreshed = False
        while True:
            token = self._token()
            if self._charge_budget:
                rate_limit.acquire(buckets(), meter_key="carrier:ups")
            try:
                response = self._session.get(
                    url,
                    params={
                        "locale": "en_US",
                        "returnSignature": "false",
                        "returnMilestones": "false",
                        "returnPOD": "false",
                    },
                    headers={
                        "Authorization": "Bearer " + token,
                        "transId": uuid.uuid4().hex,
                        "transactionSrc": _TRANSACTION_SRC,
                        "Accept": "application/json",
                    },
                    timeout=_TIMEOUT,
                    allow_redirects=False,
                )
            except requests.RequestException as e:
                raise exceptions.UPSAPIError("UPS track request failed: {}".format(type(e).__name__)) from None
            if response.status_code == 401 and not refreshed:
                refreshed = True
                self._drop_token()
                continue
            return self._decode(response)

    def _decode(self, response: typing.Any) -> typing.Dict[str, typing.Any]:
        status = response.status_code
        try:
            body = response.json()
        except ValueError:
            body = None
        if status == 200:
            if not isinstance(body, dict):
                raise exceptions.UPSAPIError("UPS track response was not a JSON object", status)
            return body
        if status == 404:
            raise exceptions.UPSTrackingNotFoundError("UPS does not know this tracking number")
        if status == 400:
            text = " ".join(_error_messages(body)).lower()
            if any(hint in text for hint in _NOT_FOUND_400_HINTS):
                raise exceptions.UPSTrackingNotFoundError("UPS rejected the tracking number")
            raise exceptions.UPSAPIError("UPS track request was rejected (HTTP 400)", status)
        if status == 429:
            raise exceptions.UPSRateLimitError("UPS track rate limited", _retry_after(response))
        if status in (401, 403):
            raise exceptions.UPSAuthError("UPS refused the track call (HTTP {})".format(status))
        raise exceptions.UPSAPIError("UPS track returned HTTP {}".format(status), status)


def _retry_after(response: typing.Any) -> typing.Optional[float]:
    try:
        return float(response.headers.get("Retry-After"))
    except (TypeError, ValueError, AttributeError):
        return None
