"""
FedEx Track API client (OAuth client credentials + Track by tracking numbers, batches of up to 30).

Built from FedEx's public Track API documentation as remembered (developer.fedex.com, "Basic Integrated Visibility");
their OpenAPI spec could not be read, and it has not been run against FedEx. See
src/integrations/carrier_tracking/fedex.py for the fields that stay unconfirmed until the sandbox keys exist.

  - Token: POST {base}/oauth/token, form ``grant_type=client_credentials&client_id=..&client_secret=..``. The answer's
    ``access_token`` and ``expires_in`` (seconds, normally 3600) are cached in the Django cache until ``expires_in``
    minus a safety margin. The token is never logged or put in an exception message.
  - Track: POST {base}/track/v1/trackingnumbers, JSON ``{"includeDetailedScans": true, "trackingInfo":
    [{"trackingNumberInfo": {"trackingNumber": ".."}}, ...]}`` (at most 30 entries), ``Authorization: Bearer``,
    ``X-locale: en_US``.
  - ``base_url`` is the host only, from FEDEX_API_BASE_URL: https://apis-sandbox.fedex.com (sandbox) or
    https://apis.fedex.com (production); any other scheme or host is refused (ALLOWED_HOSTS), and redirects are
    never followed (a 3xx is an error).
  - Every Track request, whatever its batch size, first takes a slot from ``carrier:fedex:day`` and
    ``carrier:fedex:minute`` (RateBudgetExhausted when the daily cap is spent; nothing is sent then). A 401 gets one
    token refresh and one more request, charged again. No other retries.
"""
import logging
import typing
import urllib.parse

import requests
from django.conf import settings
from django.core.cache import cache

from src.integrations import rate_limit
from src.integrations.clients.fedex import exceptions

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[FEDEX-TRACK]"

MAX_BATCH = 30
MINUTE_LIMIT = 300  # our own cap (plan: carrier:fedex:minute 300); the daily cap is CARRIER_FEDEX_DAILY_BUDGET
# One second over rate_limit.SOFT_WINDOW_MAX_SECONDS, so the bucket is HARD: a full minute raises RateBudgetExhausted
# (the poller then leaves FedEx for the next run) instead of sleeping inside acquire.
_MINUTE_WINDOW_SECONDS = rate_limit.SOFT_WINDOW_MAX_SECONDS + 1
_TOKEN_MARGIN_SECONDS = 300
_TOKEN_MIN_TTL_SECONDS = 60
_TOKEN_DEFAULT_TTL_SECONDS = 3600
ALLOWED_HOSTS = ("apis-sandbox.fedex.com", "apis.fedex.com")  # the only hosts the credentials may be sent to
_TIMEOUT = (5, 30)  # connect, read seconds


def _checked_base_url(base_url: str) -> str:
    """``https://<allowed host>`` or FedExNotConfiguredError: the client id and secret go to this host, so a setting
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
        raise exceptions.FedExNotConfiguredError(
            "FEDEX_API_BASE_URL must be https on one of: {}.".format(", ".join(ALLOWED_HOSTS))
        )
    return "https://" + parsed.hostname.lower()


def buckets() -> typing.List[rate_limit.Bucket]:
    return [
        rate_limit.Bucket("carrier:fedex:day", "platform", int(settings.CARRIER_FEDEX_DAILY_BUDGET), 86400),
        rate_limit.Bucket("carrier:fedex:minute", "platform", MINUTE_LIMIT, _MINUTE_WINDOW_SECONDS),
    ]


def _retry_after(response: typing.Any) -> typing.Optional[float]:
    try:
        return float(response.headers.get("Retry-After"))
    except (TypeError, ValueError, AttributeError):
        return None


def _error_codes(body: typing.Any) -> typing.Tuple[str, ...]:
    """The ``errors[].code`` words of a FedEx error body (never messages: they can echo request data)."""
    try:
        return tuple(str(e.get("code")) for e in body["errors"] if isinstance(e, dict) and e.get("code"))
    except (KeyError, TypeError, AttributeError):
        return ()


class FedExClient:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        base_url: str,
        session: typing.Optional[typing.Any] = None,
        charge_budget: bool = True,
    ) -> None:
        if not (client_id and client_secret and base_url):
            raise exceptions.FedExNotConfiguredError("FedEx client id, secret and base URL must all be set.")
        self._client_id = client_id
        self._client_secret = client_secret
        self._base = _checked_base_url(base_url)
        self._charge_budget = charge_budget  # False only for the --dry-run command (no Postgres-backed counters)
        self._session = session or requests.Session()
        self._cache_key = "carrier:fedex:token:{}".format(rate_limit.identity_for(client_id + "|" + self._base))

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
        try:
            response = self._session.post(
                self._base + "/oauth/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
                timeout=_TIMEOUT,
                allow_redirects=False,
            )
        except requests.RequestException as e:
            raise exceptions.FedExAPIError("FedEx token request failed: {}".format(type(e).__name__)) from None
        if response.status_code == 429:
            raise exceptions.FedExRateLimitError("FedEx token endpoint rate limited", _retry_after(response))
        if response.status_code in (400, 401, 403):
            raise exceptions.FedExAuthError(
                "FedEx rejected the client credentials (HTTP {})".format(response.status_code)
            )
        if response.status_code != 200:
            raise exceptions.FedExAPIError(
                "FedEx token request returned HTTP {}".format(response.status_code), response.status_code
            )
        try:
            body = response.json()
            token = body["access_token"]
        except (ValueError, KeyError, TypeError):
            raise exceptions.FedExAPIError("FedEx token response had no access_token", response.status_code) from None
        try:
            ttl = int(float(body.get("expires_in"))) - _TOKEN_MARGIN_SECONDS
        except (TypeError, ValueError):
            ttl = _TOKEN_DEFAULT_TTL_SECONDS - _TOKEN_MARGIN_SECONDS
        ttl = max(ttl, _TOKEN_MIN_TTL_SECONDS)
        try:
            cache.set(self._cache_key, token, ttl)
        except Exception:
            pass
        logger.info("{} Fetched a new access token (cached for {}s).".format(_LOG_PREFIX, ttl))
        return token

    def _token(self) -> str:
        cached = self._cached_token()
        if cached:
            return cached
        try:
            return self._fetch_token()
        except exceptions.FedExException as e:
            e.token_stage = True  # no Track call was made
            raise

    def track(self, tracking_numbers: typing.Sequence[str]) -> typing.Dict[str, typing.Any]:
        """ONE Track request for up to 30 numbers; returns the decoded body. Per-number errors (not found) are inside
        the body, see the provider; only whole-request failures raise."""
        numbers = [n.strip() for n in tracking_numbers if n and n.strip()]
        if not numbers:
            raise exceptions.FedExAPIError("no tracking numbers to track")
        if len(numbers) > MAX_BATCH:
            raise exceptions.FedExAPIError("at most {} tracking numbers per request".format(MAX_BATCH))
        payload = {
            "includeDetailedScans": True,
            "trackingInfo": [{"trackingNumberInfo": {"trackingNumber": n}} for n in numbers],
        }
        refreshed = False
        while True:
            token = self._token()
            if self._charge_budget:
                rate_limit.acquire(buckets(), meter_key="carrier:fedex")
            logger.info("{} Track request for {} number(s).".format(_LOG_PREFIX, len(numbers)))
            try:
                response = self._session.post(
                    self._base + "/track/v1/trackingnumbers",
                    json=payload,
                    headers={
                        "Authorization": "Bearer " + token,
                        "Content-Type": "application/json",
                        "X-locale": "en_US",
                        "Accept": "application/json",
                    },
                    timeout=_TIMEOUT,
                    allow_redirects=False,
                )
            except requests.RequestException as e:
                raise exceptions.FedExAPIError("FedEx track request failed: {}".format(type(e).__name__)) from None
            if response.status_code == 401 and not refreshed:
                refreshed = True
                self._drop_token()
                continue
            return self._decode(response)

    @staticmethod
    def _decode(response: typing.Any) -> typing.Dict[str, typing.Any]:
        status = response.status_code
        if status == 429:
            raise exceptions.FedExRateLimitError("FedEx track rate limited", _retry_after(response))
        if status in (401, 403):
            raise exceptions.FedExAuthError("FedEx refused the track call (HTTP {})".format(status))
        try:
            body = response.json()
        except ValueError:
            body = None
        if status != 200:
            raise exceptions.FedExAPIError("FedEx track returned HTTP {}".format(status), status, _error_codes(body))
        if not isinstance(body, dict):
            raise exceptions.FedExAPIError("FedEx track response was not a JSON object", status)
        return body
