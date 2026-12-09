"""
Transport client for Cobalt Intelligence (https://documentation.cobaltintelligence.com/), the three calls Lanyard uses:

* ``GET /v1/search``        Secretary of State search by business name and state. Answers ``Complete`` with
  ``results``, or after about 20 seconds ``Incomplete`` with a ``retryId`` to poll (polls are free; a completed
  result nobody collects is still billed).
* ``GET /tinVerification``  EIN plus legal name against the IRS: ``TIN Matched``, ``Did Not Match``, ``Complete``
  (neither) or ``Pending`` with a ``retryId`` (a retry is free). 504 when the IRS doesn't answer (not billed).
* ``GET /ofac``             sanctions screening of a name; ``matchCount`` and ``matches``.

Auth is the ``x-api-key`` header. Each call that answers is billed one lookup, so callers keep retry ids and never
loop on new searches. Interpreting the answers is done in src/integrations/services/cobalt.py.
"""

import logging

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

_LOG_PREFIX = "[COBALT-CLIENT]"
_TIMEOUT_SECONDS = 35  # the search waits ~20s and the IRS check up to 28s before they answer

_session = requests.Session()


class CobaltError(Exception):
    """Any answer we can't use: transport error, an HTTP error, or a body that isn't JSON."""

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


def is_configured() -> bool:
    return bool(getattr(settings, "COBALT_API_KEY", ""))


class CobaltClient:
    def __init__(self, api_key: str | None = None, base_url: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else settings.COBALT_API_KEY
        if not self.api_key:
            raise ValueError("Missing COBALT_API_KEY.")
        self.base_url = (base_url if base_url is not None else settings.COBALT_BASE_URL).rstrip("/")

    def _get(self, path: str, params: dict, ok_statuses: tuple[int, ...] = (200,)) -> dict:
        try:
            response = _session.get(
                "{}{}".format(self.base_url, path),
                params=params,
                headers={"x-api-key": self.api_key, "Accept": "application/json"},
                timeout=_TIMEOUT_SECONDS,
            )
        except requests.RequestException as e:
            logger.warning("%s %s failed: %s", _LOG_PREFIX, path, e)
            raise CobaltError("Cobalt is not reachable right now") from e
        try:
            body = response.json()
        except ValueError:
            body = None
        if response.status_code not in ok_statuses or not isinstance(body, dict):
            message = (body or {}).get("message") if isinstance(body, dict) else None
            logger.warning("%s %s answered %s: %s", _LOG_PREFIX, path, response.status_code, message)
            raise CobaltError(message or "Cobalt answered {}".format(response.status_code), response.status_code)
        return body

    def search(self, name: str, state: str) -> dict:
        """{status: Complete | Incomplete | Failed, results, possibleAlternatives, retryId?, verificationId}."""
        return self._get("/v1/search", {"searchQuery": name, "state": state}, ok_statuses=(200, 202))

    def search_retry(self, retry_id: str) -> dict:
        return self._get("/v1/search", {"retryId": retry_id}, ok_statuses=(200, 202))

    def tin(self, tin: str, business_name: str) -> dict:
        """{name, tin, status: TIN Matched | Did Not Match | Complete | Pending, irsCode, irsReason, retryId?}."""
        return self._get("/tinVerification", {"tin": tin, "businessName": business_name})

    def tin_retry(self, retry_id: str) -> dict:
        return self._get("/tinVerification", {"retryId": retry_id})

    def ofac(self, name: str, search_type: str = "organization") -> dict:
        """{name, matchCount, matches: [{score, sanction: {name, source, type, programs, ...}}]}. search_type:
        organization, or individual for a person (Lanyard People; not yet confirmed against a live answer)."""
        return self._get("/ofac", {"searchQuery": name, "searchType": search_type, "score": 95})
