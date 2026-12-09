class UPSException(Exception):
    """Base for every UPS client failure. Messages never contain a token or a secret."""

    token_stage = False  # True when it was raised while fetching the OAuth token: no Track call was made


class UPSNotConfiguredError(UPSException):
    """UPS_CLIENT_ID, UPS_CLIENT_SECRET or UPS_API_BASE_URL is empty."""


class UPSAuthError(UPSException):
    """The OAuth token request, or a Track call after one token refresh, was rejected (401/403)."""

    stops_carrier = True  # the poller stops this carrier for the rest of the run


class UPSRateLimitError(UPSException):
    """HTTP 429 from UPS (or its token endpoint). ``retry_after_seconds`` is the Retry-After header when present."""

    stops_carrier = True

    def __init__(self, message: str, retry_after_seconds=None) -> None:
        UPSException.__init__(self, message)
        self.retry_after_seconds = retry_after_seconds


class UPSTrackingNotFoundError(UPSException):
    """UPS does not know the number (404, or a 400 that says the tracking number is invalid / has no information)."""


class UPSAPIError(UPSException):
    """Any other non-2xx answer, a timeout, or a body that is not JSON."""

    def __init__(self, message: str, status_code=None) -> None:
        UPSException.__init__(self, message)
        self.status_code = status_code
