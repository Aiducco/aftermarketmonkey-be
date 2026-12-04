class FedExException(Exception):
    """Base for every FedEx client failure. Messages never contain a token or a secret."""

    token_stage = False  # True when it was raised while fetching the OAuth token: no Track call was made


class FedExNotConfiguredError(FedExException):
    """FEDEX_CLIENT_ID, FEDEX_CLIENT_SECRET or FEDEX_API_BASE_URL is empty."""


class FedExAuthError(FedExException):
    """The OAuth token request, or a Track call after one token refresh, was rejected (401/403)."""

    stops_carrier = True  # the poller stops this carrier for the rest of the run


class FedExRateLimitError(FedExException):
    """HTTP 429 from FedEx (or its token endpoint). ``retry_after_seconds`` is the Retry-After header when present."""

    stops_carrier = True

    def __init__(self, message: str, retry_after_seconds=None) -> None:
        FedExException.__init__(self, message)
        self.retry_after_seconds = retry_after_seconds


class FedExAPIError(FedExException):
    """Any other non-2xx answer, a timeout, or a body that is not JSON."""

    def __init__(self, message: str, status_code=None, error_codes=()) -> None:
        FedExException.__init__(self, message)
        self.status_code = status_code
        self.error_codes = tuple(error_codes)  # ``errors[].code`` of the body, e.g. TRACKING.TRACKINGNUMBER.INVALID
