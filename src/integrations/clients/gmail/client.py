"""Gmail REST client (Lanyard trade history, order emails): OAuth (read-only, offline) and the few calls the sync needs.

Plain REST over requests so the base URLs can point at a local fake (settings.GMAIL_API_BASE_URL,
GOOGLE_OAUTH_TOKEN_URL). Nothing here stores anything: the service keeps the refresh token (encrypted) and the parsed
results, never a message.
"""

import base64
import logging
import threading
import time
import urllib.parse

import requests
from django.conf import settings

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/gmail.readonly", "openid", "email"]
_TIMEOUT_SECONDS = 30
# Gmail answers 403 (rateLimitExceeded / userRateLimitExceeded), 429 or 5xx when a mailbox is read too fast; it
# refused Trident's mailbox under 6 parallel calls. Such answers are retried with backoff (1, 2, 4 ... 60 s).
_RETRY_STATUSES = frozenset({403, 429, 500, 502, 503, 504})
_MAX_ATTEMPTS = 7
# A steady pace per mailbox (seconds between calls) instead of full speed then backing off: ~5 calls a second stays
# well inside Gmail's per-user quota (250 units/s; a message get is 5).
_DEFAULT_MIN_INTERVAL_SECONDS = 0.2


class GmailError(Exception):
    """A Gmail or Google OAuth call failed. revoked: the refresh token no longer works (the shop must reconnect)."""

    def __init__(self, message: str, revoked: bool = False, status: int | None = None):
        super().__init__(message)
        self.revoked = revoked
        self.status = status


def is_configured() -> bool:
    return bool(settings.GOOGLE_OAUTH_CLIENT_ID and settings.GOOGLE_OAUTH_CLIENT_SECRET)


def auth_url(state: str, login_hint: str | None = None, redirect_uri: str | None = None) -> str:
    params = {
        "client_id": settings.GOOGLE_OAUTH_CLIENT_ID,
        "redirect_uri": redirect_uri or settings.GOOGLE_OAUTH_REDIRECT_URI,
        "response_type": "code",
        "scope": " ".join(SCOPES),
        "access_type": "offline",
        "prompt": "consent",
        "include_granted_scopes": "true",
        "state": state,
    }
    if login_hint:
        params["login_hint"] = login_hint
    return "{}?{}".format(settings.GOOGLE_OAUTH_AUTH_URL, urllib.parse.urlencode(params))


def _token_request(data: dict) -> dict:
    try:
        response = requests.post(settings.GOOGLE_OAUTH_TOKEN_URL, data=data, timeout=_TIMEOUT_SECONDS)
    except requests.RequestException as e:
        raise GmailError("Google could not be reached") from e
    if response.status_code == 400 and "invalid_grant" in response.text:
        raise GmailError("Google no longer accepts this connection", revoked=True, status=400)
    if response.status_code >= 400:
        logger.warning("Google token request failed (%s)", response.status_code)
        raise GmailError("Google refused the request", status=response.status_code)
    return response.json()


def exchange_code(code: str, redirect_uri: str | None = None) -> dict:
    """{refresh_token, access_token, scope, id_token...} for an authorization code."""
    return _token_request(
        {
            "code": code,
            "client_id": settings.GOOGLE_OAUTH_CLIENT_ID,
            "client_secret": settings.GOOGLE_OAUTH_CLIENT_SECRET,
            "redirect_uri": redirect_uri or settings.GOOGLE_OAUTH_REDIRECT_URI,
            "grant_type": "authorization_code",
        }
    )


def revoke(token: str) -> None:
    """Best effort: tells Google to drop our access."""
    try:
        requests.post(settings.GOOGLE_OAUTH_REVOKE_URL, data={"token": token}, timeout=_TIMEOUT_SECONDS)
    except requests.RequestException:
        logger.warning("Google token revoke could not be sent")


class GmailClient:
    """One mailbox ('me'), from a refresh token. Gets a fresh access token on first use."""

    def __init__(self, refresh_token: str):
        self._refresh_token = refresh_token
        self._access_token: str | None = None
        # One Gmail call at a time per mailbox, even when callers use threads (the AI reads stay parallel).
        self._lock = threading.Lock()
        self._last_call = 0.0
        self._min_interval = float(getattr(settings, "GMAIL_MIN_INTERVAL_SECONDS", _DEFAULT_MIN_INTERVAL_SECONDS))

    def _token(self) -> str:
        if self._access_token is None:
            result = _token_request(
                {
                    "refresh_token": self._refresh_token,
                    "client_id": settings.GOOGLE_OAUTH_CLIENT_ID,
                    "client_secret": settings.GOOGLE_OAUTH_CLIENT_SECRET,
                    "grant_type": "refresh_token",
                }
            )
            self._access_token = result["access_token"]
        return self._access_token

    def _get(self, path: str, params: dict | None = None) -> dict:
        url = "{}/users/me/{}".format(settings.GMAIL_API_BASE_URL.rstrip("/"), path)
        with self._lock:
            for attempt in range(_MAX_ATTEMPTS):
                wait = self._last_call + self._min_interval - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                self._last_call = time.monotonic()
                try:
                    response = requests.get(
                        url,
                        params=params,
                        headers={"Authorization": "Bearer " + self._token()},
                        timeout=_TIMEOUT_SECONDS,
                    )
                except requests.RequestException as e:
                    raise GmailError("Gmail could not be reached") from e
                if response.status_code not in _RETRY_STATUSES or attempt == _MAX_ATTEMPTS - 1:
                    break
                logger.info("Gmail GET %s answered %s; retrying", path, response.status_code)
                time.sleep(min(2**attempt, 60))
        if response.status_code == 401:
            raise GmailError("Gmail no longer accepts this connection", revoked=True, status=401)
        if response.status_code == 404:
            raise GmailError("Not found", status=404)
        if response.status_code >= 400:
            logger.warning("Gmail GET %s failed (%s)", path, response.status_code)
            raise GmailError("Gmail refused the request", status=response.status_code)
        return response.json()

    def profile(self) -> dict:
        """{emailAddress, historyId, ...}"""
        return self._get("profile")

    def list_message_ids(self, query: str, limit: int = 2000) -> list[str]:
        """Message ids matching a Gmail search query, newest first, up to limit."""
        ids: list[str] = []
        page_token = None
        while len(ids) < limit:
            params = {"q": query, "maxResults": min(500, limit - len(ids))}
            if page_token:
                params["pageToken"] = page_token
            result = self._get("messages", params)
            ids.extend(item["id"] for item in result.get("messages", []))
            page_token = result.get("nextPageToken")
            if not page_token:
                break
        return ids

    def added_message_ids(self, start_history_id: str) -> tuple[list[str], str]:
        """Messages added since a history id, and the newest history id. Raises GmailError(status=404) when the
        history id is too old (the caller falls back to a dated search)."""
        ids: list[str] = []
        page_token = None
        latest = start_history_id
        while True:
            params = {"startHistoryId": start_history_id, "historyTypes": "messageAdded", "maxResults": 500}
            if page_token:
                params["pageToken"] = page_token
            result = self._get("history", params)
            latest = result.get("historyId", latest)
            for record in result.get("history", []):
                ids.extend(added["message"]["id"] for added in record.get("messagesAdded", []))
            page_token = result.get("nextPageToken")
            if not page_token:
                break
        return list(dict.fromkeys(ids)), latest

    def message(self, message_id: str) -> dict:
        return self._get("messages/{}".format(message_id), {"format": "full"})

    def message_headers(self, message_id: str) -> dict:
        """{id, threadId, internalDate, payload: {headers}} with only From, To, Cc and Subject: no body."""
        return self._get(
            "messages/{}".format(message_id),
            {"format": "metadata", "metadataHeaders": ["From", "To", "Cc", "Subject"]},
        )

    def attachment(self, message_id: str, attachment_id: str) -> bytes:
        result = self._get("messages/{}/attachments/{}".format(message_id, attachment_id))
        return decode_body(result.get("data", ""))


def decode_body(data: str) -> bytes:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)) if data else b""


def header(message: dict, name: str) -> str:
    for item in message.get("payload", {}).get("headers", []):
        if item.get("name", "").lower() == name.lower():
            return item.get("value", "")
    return ""


def parts(payload: dict) -> list[dict]:
    """Every leaf part of a message payload, depth first."""
    children = payload.get("parts") or []
    if not children:
        return [payload]
    leaves: list[dict] = []
    for child in children:
        leaves.extend(parts(child))
    return leaves
