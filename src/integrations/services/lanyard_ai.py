"""Reads a shop's resale certificate or sales tax permit for Lanyard with Claude (structured output).

The shop then confirms or corrects what was read; a person checks it after submit. Nothing runs without
settings.LANYARD_ANTHROPIC_API_KEY: `is_configured()` is False and the shop types the fields in itself.
"""

import base64
import logging
from typing import Literal

import anthropic
from django.conf import settings
from pydantic import BaseModel

logger = logging.getLogger(__name__)

MODEL = "claude-haiku-5-5"
_TIMEOUT_SECONDS = 90

Confidence = Literal["high", "medium", "low"]


class ReadField(BaseModel):
    """One field as read; value null when the document does not show it."""

    value: str | None
    confidence: Confidence


class CertificateRead(BaseModel):
    is_certificate: bool
    document_title: ReadField
    issuing_state: ReadField
    purchaser_name: ReadField
    purchaser_address: ReadField
    permit_number: ReadField
    signed_by: ReadField
    signed_on: ReadField
    valid_until: ReadField


_SYSTEM = (
    "You read US resale certificates, sales tax permits and exemption certificates (state forms, the Multistate "
    "Tax Commission certificate and the Streamlined Sales Tax certificate) for an auto parts marketplace. Extract "
    "only what the document shows; never guess or fill in a value from elsewhere. Use null for anything missing, "
    "and set confidence to low when text is blurred, cut off, handwritten and hard to read, or ambiguous. "
    "issuing_state is the two-letter code of the state the certificate is for. Dates are YYYY-MM-DD. "
    "valid_until is the expiry date; null if the document says it does not expire or shows none. "
    "signed_on is the signature date. permit_number is the seller's permit, TPT license or sales tax ID number "
    "of the purchaser. Set is_certificate to false if the file is not a resale or exemption certificate or permit."
)


class LanyardAIError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "LANYARD_ANTHROPIC_API_KEY", ""))


def _content_block(data: bytes, mime: str) -> dict:
    encoded = base64.standard_b64encode(data).decode("ascii")
    if mime == "application/pdf":
        return {"type": "document", "source": {"type": "base64", "media_type": mime, "data": encoded}}
    return {"type": "image", "source": {"type": "base64", "media_type": mime, "data": encoded}}


def read_certificate(data: bytes, mime: str, expected_state: str | None) -> dict:
    """The fields as read, each {value, confidence}, plus is_certificate and the model."""
    if mime not in ("application/pdf", "image/jpeg", "image/png", "image/webp"):
        raise LanyardAIError("We can't read this file type automatically")
    client = anthropic.Anthropic(api_key=settings.LANYARD_ANTHROPIC_API_KEY, timeout=_TIMEOUT_SECONDS)
    hint = "The shop says it is for {}.".format(expected_state) if expected_state else ""
    try:
        response = client.messages.parse(
            model=MODEL,
            max_tokens=4000,
            system=_SYSTEM,
            output_config={"effort": "low"},
            messages=[
                {
                    "role": "user",
                    "content": [
                        _content_block(data, mime),
                        {"type": "text", "text": "Read this certificate. {}".format(hint).strip()},
                    ],
                }
            ],
            output_format=CertificateRead,
        )
    except anthropic.RateLimitError as e:
        logger.warning("Lanyard certificate read rate limited: %s", e)
        raise LanyardAIError("Reading is busy right now") from e
    except anthropic.APIStatusError as e:
        logger.warning("Lanyard certificate read failed (%s): %s", e.status_code, e.message)
        raise LanyardAIError("We couldn't read this file") from e
    except anthropic.APIConnectionError as e:
        logger.warning("Lanyard certificate read could not connect: %s", e)
        raise LanyardAIError("Reading is not available right now") from e

    if response.stop_reason == "refusal" or response.parsed_output is None:
        logger.warning("Lanyard certificate read returned no result (stop_reason=%s)", response.stop_reason)
        raise LanyardAIError("We couldn't read this file")
    result = response.parsed_output
    return {
        "model": MODEL,
        "is_certificate": result.is_certificate,
        "fields": {
            key: getattr(result, key).model_dump()
            for key in (
                "document_title",
                "issuing_state",
                "purchaser_name",
                "purchaser_address",
                "permit_number",
                "signed_by",
                "signed_on",
                "valid_until",
            )
        },
    }
