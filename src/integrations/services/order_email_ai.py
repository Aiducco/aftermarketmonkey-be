"""Order emails Part 2: Claude reads a shop's supplier emails (structured output).

Two calls:
- ``shortlist``: headers only (sender and subject), in batches, with Haiku: which emails from senders we don't know yet
  are a parts supplier's order email worth reading in full.
- ``read_email``: one email (body plus up to 2 PDF attachments sent as documents, so a PDF's layout is kept) with Sonnet:
  the order events it reports, one per order, with the supplier's numbers, lines, amounts and tracking numbers.

Nothing runs without settings.ORDER_EMAIL_ANTHROPIC_API_KEY (``is_configured()``). Names, addresses, phone numbers and
bank details are never asked for, so they are never stored.
"""

import base64
import concurrent.futures
import io
import logging
import threading
import typing
from typing import Literal

import anthropic
from django.conf import settings
from pydantic import BaseModel

logger = logging.getLogger(__name__)

READ_MODEL = "claude-sonnet-5-5"
SHORTLIST_MODEL = "claude-haiku-5-5"
SHORTLIST_BATCH = 100
_TIMEOUT_SECONDS = 180
_TEXT_MAX_CHARS = 15000
_PDF_MAX_PAGES = 5
# Claude calls in flight across every mailbox this process reads (the cron reads mailboxes in parallel).
_CALL_SLOTS = threading.BoundedSemaphore(int(getattr(settings, "ORDER_EMAIL_AI_CONCURRENCY", 8)))
_SHORTLIST_WORKERS = 3


class OrderEmailAIError(Exception):
    pass


def is_configured() -> bool:
    return bool(settings.ORDER_EMAIL_ANTHROPIC_API_KEY)


def _client() -> anthropic.Anthropic:
    return anthropic.Anthropic(
        api_key=settings.ORDER_EMAIL_ANTHROPIC_API_KEY,
        base_url=settings.ORDER_EMAIL_ANTHROPIC_BASE_URL,
        timeout=_TIMEOUT_SECONDS,
        max_retries=3,
    )


def _call(**kwargs) -> typing.Any:
    try:
        with _CALL_SLOTS:
            response = _client().messages.parse(**kwargs)
    except anthropic.RateLimitError as e:
        logger.warning("Order email read rate limited: %s", e)
        raise OrderEmailAIError("rate limited") from e
    except anthropic.APIStatusError as e:
        logger.warning("Order email read failed (%s): %s", e.status_code, e.message)
        raise OrderEmailAIError("refused") from e
    except anthropic.APIConnectionError as e:
        logger.warning("Order email read could not connect: %s", e)
        raise OrderEmailAIError("unreachable") from e
    if response.stop_reason in ("refusal", "max_tokens") or response.parsed_output is None:
        logger.warning("Order email read returned no result (stop_reason=%s)", response.stop_reason)
        raise OrderEmailAIError("no result")
    return response


# ---------------------------------------------------------------------------------------------------------------------
# Shortlist (headers only)


class _ShortlistRow(BaseModel):
    n: int
    supplier: str | None
    shortlist: bool


class _ShortlistBatch(BaseModel):
    rows: list[_ShortlistRow]


_SHORTLIST_SYSTEM = (
    "You sort an auto parts shop's inbox by the header only (sender, recipient and subject). The shop installs and "
    "sells aftermarket parts, tires and wheels. Shortlist an email only when it is plausibly about the shop BUYING "
    "from a parts distributor, wholesaler or manufacturer: an order confirmation, invoice, shipping or delivery "
    "notice, backorder, cancellation, return or credit, or the shop writing to such a supplier about an order. Not "
    "shortlisted: newsletters and promotions, the shop's own sales (its store, marketplace or customer orders), "
    "statements and payment receipts with no order, banks, software, freight quotes, personal mail. For each row "
    "give supplier (the supplier's company name when it is a parts supplier, else null) and shortlist. When a header "
    "is ambiguous but plausibly a supplier order email, shortlist it."
)


def shortlist(rows: typing.Sequence[typing.Dict[str, str]]) -> typing.Tuple[typing.List[typing.Dict], typing.Dict]:
    """rows: [{from, to, subject}] -> ([{shortlist, supplier}] in the same order, usage). A row the model skips is not
    shortlisted."""
    results: typing.List[typing.Dict] = [{"shortlist": False, "supplier": None} for _ in rows]
    usage = {"input_tokens": 0, "output_tokens": 0}

    def one(start: int) -> typing.Tuple[int, typing.Any]:
        chunk = rows[start : start + SHORTLIST_BATCH]
        lines = "\n".join(
            "{}\t{}\t{}\t{}".format(i, row["from"], row.get("to", ""), row["subject"]) for i, row in enumerate(chunk)
        )
        return start, _call(
            model=SHORTLIST_MODEL,
            max_tokens=16000,
            system=_SHORTLIST_SYSTEM,
            output_config={"effort": "low"},
            messages=[
                {
                    "role": "user",
                    "content": "One row per line: n<TAB>from<TAB>to<TAB>subject. Return every n.\n\n" + lines,
                }
            ],
            output_format=_ShortlistBatch,
        )

    with concurrent.futures.ThreadPoolExecutor(_SHORTLIST_WORKERS) as pool:
        responses = list(pool.map(one, range(0, len(rows), SHORTLIST_BATCH)))
    for start, response in responses:
        chunk = rows[start : start + SHORTLIST_BATCH]
        usage["input_tokens"] += response.usage.input_tokens
        usage["output_tokens"] += response.usage.output_tokens
        for row in response.parsed_output.rows:
            if 0 <= row.n < len(chunk):
                results[start + row.n] = {"shortlist": row.shortlist, "supplier": row.supplier}
    return results, usage


# ---------------------------------------------------------------------------------------------------------------------
# Read one email

EventKind = Literal[
    "quote",
    "placed",
    "confirmed",
    "updated",
    "backordered",
    "open_orders_report",
    "invoiced",
    "shipped",
    "out_for_delivery",
    "delivered",
    "paid",
    "cancelled",
    "returned",
    "credited",
    "other",
]


class _Line(BaseModel):
    part_number: str | None
    description: str | None
    quantity: float | None
    unit_price: str | None


class _Event(BaseModel):
    kind: EventKind
    supplier_order_number: str | None
    shop_po_number: str | None
    replaces_shop_po_number: str | None
    invoice_number: str | None
    event_date: str | None
    amount: str | None
    lines: list[_Line]
    carrier: str | None
    tracking_numbers: list[str]
    eta: str | None
    ships_to: Literal["shop", "end_customer", "unknown"]
    note: str | None


class _Read(BaseModel):
    is_supplier_purchase: bool
    supplier_name: str | None
    shop_account_number: str | None
    events: list[_Event]


_READ_SYSTEM = (
    "You read one email from an auto parts shop's mailbox. The shop buys parts from distributors, wholesalers and "
    "manufacturers (its suppliers). is_supplier_purchase: true only if the email is about the shop BUYING from a "
    "parts supplier; false for the shop's own sales, personal purchases, payment processors, banks and marketing "
    "(then no events). supplier_name: the supplier's company name.\n"
    "Numbers, copied exactly as shown and never invented, each in its own field:\n"
    "- supplier_order_number: the supplier's order, sales order or confirmation number for THIS order.\n"
    "- shop_po_number: the shop's purchase order (PO) number, often labelled PO, Customer PO or Your reference.\n"
    "- replaces_shop_po_number: only when the email says an earlier PO number was wrong and gives the right one: the "
    "wrong one here, the right one in shop_po_number.\n"
    "- invoice_number: the invoice number, if the email is or carries an invoice.\n"
    "- shop_account_number: the shop's customer or account number with the supplier (Customer #, Account #, Ship-to "
    "#, Sold-to #). It is the same on every order, so it never goes in an order field.\n"
    "Return ONE event per order the email covers. An invoice, statement, shipment or report that lists several "
    "orders gives one event per order, each with that order's own numbers and amount. A daily or weekly list of open "
    "or backordered orders is open_orders_report for each order listed.\n"
    "kind: what happened to that order (quote, placed, confirmed, updated, backordered, open_orders_report, invoiced, "
    "shipped, out_for_delivery, delivered, paid, cancelled, returned, credited, other). A quote is not an order. "
    "event_date: the date it happened, YYYY-MM-DD; a supplier outside the US may write day/month, so read dates by the "
    "supplier's country and the email's own date. amount: that order's total for this event as shown (a credit's "
    "amount for credited). lines: the lines shown for that order (part number, short description, quantity, unit "
    "price). carrier and tracking_numbers: as shown. eta: the expected delivery date, YYYY-MM-DD. ships_to: shop, "
    "end_customer (drop-ship to the shop's customer) or unknown. note: one short line only for something the fields "
    "miss (partial shipment, item changed, amount changed).\n"
    "The shop's own mailbox address is given. When the shop wrote the email (to a supplier), report the order numbers "
    "it names and any PO correction, with kind placed only if the shop places a new order in it, else other; a request "
    "to cancel is not a cancellation.\n"
    "Ignore pages that are only payment or wire instructions, terms, or marketing. Never copy names, addresses, phone "
    "numbers, emails or bank details of anyone."
)


def _first_pages(data: bytes) -> bytes:
    """The PDF cut to its first pages (most order PDFs have 1-2). Unreadable PDFs are sent as they are."""
    try:
        from pypdf import PdfReader, PdfWriter

        reader = PdfReader(io.BytesIO(data))
        if len(reader.pages) <= _PDF_MAX_PAGES:
            return data
        writer = PdfWriter()
        for page in reader.pages[:_PDF_MAX_PAGES]:
            writer.add_page(page)
        out = io.BytesIO()
        writer.write(out)
        return out.getvalue()
    except Exception:
        return data


def read_email(
    mailbox: str,
    sender: str,
    recipients: str,
    subject: str,
    sent_on: str,
    text: str,
    pdfs: typing.Sequence[bytes],
) -> typing.Tuple[typing.Dict, typing.Dict]:
    """(read, usage): read is {is_supplier_purchase, supplier_name, shop_account_number, events: [...]}."""
    content: typing.List[typing.Dict] = []
    for data in pdfs:
        content.append(
            {
                "type": "document",
                "source": {
                    "type": "base64",
                    "media_type": "application/pdf",
                    "data": base64.standard_b64encode(_first_pages(data)).decode("ascii"),
                },
            }
        )
    content.append(
        {
            "type": "text",
            "text": "Shop mailbox: {}\nFrom: {}\nTo: {}\nSubject: {}\nDate: {}\n\n{}".format(
                mailbox, sender, recipients, subject, sent_on, text[:_TEXT_MAX_CHARS]
            ),
        }
    )
    response = _call(
        model=READ_MODEL,
        max_tokens=16000,
        system=_READ_SYSTEM,
        output_config={"effort": "low"},
        messages=[{"role": "user", "content": content}],
        output_format=_Read,
    )
    usage = {"input_tokens": response.usage.input_tokens, "output_tokens": response.usage.output_tokens}
    return response.parsed_output.model_dump(), usage
