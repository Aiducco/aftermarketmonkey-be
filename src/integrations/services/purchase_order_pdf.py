"""
Renders a purchase order to PDF for EmailOrderAdapter.submit_order() — see
src/integrations/orders/email_order.py. Pure rendering: takes the same context dict that gets
persisted as PurchaseOrderSubmissionAttempt.request_payload (see purchase_order_jobs._record_attempt),
so regenerating the PDF later (GET /purchase-orders/<id>/pdf/) is just calling this again with
that stored dict — no separate PDF storage needed.
"""
import io
import os
import typing

from django.conf import settings
from django.template.loader import render_to_string
from xhtml2pdf import pisa

# The AftermarketScout landscape logo (rendered from the fe brand kit's logo-landscape.svg at 2x). Added at render time,
# not stored in the persisted context, so re-rendering an old PO picks up the current file path.
LOGO_PATH = os.path.join(settings.BASE_DIR, "templates", "brand", "aftermarketscout-logo@2x.png")


class PurchaseOrderPdfError(Exception):
    """Raised when xhtml2pdf reports one or more errors rendering the PDF."""


def render_purchase_order_pdf(context: typing.Dict) -> bytes:
    logo_path = LOGO_PATH if os.path.isfile(LOGO_PATH) else None
    html = render_to_string("purchase_order_pdf.html", {**context, "logo_path": logo_path})
    buffer = io.BytesIO()
    result = pisa.CreatePDF(src=html, dest=buffer)
    if result.err:
        raise PurchaseOrderPdfError(
            "xhtml2pdf reported {} error(s) rendering the purchase order PDF.".format(result.err)
        )
    return buffer.getvalue()
