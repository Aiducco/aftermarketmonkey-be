import json
import logging
import typing

import simplejson
from django import http, views

from src.api.services import billing as billing_services
from src.api.services import purchase_orders as purchase_orders_services
from src.api.services import spaces as spaces_services

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[PURCHASE-ORDERS]"


def _require_auth(
    request: http.HttpRequest,
) -> typing.Tuple[typing.Optional[int], typing.Optional[int], typing.Optional[http.HttpResponse]]:
    """Returns (company_id, user_id, error_response). error_response is None on success."""
    if not request.user or not request.user.is_authenticated:
        logger.warning("{} User not authenticated for {}".format(_LOG_PREFIX, request.path))
        return (
            None,
            None,
            http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            ),
        )
    company_id = getattr(request, "company_id", None)
    if not company_id:
        return (
            None,
            None,
            http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            ),
        )
    return company_id, request.user.id, None


def _json_response(data: typing.Any, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps({"data": data}),
        status=status,
    )


def _error_response(message: str, status: int = 400) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps({"message": message}),
        status=status,
    )


def _error_response_for(e: purchase_orders_services.PurchaseOrderServiceError) -> http.HttpResponse:
    """
    Same as _error_response(str(e)), except a plan-limit-tagged error (see
    PurchaseOrderServiceError.error_code) returns 402 + upgrade_required instead of a plain 400
    — matching ProviderConnectView's existing convention for the same class of error, so the
    frontend's single 402 handler covers this case too instead of it surfacing as a generic
    error toast.
    """
    error_code = getattr(e, "error_code", None)
    is_plan_limit = error_code == billing_services.PLAN_LIMIT_ERROR_CODE
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(
            {
                "message": str(e),
                **({"error_code": error_code} if error_code else {}),
                **({"upgrade_required": True} if is_plan_limit else {}),
            }
        ),
        status=402 if is_plan_limit else 400,
    )


def _space_error_response(e: spaces_services.SpaceError) -> http.HttpResponse:
    """A space rule refused the request: 403 space_access_denied (naming the space and nothing else of the
    object) or 400 space_required / mixed_spaces. Never a logout, upgrade or suspension for the fe."""
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(e.body()),
        status=e.status_code,
    )


def _parse_json_body(
    request: http.HttpRequest,
) -> typing.Tuple[typing.Optional[dict], typing.Optional[http.HttpResponse]]:
    try:
        body = json.loads(request.body) if request.body else {}
    except json.JSONDecodeError:
        return None, _error_response("Invalid JSON body")
    if not isinstance(body, dict):
        return None, _error_response("Invalid JSON body")
    return body, None


class CartView(views.View):
    """GET /purchase-orders/cart/ — Add-to-PO cart (one DRAFT PurchaseOrder per distributor).
    POST /purchase-orders/cart/items/ — Add (or increment) a line item."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err
        try:
            scope = spaces_services.resolve_scope(request)
            return _json_response(purchase_orders_services.get_cart(company_id, scope))
        except Exception:
            logger.exception("{} Error fetching cart for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error fetching cart", status=500)


class CartItemsView(views.View):
    """POST /purchase-orders/cart/items/ — {provider_id, master_part_id, quantity,
    order_account_id?}. Both ids are exactly what GET /parts/<id>/ already returns
    (providers[].provider_id and the part's own id) — no separate lookup needed to add
    something to the cart. ``order_account_id`` is only relevant when GET
    .../purchase-orders/capabilities/ reports more than one entry in that connection's
    order_accounts — omit it (or pass null) to use the implicit default account."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, user_id, err = _require_auth(request)
        if err:
            return err
        body, err = _parse_json_body(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.add_cart_item(
                company_id=company_id,
                scope=scope,
                user_id=user_id,
                provider_id=body.get("provider_id"),
                master_part_id=body.get("master_part_id"),
                quantity=body.get("quantity"),
                order_account_id=body.get("order_account_id"),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error adding cart item for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error adding cart item", status=500)

        return _json_response(result, status=201)


class CartItemDetailView(views.View):
    """PATCH /purchase-orders/cart/items/<line_item_id>/ — {quantity}
    DELETE /purchase-orders/cart/items/<line_item_id>/"""

    def patch(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err
        body, err = _parse_json_body(request)
        if err:
            return err

        line_item_id = kwargs.get("line_item_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.update_cart_item(
                company_id=company_id, scope=scope, line_item_id=line_item_id, quantity=body.get("quantity")
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error updating cart item id={}".format(_LOG_PREFIX, line_item_id))
            return _error_response("Error updating cart item", status=500)

        return _json_response(result)

    def delete(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        line_item_id = kwargs.get("line_item_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.remove_cart_item(
                company_id=company_id, scope=scope, line_item_id=line_item_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error removing cart item id={}".format(_LOG_PREFIX, line_item_id))
            return _error_response("Error removing cart item", status=500)

        return _json_response(result)


class CartReviewView(views.View):
    """POST /purchase-orders/cart/review/ — {ship_to: {...}, purchase_order_ids?: [...],
    reference?, ship_methods?: {"<purchase_order_id>": "<method_code>"}}.
    Groups the current DRAFT carts into a PurchaseOrderGroup and quotes each one
    SYNCHRONOUSLY (quoting is non-mutating on the distributor's side, so there's no need to
    poll a job for it — see run_quote_synchronously's docstring). Returns the full quoted
    PurchaseOrder(s) directly; a PO whose quote failed comes back with status=FAILED and
    error_message set rather than aborting the whole request. ship_methods is per-PO (not
    per-request) since method codes are distributor-specific — see GET
    .../shipping-methods/?company_provider_id=. Also accepts purchase_order_id (singular) and
    shipping_method_id (singular) as shorthand when reviewing just one PO — see
    review_cart's docstring for the exact aliasing rules.

    ship_to may also carry validation_status ("valid"/"corrected"/"unverified") — the answer
    from POST /api/address/validate/ that the user proceeded with. Optional: omitting it (a
    saved location, "ship to my shop") stores NULL and changes nothing else."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, user_id, err = _require_auth(request)
        if err:
            return err
        body, err = _parse_json_body(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.review_cart(
                company_id=company_id,
                scope=scope,
                user_id=user_id,
                ship_to=body.get("ship_to") or {},
                purchase_order_ids=body.get("purchase_order_ids"),
                purchase_order_id=body.get("purchase_order_id"),
                group_reference=body.get("reference"),
                ship_methods=body.get("ship_methods"),
                shipping_method_id=body.get("shipping_method_id"),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error reviewing cart for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error reviewing cart", status=500)

        return _json_response(result, status=200)


class PurchaseOrderOrderAccountView(views.View):
    """PATCH /purchase-orders/<id>/order-account/ — {order_account_id}. Moves an existing
    cart-side PO (DRAFT/QUOTED/FAILED) to a different order account of the same distributor
    connection — pass null to move it back to the implicit default account. Only valid before
    submission; see set_cart_order_account's docstring."""

    def patch(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err
        body, err = _parse_json_body(request)
        if err:
            return err

        purchase_order_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.set_cart_order_account(
                company_id=company_id,
                scope=scope,
                purchase_order_id=purchase_order_id,
                order_account_id=body.get("order_account_id"),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception(
                "{} Error reassigning order account for purchase_order_id={}".format(_LOG_PREFIX, purchase_order_id)
            )
            return _error_response("Error reassigning order account", status=500)

        return _json_response(result)


class PurchaseOrdersView(views.View):
    """GET /purchase-orders/ — PO history list. Optional ?status=&company_provider_id="""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        status_param = request.GET.get("status")
        cp_param = request.GET.get("company_provider_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.list_purchase_orders(
                company_id=company_id,
                scope=scope,
                status=status_param,
                company_provider_id=int(cp_param) if cp_param else None,
                tracking_state=request.GET.get("tracking_state"),
            )
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error listing purchase orders for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error listing purchase orders", status=500)

        return _json_response(result)


class PurchaseOrdersExternalView(views.View):
    """GET /purchase-orders/external/ -- distributor-placed orders we did NOT place through
    this app, plus which order accounts were actually polled for them. Optional
    ?provider=<BrandProviderKind name>&since=YYYY-MM-DD, both ignored if absent. A new endpoint,
    not a flag on GET /purchase-orders/ above -- see contract.md decision 1."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.list_external_purchase_orders(
                company_id=company_id,
                scope=scope,
                provider=request.GET.get("provider"),
                since=request.GET.get("since"),
                tracking_state=request.GET.get("tracking_state"),
            )
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception(
                "{} Error listing external purchase orders for company_id={}".format(_LOG_PREFIX, company_id)
            )
            return _error_response("Error listing external purchase orders", status=500)

        return _json_response(result)


class PurchaseOrderTrackingStatesView(views.View):
    """GET /purchase-orders/tracking-states/?source=placed|external -- counts for the list's filter pills. 403
    order_tracking_not_in_plan when the plan has no order tracking (not 402: the fe opens the plan-limit dialog on any
    402)."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_tracking_state_counts(
                company_id=company_id, scope=scope, source=request.GET.get("source")
            )
        except purchase_orders_services.PurchaseOrderServiceError as e:
            if e.error_code == purchase_orders_services.ERROR_ORDER_TRACKING_NOT_IN_PLAN:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps({"message": str(e), "error_code": e.error_code}),
                    status=403,
                )
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error counting tracking states for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error counting tracking states", status=500)

        return _json_response(result)


class PurchaseOrdersExternalMoveView(views.View):
    """POST /purchase-orders/external/move/ -- {external_order_ids, space_id}: an admin moves orders from
    distributors to another space (reason "moved"). 403 for a non-admin or an unflagged company."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, user_id, err = _require_auth(request)
        if err:
            return err
        body, err = _parse_json_body(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.move_external_purchase_orders(
                company_id, user_id, scope, body.get("external_order_ids"), body.get("space_id")
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error moving external orders for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error moving external orders", status=500)

        return _json_response(result)


class PurchaseOrderExternalDetailView(views.View):
    """GET /purchase-orders/external/<id>/ — one distributor-placed order in full: everything the
    list row carries plus the dated status progression. A route of its own rather than an id
    handled by PurchaseOrderDetailView, which takes a PurchaseOrder id — overloading that path
    would put two different id spaces behind one URL."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_external_purchase_order(
                company_id=company_id,
                scope=scope,
                external_order_id=kwargs["id"],
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception(
                "{} Error loading external purchase order id={} for company_id={}".format(
                    _LOG_PREFIX, kwargs.get("id"), company_id
                )
            )
            return _error_response("Error loading external purchase order", status=500)

        return _json_response(result)


class PurchaseOrderInvoicesView(views.View):
    """GET /purchase-orders/invoices/ — flat, cross-distributor invoice list. Optional
    ?company_provider_id=&start_date=&end_date= (dates: YYYY-MM-DD, filtered on invoice_date)."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        cp_param = request.GET.get("company_provider_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.list_purchase_order_invoices(
                company_id=company_id,
                scope=scope,
                company_provider_id=int(cp_param) if cp_param else None,
                start_date=request.GET.get("start_date"),
                end_date=request.GET.get("end_date"),
            )
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error listing invoices for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error listing invoices", status=500)

        return _json_response(result)


class PurchaseOrderInvoiceDetailView(views.View):
    """GET /purchase-orders/invoices/<id>/"""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        invoice_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_purchase_order_invoice_detail(
                company_id=company_id, scope=scope, invoice_id=invoice_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error fetching invoice id={}".format(_LOG_PREFIX, invoice_id))
            return _error_response("Error fetching invoice", status=500)

        return _json_response(result)


class PurchaseOrderTrackingView(views.View):
    """GET /purchase-orders/tracking/ — flat, cross-distributor tracking list (one row per
    tracking number). Optional ?company_provider_id=&delivery_status=
    (delivery_status: in_transit|delivered|cancelled)."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        cp_param = request.GET.get("company_provider_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.list_purchase_order_tracking(
                company_id=company_id,
                scope=scope,
                company_provider_id=int(cp_param) if cp_param else None,
                delivery_status=request.GET.get("delivery_status"),
            )
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error listing tracking for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error listing tracking", status=500)

        return _json_response(result)


class PurchaseOrderDetailView(views.View):
    """GET /purchase-orders/<id>/"""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_purchase_order_detail(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error fetching purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error fetching purchase order", status=500)

        return _json_response(result)


class PurchaseOrderPdfView(views.View):
    """GET /purchase-orders/<id>/pdf/ — regenerates and downloads the PDF that was emailed for
    an email-channel PO (see src.integrations.orders.email_order.EmailOrderAdapter). 404s for a
    PO that was never submitted via the email channel."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            pdf_bytes = purchase_orders_services.get_purchase_order_pdf_bytes(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error rendering PDF for purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error rendering purchase order PDF", status=500)

        response = http.HttpResponse(content=pdf_bytes, content_type="application/pdf")
        response["Content-Disposition"] = 'attachment; filename="PO-{}.pdf"'.format(po_id)
        return response


class PurchaseOrderConfirmedDetailView(views.View):
    """GET /purchase-orders/<id>/confirmed-details/ -- standardized, distributor-agnostic view
    of a placed order (distributor status/tracking/invoice ids/line items read straight off
    PurchaseOrderDistributorOrder.raw_response). Separate from PurchaseOrderDetailView, which
    every cart/quote/submit flow still depends on for its full shape."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_confirmed_purchase_order_detail(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error fetching confirmed purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error fetching purchase order", status=500)

        return _json_response(result)


class PurchaseOrderSubmitView(views.View):
    """POST /purchase-orders/<id>/submit/ — submits SYNCHRONOUSLY, placing a real order with
    the distributor in the request/response cycle (see run_submit_synchronously). Optional
    body: {ship_method?, notes?, po_name?}. A quote returns every available shipping method's
    live price, so the user picks one AFTER seeing the quote, not before — pass their choice
    here (the shipping_code from that PO's line items' ship_options) to apply it just before
    submitting. ``notes``, when given, is set on the PO right before submit and passed through
    to the distributor as order notes (e.g. Turn14's order_notes). ``po_name``, when given, is
    an optional customer-facing PO name/reference sent to the distributor as ITS po_number
    field instead of our own po_number (currently only honored by Turn14 — see
    Turn14OrderAdapter._turn14_po_number). Omit any of these to keep whatever was set at review
    time / the distributor's default. Returns the updated PurchaseOrder directly — check
    status/error_message, since a distributor-side failure doesn't raise here (same contract as
    .../requote/)."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        body, err = _parse_json_body(request) if request.body else ({}, None)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.submit_purchase_order(
                company_id=company_id,
                scope=scope,
                purchase_order_id=po_id,
                ship_method=body.get("ship_method"),
                notes=body.get("notes"),
                po_name=body.get("po_name"),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error submitting purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error submitting purchase order", status=500)

        return _json_response(result, status=200)


class PurchaseOrderShippingSelectionView(views.View):
    """POST /purchase-orders/<id>/shipments/select/ — picks which priced ship option to use for
    one or more of this PO's shipments (see PurchaseOrder.shipments), ahead of submit. Body:
    {selections: {"<shipment_id>": "<ship_option_id>", ...}}. Returns the updated PurchaseOrder
    directly, with estimated_shipping/total recomputed from the new selection(s)."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        body, err = _parse_json_body(request)
        if err:
            return err

        selections = body.get("selections")
        if not isinstance(selections, dict) or not selections:
            return _error_response("'selections' must be a non-empty object of shipment_id -> ship_option_id")

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.select_shipping_options(
                company_id=company_id, scope=scope, purchase_order_id=po_id, selections=selections
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error selecting shipping options for purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error selecting shipping options", status=500)

        return _json_response(result, status=200)


class PurchaseOrderCancelView(views.View):
    """POST /purchase-orders/<id>/cancel/"""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.cancel_purchase_order(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error cancelling purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error cancelling purchase order", status=500)

        return _json_response(result, status=202)


class PurchaseOrderDiscardView(views.View):
    """POST /purchase-orders/<id>/discard/ — abandons a never-submitted or failed purchase
    order (never calls the distributor); see purchase_orders_services.discard_purchase_order."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.discard_purchase_order(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception("{} Error discarding purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error discarding purchase order", status=500)

        return _json_response(result, status=200)


class PurchaseOrderRefreshStatusView(views.View):
    """POST /purchase-orders/<id>/refresh-status/ -- refreshes synchronously (same
    per-distributor logic as the refresh_confirmed_purchase_orders command; see
    purchase_orders_services.refresh_purchase_order_status) and returns the refreshed PO in the
    same standardized shape as GET .../confirmed-details/, not a job id to poll."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.refresh_purchase_order_status(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error refreshing status for purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error refreshing purchase order status", status=500)

        return _json_response(result, status=200)


class PurchaseOrderRequoteView(views.View):
    """POST /purchase-orders/<id>/requote/ — re-run the quote SYNCHRONOUSLY (e.g. after
    quote_is_stale is true) without rebuilding the cart. Reuses the ship-to/ship-method
    already on the PO. Returns the updated PurchaseOrder directly."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.requote_purchase_order(
                company_id=company_id, scope=scope, purchase_order_id=po_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error re-quoting purchase order id={}".format(_LOG_PREFIX, po_id))
            return _error_response("Error re-quoting purchase order", status=500)

        return _json_response(result, status=200)


class PurchaseOrderJobView(views.View):
    """GET /purchase-orders/<id>/jobs/<job_id>/ — poll job status."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        po_id = kwargs.get("id")
        job_id = kwargs.get("job_id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_job_status(
                company_id=company_id, scope=scope, purchase_order_id=po_id, job_id=job_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error fetching job id={} for purchase order id={}".format(_LOG_PREFIX, job_id, po_id))
            return _error_response("Error fetching job status", status=500)

        return _json_response(result)


class PurchaseOrderGroupDetailView(views.View):
    """GET /purchase-orders/groups/<id>/"""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        group_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_purchase_order_group_detail(
                company_id=company_id, scope=scope, group_id=group_id
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e), status=404)
        except Exception:
            logger.exception("{} Error fetching purchase order group id={}".format(_LOG_PREFIX, group_id))
            return _error_response("Error fetching purchase order group", status=500)

        return _json_response(result)


class PurchaseOrderGroupSubmitView(views.View):
    """POST /purchase-orders/groups/<id>/submit/ — submits every QUOTED PO in the group,
    SYNCHRONOUSLY and sequentially (one real distributor call per PO, in the request/response
    cycle — see submit_purchase_order). Optional body: {ship_methods?: {"<purchase_order_id>":
    "<method_code>"}} — same per-PO keying as cart/review/, since each distributor has its own
    method-code namespace. A per-PO failure doesn't abort the rest of the group; check each
    result's status/error_message."""

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        body, err = _parse_json_body(request) if request.body else ({}, None)
        if err:
            return err

        group_id = kwargs.get("id")
        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.submit_purchase_order_group(
                company_id=company_id, scope=scope, group_id=group_id, ship_methods=body.get("ship_methods")
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response_for(e)
        except Exception:
            logger.exception("{} Error submitting purchase order group id={}".format(_LOG_PREFIX, group_id))
            return _error_response("Error submitting purchase order group", status=500)

        return _json_response(result, status=200)


class PurchaseOrderCapabilitiesView(views.View):
    """GET /purchase-orders/capabilities/ — per connected distributor, can_order_in_app."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        try:
            scope = spaces_services.resolve_scope(request)
            result = purchase_orders_services.get_order_capabilities(company_id=company_id, scope=scope)
        except Exception:
            logger.exception("{} Error fetching order capabilities for company_id={}".format(_LOG_PREFIX, company_id))
            return _error_response("Error fetching order capabilities", status=500)

        return _json_response(result)


class ShippingMethodsView(views.View):
    """GET /purchase-orders/shipping-methods/?company_provider_id= — catalog of selectable
    shipping method names for this distributor connection (not priced — see the plan notes
    on get_shipping_quote's ship_method param)."""

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        company_id, _user_id, err = _require_auth(request)
        if err:
            return err

        company_provider_id = request.GET.get("company_provider_id")
        if not company_provider_id:
            return _error_response("company_provider_id query param is required")

        try:
            result = purchase_orders_services.get_shipping_methods(
                company_id=company_id,
                company_provider_id=int(company_provider_id),
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except purchase_orders_services.PurchaseOrderServiceError as e:
            return _error_response(str(e))
        except Exception:
            logger.exception(
                "{} Error fetching shipping methods for company_provider_id={}".format(_LOG_PREFIX, company_provider_id)
            )
            return _error_response("Error fetching shipping methods", status=500)

        return _json_response(result)
