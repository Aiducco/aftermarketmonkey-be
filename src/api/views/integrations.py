import json
import logging
import typing

import simplejson
from django import http, views

from src.api.services import integrations as integrations_services
from src.api.services import spaces as spaces_services

logger = logging.getLogger(__name__)
_LOG_PREFIX = "[INTEGRATIONS]"


def _space_error_response(e: spaces_services.SpaceError) -> http.HttpResponse:
    """A space rule's answer: status, message, ``error_code`` and any extra keys (``spaces``)."""
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(e.body()),
        status=e.status_code,
    )


class ProvidersCatalogView(views.View):
    """GET /integrations/catalog/ - Returns all providers with connection status for the company."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            result = integrations_services.get_providers_catalog(
                company_id=company_id, scope=spaces_services.resolve_scope(request)
            )
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching providers catalog for company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching providers catalog"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(result),
            status=200,
        )


class ProviderConnectView(views.View):
    """POST /integrations/catalog/<id>/connect/ - Create CompanyProviders with credentials."""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        provider_id = kwargs.get("id")
        if not provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Provider ID is required"}),
                status=400,
            )

        try:
            body = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        credentials = body if isinstance(body, dict) else {}
        share_company_provider_id = None
        try:
            scope = spaces_services.resolve_scope(request)
            if scope.enabled:
                # Read only for a company with the multi_spaces flag; it is not part of the credentials.
                share_company_provider_id = credentials.get("share_company_provider_id")
                credentials = {k: v for k, v in credentials.items() if k != "share_company_provider_id"}
            data, err, error_code = integrations_services.connect_provider(
                company_id=company_id,
                provider_id=provider_id,
                credentials=credentials,
                scope=scope,
                share_company_provider_id=share_company_provider_id,
            )
        except spaces_services.SpaceError as e:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(e.body()),
                status=e.status_code,
            )
        integrations_services.log_connection_attempt(
            company_id=company_id,
            provider_id=provider_id,
            user_id=request.user.id,
            credentials=credentials,
            action="connect",
            success=err is None,
            error_code=error_code,
            error_message=err,
            company_provider_id=(data or {}).get("id") if err is None else None,
        )
        if err:
            # A paused connection is answered like a plan limit: 402 + upgrade_required, which is
            # what makes the frontend open its upgrade dialog.
            is_plan_limit = error_code in (
                integrations_services.CONNECTION_ERROR_PLAN_LIMIT_REACHED,
                integrations_services.CONNECTION_ERROR_INTEGRATION_PAUSED,
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(
                    {
                        "message": err,
                        "error_code": error_code,
                        **({"upgrade_required": True} if is_plan_limit else {}),
                    }
                ),
                status=402 if is_plan_limit else 400,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=201,
        )


class ProviderConnectionView(views.View):
    """
    DELETE /integrations/connections/<company_provider_id>/ — disconnect, optionally scoped to
    one namespace via ?namespace=feed|order (omit to disconnect the whole connection).
    PATCH /integrations/connections/<company_provider_id>/ — partial credential update, same pricing sync enqueue as connect.
    """

    def delete(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        company_provider_id = kwargs.get("company_provider_id")
        if not company_provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Connection ID is required"}),
                status=400,
            )

        namespace = request.GET.get("namespace") or None
        if namespace is not None and namespace not in ("feed", "order"):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": 'namespace must be "feed" or "order"'}),
                status=400,
            )

        try:
            success, err = integrations_services.disconnect_provider(
                company_id=company_id,
                company_provider_id=company_provider_id,
                namespace=namespace,
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        if not success:
            if err == integrations_services.DIRECT_BRAND_MANAGED_MESSAGE:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps(
                        {"message": err, "error_code": integrations_services.CONNECTION_ERROR_DIRECT_BRAND_MANAGED}
                    ),
                    status=400,
                )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": err or "Connection not found"}),
                status=404,
            )

        return http.HttpResponse(status=204)

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        company_provider_id = kwargs.get("company_provider_id")
        if not company_provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Connection ID is required"}),
                status=400,
            )

        try:
            cpi = int(company_provider_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid connection ID"}),
                status=400,
            )

        try:
            body = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        patch = body if isinstance(body, dict) else {}
        try:
            data, err, error_code = integrations_services.update_connection(
                company_id=company_id,
                company_provider_id=cpi,
                credentials=patch,
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        integrations_services.log_connection_attempt(
            company_id=company_id,
            user_id=request.user.id,
            credentials=patch,
            action="update",
            success=err is None,
            company_provider_id=cpi,
            error_code=error_code,
            error_message=err,
        )
        if err:
            if error_code == integrations_services.CONNECTION_ERROR_INTEGRATION_PAUSED:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps({"message": err, "error_code": error_code, "upgrade_required": True}),
                    status=402,
                )
            status = 404 if error_code == integrations_services.CONNECTION_ERROR_NOT_FOUND else 400
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": err, "error_code": error_code}),
                status=status,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class ProviderConnectionDetailView(views.View):
    """
    GET /integrations/connections/<company_provider_id>/detail/
    Connection detail: catalog copy, required/optional field keys, redacted ``credentials`` and ``secrets_configured``.
    """

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        company_provider_id = kwargs.get("company_provider_id")
        if not company_provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Connection ID is required"}),
                status=400,
            )

        try:
            cpi = int(company_provider_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid connection ID"}),
                status=400,
            )

        try:
            data = integrations_services.get_company_provider_connection_detail(
                company_id=company_id,
                company_provider_id=cpi,
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching connection detail company_provider_id={cpi} company_id={company_id}: {e}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching connection detail"}),
                status=500,
            )

        if not data:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Connection not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


def _require_admin_when_flagged(request: http.HttpRequest) -> typing.Optional[http.HttpResponse]:
    """Order accounts hold credentials: for a company with the multi_spaces flag only its admins change them
    (403, read from the DB). An unflagged company is unchanged. Returns the error response, else None."""
    try:
        scope = spaces_services.resolve_scope(request)
        if scope.enabled:
            spaces_services.require_admin(scope)
    except spaces_services.SpaceError as e:
        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(e.body()),
            status=e.status_code,
        )
    return None


class OrderAccountsView(views.View):
    """
    The ONE endpoint pair for managing a connection's order accounts — every account, including
    the default, is a real row here (see src.models.CompanyProviderOrderAccount).

    GET  /integrations/connections/<company_provider_id>/order-accounts/ — list every order
         account for this connection, default first.
    POST /integrations/connections/<company_provider_id>/order-accounts/ — add an order account.
         Body: {"label": "Dropship", "credentials": {...}, "is_default"?: bool} — credentials is
         a flat dict of this provider's order-connection fields (not nested under "order"). The
         first account for a connection always becomes the default regardless of "is_default";
         later ones only become the default if "is_default": true is passed explicitly.
    """

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        company_provider_id = kwargs.get("company_provider_id")
        try:
            cpi = int(company_provider_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid connection ID"}),
                status=400,
            )

        try:
            data = integrations_services.list_order_accounts(
                company_id=company_id, company_provider_id=cpi, scope=spaces_services.resolve_scope(request)
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        if data is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Connection not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        denied = _require_admin_when_flagged(request)
        if denied:
            return denied

        company_provider_id = kwargs.get("company_provider_id")
        try:
            cpi = int(company_provider_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid connection ID"}),
                status=400,
            )

        try:
            body = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )
        if not isinstance(body, dict):
            body = {}

        try:
            data, err, error_code = integrations_services.create_order_account(
                company_id=company_id,
                company_provider_id=cpi,
                label=body.get("label"),
                credentials=body.get("credentials") or {},
                is_default=body.get("is_default"),
                order_method=body.get("order_method"),
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        if err:
            if error_code == integrations_services.CONNECTION_ERROR_INTEGRATION_PAUSED:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps({"message": err, "error_code": error_code, "upgrade_required": True}),
                    status=402,
                )
            status = 404 if error_code == integrations_services.CONNECTION_ERROR_NOT_FOUND else 400
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": err, "error_code": error_code}),
                status=status,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=201,
        )


class OrderAccountDetailView(views.View):
    """
    PATCH  /integrations/order-accounts/<order_account_id>/ — {label?, credentials?, active?,
           is_default?, order_method?} — works on any account, including the current default.
           Setting "is_default": true promotes this account (demoting whichever one currently
           is); setting it false (or active: false) on the current default demotes it and
           promotes the next-oldest active account instead. order_method ("api" | "email")
           switches which channel this account places orders through — see
           integrations_services.update_order_account for the non-destructive-credentials
           behavior when switching.
    DELETE /integrations/order-accounts/<order_account_id>/ — works on any account, including
           the default (which then gets replaced the same way, if another active account
           exists).
    """

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        denied = _require_admin_when_flagged(request)
        if denied:
            return denied

        order_account_id = kwargs.get("order_account_id")
        try:
            oai = int(order_account_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid order account ID"}),
                status=400,
            )

        try:
            body = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )
        if not isinstance(body, dict):
            body = {}

        try:
            data, err, error_code = integrations_services.update_order_account(
                company_id=company_id,
                order_account_id=oai,
                label=body.get("label"),
                credentials=body.get("credentials"),
                active=body.get("active"),
                is_default=body.get("is_default"),
                order_method=body.get("order_method"),
                scope=spaces_services.resolve_scope(request),
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        if err:
            if error_code == integrations_services.CONNECTION_ERROR_INTEGRATION_PAUSED:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps({"message": err, "error_code": error_code, "upgrade_required": True}),
                    status=402,
                )
            status = 404 if error_code == integrations_services.CONNECTION_ERROR_NOT_FOUND else 400
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": err, "error_code": error_code}),
                status=status,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )

    def delete(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        denied = _require_admin_when_flagged(request)
        if denied:
            return denied

        order_account_id = kwargs.get("order_account_id")
        try:
            oai = int(order_account_id)
        except (TypeError, ValueError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid order account ID"}),
                status=400,
            )

        try:
            success, err = integrations_services.delete_order_account(
                company_id=company_id, order_account_id=oai, scope=spaces_services.resolve_scope(request)
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        if not success:
            if err == integrations_services.INTEGRATION_PAUSED_MESSAGE:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps(
                        {
                            "message": err,
                            "error_code": integrations_services.CONNECTION_ERROR_INTEGRATION_PAUSED,
                            "upgrade_required": True,
                        }
                    ),
                    status=402,
                )
            if err == integrations_services.DIRECT_BRAND_MANAGED_MESSAGE:
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps(
                        {"message": err, "error_code": integrations_services.CONNECTION_ERROR_DIRECT_BRAND_MANAGED}
                    ),
                    status=400,
                )
            status = 404 if err == "Order account not found" else 400
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": err}),
                status=status,
            )

        return http.HttpResponse(status=204)


class CompanyProvidersView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            data = integrations_services.get_company_providers(
                company_id=company_id, scope=spaces_services.resolve_scope(request)
            )
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching company providers for company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching company providers"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class CompanyProviderDetailView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        provider_id = kwargs.get("id")
        if not provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Provider ID is required"}),
                status=400,
            )

        try:
            provider_id_int = int(provider_id)
        except (ValueError, TypeError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid provider ID"}),
                status=400,
            )

        try:
            data = integrations_services.get_company_provider_by_id(
                company_id=company_id, provider_id=provider_id_int, scope=spaces_services.resolve_scope(request)
            )
        except spaces_services.SpaceError as e:
            return _space_error_response(e)
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching company provider with id: {provider_id_int} for company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching company provider"}),
                status=500,
            )

        if not data:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Company provider not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class BrandsWithProvidersView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        try:
            data = integrations_services.get_all_brands_with_providers()
        except Exception as e:
            logger.error(f"{_LOG_PREFIX} Error fetching brands with providers. Error: {str(e)}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching brands with providers"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class CompanyDestinationsWithBrandsView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            data = integrations_services.get_company_destinations_with_brands(company_id=company_id)
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching company destinations with brands for company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching company destinations with brands"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class CompanyDestinationDetailView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        destination_id = kwargs.get("id")
        if not destination_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Destination ID is required"}),
                status=400,
            )

        try:
            destination_id_int = int(destination_id)
        except (ValueError, TypeError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid destination ID"}),
                status=400,
            )

        try:
            data = integrations_services.get_company_destination_by_id(
                company_id=company_id, destination_id=destination_id_int
            )
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching company destination with id: {destination_id_int} for company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching company destination"}),
                status=500,
            )

        if not data:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Company destination not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )


class ExecutionRunsView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        # Get destination_id from URL path (optional)
        destination_id = kwargs.get("destination_id")
        if destination_id:
            try:
                destination_id_int = int(destination_id)
            except (ValueError, TypeError):
                return http.HttpResponse(
                    headers={"Content-Type": "application/json"},
                    content=simplejson.dumps({"message": "Invalid destination ID"}),
                    status=400,
                )
        else:
            destination_id_int = None

        # Get pagination parameters from query string
        try:
            page = int(request.GET.get("page", 1))
        except (ValueError, TypeError):
            page = 1

        try:
            page_size = int(request.GET.get("page_size", 20))
            # Limit page_size to prevent abuse
            if page_size > 100:
                page_size = 100
            if page_size < 1:
                page_size = 20
        except (ValueError, TypeError):
            page_size = 20

        try:
            result = integrations_services.get_company_execution_runs(
                company_id=company_id, destination_id=destination_id_int, page=page, page_size=page_size
            )
        except Exception as e:
            logger.error(f"{_LOG_PREFIX} Error fetching execution runs for company_id: {company_id}. Error: {str(e)}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching execution runs"}),
                status=500,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(result),
            status=200,
        )


class ExecutionRunPartsHistoryView(views.View):
    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        # AUTH CHECK
        logger.info(
            f"{_LOG_PREFIX} Auth check - user: {request.user}, is_authenticated: {getattr(request.user, 'is_authenticated', False) if request.user else False}"
        )
        if not request.user or not request.user.is_authenticated:
            logger.warning(f"{_LOG_PREFIX} User not authenticated for {request.path}")
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)

        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        execution_run_id = kwargs.get("execution_run_id")
        if not execution_run_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Execution run ID is required"}),
                status=400,
            )

        try:
            execution_run_id_int = int(execution_run_id)
        except (ValueError, TypeError):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid execution run ID"}),
                status=400,
            )

        # Get pagination parameters from query string
        try:
            page = int(request.GET.get("page", 1))
        except (ValueError, TypeError):
            page = 1

        try:
            page_size = int(request.GET.get("page_size", 20))
            # Limit page_size to prevent abuse
            if page_size > 100:
                page_size = 100
            if page_size < 1:
                page_size = 20
        except (ValueError, TypeError):
            page_size = 20

        try:
            result = integrations_services.get_execution_run_parts_history(
                company_id=company_id, execution_run_id=execution_run_id_int, page=page, page_size=page_size
            )
        except Exception as e:
            logger.error(
                f"{_LOG_PREFIX} Error fetching parts history for execution_run_id: {execution_run_id_int}, company_id: {company_id}. Error: {str(e)}"
            )
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Error fetching parts history"}),
                status=500,
            )

        if result is None:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Execution run not found"}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps(result),
            status=200,
        )


class IntegrationRequestsView(views.View):
    """
    GET  /integrations/requests/  — return provider IDs already requested by this company
    POST /integrations/requests/  — create (or no-op) a request for a provider
    """

    def _auth_check(self, request):
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )
        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )
        return None

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        err = self._auth_check(request)
        if err:
            return err

        provider_ids = integrations_services.get_integration_requests(company_id=request.company_id)
        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"requested_provider_ids": provider_ids}),
            status=200,
        )

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        err = self._auth_check(request)
        if err:
            return err

        try:
            body = json.loads(request.body)
        except Exception:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        provider_id = body.get("provider_id")
        if not provider_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "provider_id is required"}),
                status=400,
            )

        if integrations_services.is_direct_brand_provider(provider_id):
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(
                    {
                        "message": integrations_services.DIRECT_BRAND_REQUIRES_APPROVAL_MESSAGE,
                        "error_code": integrations_services.CONNECTION_ERROR_DIRECT_BRAND_REQUIRES_APPROVAL,
                    }
                ),
                status=400,
            )

        ok, error = integrations_services.create_integration_request(
            company_id=request.company_id,
            provider_id=provider_id,
        )
        if not ok:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": error}),
                status=404,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"status": "requested"}),
            status=200,
        )


class CustomIntegrationRequestsView(views.View):
    """
    GET  /integrations/custom-requests/  — return distributor names already requested by this company
    POST /integrations/custom-requests/  — submit a request for a distributor not in our system
    Body: { "distributor_name": "TriState" }
    """

    def _auth_check(self, request):
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )
        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )
        return None

    def get(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        err = self._auth_check(request)
        if err:
            return err

        names = integrations_services.get_custom_integration_requests(company_id=request.company_id)
        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"requested_distributors": names}),
            status=200,
        )

    def post(self, request: http.HttpRequest, *args, **kwargs) -> http.HttpResponse:
        err = self._auth_check(request)
        if err:
            return err

        try:
            body = json.loads(request.body)
        except Exception:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )

        distributor_name = body.get("distributor_name")
        if not distributor_name or not str(distributor_name).strip():
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "distributor_name is required"}),
                status=400,
            )

        ok, error = integrations_services.create_custom_integration_request(
            company_id=request.company_id,
            distributor_name=distributor_name,
        )
        if not ok:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": error}),
                status=400,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"status": "requested"}),
            status=200,
        )


class OrderAccountSpacesView(views.View):
    """PUT /integrations/order-accounts/<order_account_id>/spaces/ - {space_ids: [int]}. Replaces the spaces
    that use this order account (company admins of a company with the multi_spaces flag)."""

    def put(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        if not request.user or not request.user.is_authenticated:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "User not authenticated"}),
                status=401,
            )

        company_id = getattr(request, "company_id", None)
        if not company_id:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "No company found in token"}),
                status=400,
            )

        try:
            body = json.loads(request.body) if request.body else {}
        except json.JSONDecodeError:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps({"message": "Invalid JSON body"}),
                status=400,
            )
        if not isinstance(body, dict):
            body = {}

        try:
            data = integrations_services.set_order_account_spaces(
                company_id=company_id,
                scope=spaces_services.resolve_scope(request),
                order_account_id=kwargs.get("order_account_id"),
                space_ids=body.get("space_ids"),
            )
        except spaces_services.SpaceError as e:
            return http.HttpResponse(
                headers={"Content-Type": "application/json"},
                content=simplejson.dumps(e.body()),
                status=e.status_code,
            )

        return http.HttpResponse(
            headers={"Content-Type": "application/json"},
            content=simplejson.dumps({"data": data}),
            status=200,
        )
