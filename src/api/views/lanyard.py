import json
import logging
import mimetypes
import typing

import simplejson
from django import http, views
from django.conf import settings
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt

from common import exceptions as common_exceptions
from common import utils as common_utils
from src.api.schemas import lanyard as lanyard_schema
from src.api.services import lanyard as lanyard_service
from src.api.services import (
    lanyard_certificates,
    lanyard_channels,
    lanyard_control,
    lanyard_email,
    lanyard_facts,
    lanyard_level4,
    lanyard_levels,
    lanyard_links,
    lanyard_people,
    lanyard_sharing,
    lanyard_trade,
)
from src.integrations.services import lanyard_storage

logger = logging.getLogger(__name__)


def _json_response(data: dict, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(data),
        status=status,
    )


def _auth_and_company(request) -> tuple[int | None, int | None, str | None]:
    """Returns (company_id, user_id, error_message)."""
    if not request.user or not request.user.is_authenticated:
        return None, None, "User not authenticated"
    company_id = getattr(request, "company_id", None)
    if not company_id:
        return None, None, "No company found in token"
    return company_id, request.user.id, None


def _auth_error(err: str) -> http.HttpResponse:
    return _json_response({"message": err}, status=401 if "authenticated" in err else 400)


def _error_response(e: "lanyard_service.LanyardError") -> http.HttpResponse:
    body = {"message": e.message, "error_code": e.error_code}
    if e.field:
        body["field"] = e.field
    return _json_response(body, status=e.status)


def _validate_body(request: http.HttpRequest, schema) -> dict:
    body = json.loads(request.body) if request.body else {}
    return common_utils.validate_data_schema(data=body, schema=schema)


def _invalid_payload(e: Exception) -> http.HttpResponse:
    return _json_response(
        {"message": "Invalid payload parameters", "data": common_utils.get_exception_message(exception=e)},
        status=400,
    )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardProfileView(views.View):
    """GET /api/lanyard/ — The company's Lanyard (created as Draft on first call), with parts and pre-fills"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.get_profile(company_id, request.user)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardBusinessView(views.View):
    """PATCH /api/lanyard/business/ — Save the Business section (trade name, phone, website also update General Info)"""

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateBusinessSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.update_business(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardTaxDetailsView(views.View):
    """PATCH /api/lanyard/tax-details/ — the type of business and what it buys for resale, for its certificates"""

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateTaxDetailsSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.update_tax_details(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardPlacesAutocompleteView(views.View):
    """GET /api/lanyard/places/autocomplete/?q=&session_token= — Business search on Google, called from our server"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        query = request.GET.get("q", "")[:120]
        session_token = request.GET.get("session_token", "")[:64]
        try:
            return _json_response(
                {"data": lanyard_service.search_places(company_id, request.user, query, session_token)}
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationsView(views.View):
    """POST /api/lanyard/locations/ — Add a location (also in Shop Locations) from a Google listing and/or an address;
    runs its checks"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.CreateLocationSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.create_location(company_id, request.user, data)}, 201)
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationView(views.View):
    """PATCH /api/lanyard/locations/<id>/ — Save a location's address, name and shop type; runs the address check"""

    def patch(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.UpdateLocationSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.update_location(company_id, request.user, location_id, data)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardLocationListingView(views.View):
    """
    POST   /api/lanyard/locations/<id>/listing/ — Link the location's Google listing and run its listing check
    DELETE /api/lanyard/locations/<id>/listing/ — Unlink it
    """

    def post(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.SetListingSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.set_listing(
                company_id, request.user, location_id, data["place_id"], data.get("session_token")
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})

    def delete(self, request: http.HttpRequest, location_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.clear_listing(company_id, request.user, location_id)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentsView(views.View):
    """POST /api/lanyard/documents/ — Upload a photo or document (multipart: type, file; location_id for photos;
    state and form for certificates, which are then read in the background); returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            location_id = request.POST.get("location_id") or None
            profile = lanyard_service.upload_document(
                company_id,
                request.user,
                request.POST.get("type", ""),
                request.FILES.get("file"),
                int(location_id) if location_id and location_id.isdigit() else None,
                form=request.POST.get("form") or None,
            )
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentView(views.View):
    """PATCH /api/lanyard/documents/<id>/ — Confirm (or correct) the fields read from a certificate"""

    def patch(self, request: http.HttpRequest, document_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.ConfirmCertificateSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            profile = lanyard_service.confirm_certificate(company_id, request.user, document_id, data)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": profile})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardDocumentFileView(views.View):
    """GET /api/lanyard/documents/<id>/file/ — A fresh short-lived link to the file"""

    def get(self, request: http.HttpRequest, document_id: int, *args: typing.Any, **kwargs: typing.Any):
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_service.document_link(company_id, request.user, document_id)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardFileView(views.View):
    """GET /api/lanyard/files/<token>/ — Development storage only: streams a file behind a signed, short-lived link
    (no JWT, so an <img> can load it). With a bucket, links go straight to the bucket instead."""

    def get(self, request: http.HttpRequest, token: str, *args: typing.Any, **kwargs: typing.Any):
        if settings.LANYARD_S3_BUCKET or not settings.LANYARD_FILE_STORE:
            raise http.Http404()
        try:
            key = lanyard_storage.key_from_local_token(token)
            data = lanyard_storage.read(key)
        except (lanyard_storage.LanyardStorageError, FileNotFoundError):
            raise http.Http404()
        response = http.HttpResponse(data, content_type=mimetypes.guess_type(key)[0] or "application/octet-stream")
        response["Cache-Control"] = "private, max-age=300"
        response["X-Content-Type-Options"] = "nosniff"
        return response


@method_decorator(csrf_exempt, name="dispatch")
class LanyardSubmitView(views.View):
    """POST /api/lanyard/submit/ — Owner or Admin sends the Lanyard for review (every part done, attest true)"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.SubmitSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.submit_profile(company_id, request.user, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardRequestReplyView(views.View):
    """POST /api/lanyard/requests/<id>/reply/ — Owner or Admin answers something our reviewer asked"""

    def post(
        self, request: http.HttpRequest, request_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.ReplyRequestSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.reply_request(company_id, request.user, request_id, data)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardSharesView(views.View):
    """GET /api/lanyard/shares/ — The brands the shop shares its Lanyard with: what, by whom, who looked, questions"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_sharing.list_shares(company_id, request.user)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardShareRevokeView(views.View):
    """POST /api/lanyard/shares/<provider_id>/revoke/ — Owner or Admin stops sharing with a brand"""

    def post(
        self, request: http.HttpRequest, provider_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            return _json_response({"data": lanyard_sharing.revoke_share(company_id, request.user, provider_id)})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardBrandQuestionReplyView(views.View):
    """POST /api/lanyard/brand-questions/<question_id>/reply/ — Owner or Admin answers a brand's question"""

    def post(
        self, request: http.HttpRequest, question_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = _validate_body(request, lanyard_schema.ReplyBrandQuestionSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_sharing.reply(company_id, request.user, question_id, data["reply"])})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


# ---------------------------------------------------------------------------------------------------------------------
# Resale certificates


def _client_ip(request: http.HttpRequest) -> str | None:
    forwarded = (request.META.get("HTTP_X_FORWARDED_FOR") or "").split(",")[0].strip()
    return forwarded or request.META.get("REMOTE_ADDR") or None


def _json_call(request: http.HttpRequest, schema, call: typing.Callable[[int, dict], dict]) -> http.HttpResponse:
    company_id, user_id, err = _auth_and_company(request)
    if err:
        return _auth_error(err)
    data: dict = {}
    if schema is not None:
        try:
            data = _validate_body(request, schema)
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
    try:
        return _json_response({"data": call(company_id, data)})
    except lanyard_service.LanyardError as e:
        return _error_response(e)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardPeopleView(views.View):
    """POST /api/lanyard/people/ — Add an owner or officer (owners and admins); returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.PersonSchema(),
            lambda company_id, data: lanyard_people.add_person(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardWebsiteCodeView(views.View):
    """POST /api/lanyard/website/code/ — Email a code to an address on the shop's website (Level 4); returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.WebsiteCodeSchema(),
            lambda company_id, data: lanyard_level4.send_code(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardWebsiteConfirmView(views.View):
    """POST /api/lanyard/website/confirm/ — Enter the emailed code; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.WebsiteConfirmSchema(),
            lambda company_id, data: lanyard_level4.confirm_code(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardEmailResendView(views.View):
    """POST /api/lanyard/email/resend/ — A new confirm link to the signed-in Owner or Admin; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request, None, lambda company_id, data: lanyard_service.resend_email_confirmation(company_id, request.user)
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardEmailConfirmView(views.View):
    """POST /api/lanyard/email/confirm/ — The confirm link's token (no sign-in: the signed token is the proof)"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        try:
            data = _validate_body(request, lanyard_schema.EmailConfirmSchema())
        except common_exceptions.ValidationSchemaException as e:
            return _invalid_payload(e)
        except json.JSONDecodeError:
            return _json_response({"message": "Invalid JSON body"}, status=400)
        try:
            return _json_response({"data": lanyard_service.confirm_email(data["token"])})
        except lanyard_service.LanyardError as e:
            return _error_response(e)


class LanyardLevelsView(views.View):
    """GET /api/lanyard/levels/ — What the levels mean: each level, its checks and what lowers it (no sign-in)"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_response({"data": lanyard_levels.public_levels()})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardPersonView(views.View):
    """
    PATCH  /api/lanyard/people/<id>/ — Change an owner or officer
    DELETE /api/lanyard/people/<id>/ — Remove them
    """

    def patch(self, request: http.HttpRequest, person_id: int, *args: typing.Any, **kwargs: typing.Any):
        return _json_call(
            request,
            lanyard_schema.PersonSchema(),
            lambda company_id, data: lanyard_people.update_person(company_id, request.user, person_id, data),
        )

    def delete(self, request: http.HttpRequest, person_id: int, *args: typing.Any, **kwargs: typing.Any):
        return _json_call(
            request, None, lambda company_id, data: lanyard_people.remove_person(company_id, request.user, person_id)
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardFactsView(views.View):
    """PATCH /api/lanyard/facts/ — What you do: business type, segments, services, where it sells, stock; returns the
    profile"""

    def patch(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.FactsSchema(),
            lambda company_id, data: lanyard_facts.set_facts(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardChannelsView(views.View):
    """
    GET /api/lanyard/channels/ — Where the business sells online
    PUT /api/lanyard/channels/ — Replace the list; returns the profile
    """

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            None,
            lambda company_id, data: {
                "channels": lanyard_channels.payload(lanyard_service.get_or_create_profile(company_id, request.user))
            },
        )

    def put(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.ChannelsSchema(),
            lambda company_id, data: lanyard_channels.save_channels(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardRelatedView(views.View):
    """POST /api/lanyard/related/ — Declare a related business by legal name and EIN; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.RelatedSchema(),
            lambda company_id, data: lanyard_links.declare(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardRelatedItemView(views.View):
    """DELETE /api/lanyard/related/<id>/ — Take back a business this shop declared; returns the profile"""

    def delete(self, request: http.HttpRequest, link_id: int, *args: typing.Any, **kwargs: typing.Any):
        return _json_call(
            request, None, lambda company_id, data: lanyard_links.remove(company_id, request.user, link_id)
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardRelatedDecideView(views.View):
    """POST /api/lanyard/related/<id>/confirm/ or /decline/ — Answer another business that says it is related"""

    confirm = True

    def post(self, request: http.HttpRequest, link_id: int, *args: typing.Any, **kwargs: typing.Any):
        return _json_call(
            request,
            None,
            lambda company_id, data: lanyard_links.decide(company_id, request.user, link_id, self.confirm),
        )


class LanyardControlOptionsView(views.View):
    """GET /api/lanyard/control/options/ — "Confirm you run this business": the domain, the live code, a call asked"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, None, lambda company_id, data: lanyard_control.get_options(company_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class LanyardControlStartView(views.View):
    """POST /api/lanyard/control/start/ {method: "domain_email", local_part} — email a code; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.ControlStartSchema(),
            lambda company_id, data: lanyard_control.start(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardControlVerifyView(views.View):
    """POST /api/lanyard/control/verify/ {code} — enter the code; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.ControlVerifySchema(),
            lambda company_id, data: lanyard_control.verify(company_id, request.user, data),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardControlHelpView(views.View):
    """POST /api/lanyard/control/help/ {phone?, note?} — ask our team to call; returns the profile"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.ControlHelpSchema(),
            lambda company_id, data: lanyard_control.request_call(company_id, request.user, data),
        )


class LanyardCertificatesView(views.View):
    """GET /api/lanyard/certificates/ — every resale certificate the shop has signed (or is signing by hand)"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request, None, lambda company_id, data: lanyard_certificates.list_certificates(company_id, request.user)
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardCertificatePreviewView(views.View):
    """POST /api/lanyard/certificates/preview/ {provider_id} — the certificates to sign for a supplier (as drafts),
    what can't be covered yet and why, and what is already signed"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.CertificatePreviewSchema(),
            lambda company_id, data: lanyard_certificates.preview(company_id, request.user, data["provider_id"]),
        )


@method_decorator(csrf_exempt, name="dispatch")
class LanyardCertificateSignView(views.View):
    """POST /api/lanyard/certificates/sign/ {certificate_ids, accept, name, title} — sign drafts. Owners and admins;
    409 permit_not_verified while a state's permit is still being checked"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.SignCertificatesSchema(),
            lambda company_id, data: lanyard_certificates.sign(
                company_id, request.user, data, _client_ip(request), request.META.get("HTTP_USER_AGENT")
            ),
        )


class LanyardCertificatePdfView(views.View):
    """GET /api/lanyard/certificates/<id>/pdf/ — the certificate (a draft is rendered unsigned)"""

    def get(
        self, request: http.HttpRequest, certificate_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            pdf, file_name = lanyard_certificates.certificate_pdf(company_id, request.user, certificate_id)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        response = http.HttpResponse(pdf, content_type="application/pdf")
        response["Content-Disposition"] = 'inline; filename="{}"'.format(file_name)
        return response


@method_decorator(csrf_exempt, name="dispatch")
class LanyardCertificateRevokeView(views.View):
    """POST /api/lanyard/certificates/<id>/revoke/ — withdraw a current certificate (Owner/Admin); the brand is told"""

    def post(
        self, request: http.HttpRequest, certificate_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        company_id, user_id, err = _auth_and_company(request)
        if err:
            return _auth_error(err)
        try:
            data = lanyard_certificates.revoke(company_id, request.user, certificate_id)
        except lanyard_service.LanyardError as e:
            return _error_response(e)
        return _json_response({"data": data})


@method_decorator(csrf_exempt, name="dispatch")
class LanyardCertificateSignedCopyView(views.View):
    """POST /api/lanyard/certificates/<id>/signed-copy/ (multipart: file) — the hand-signed copy of a form that
    doesn't take e-signatures"""

    def post(
        self, request: http.HttpRequest, certificate_id: int, *args: typing.Any, **kwargs: typing.Any
    ) -> http.HttpResponse:
        return _json_call(
            request,
            None,
            lambda company_id, data: lanyard_certificates.upload_signed_copy(
                company_id, request.user, certificate_id, request.FILES.get("file")
            ),
        )


# ---------------------------------------------------------------------------------------------------------------------
# Connections and trade history (step 4)


def _connections_payload(company_id: int, user) -> dict:
    return {
        **lanyard_trade.connections(company_id),
        "email": lanyard_email.email_payload(company_id),
        "can_edit": lanyard_service.can_edit(user, company_id),
    }


class LanyardConnectionsView(views.View):
    """GET /api/lanyard/connections/ — distributors, direct brands and the connected mailbox"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, None, lambda company_id, data: _connections_payload(company_id, request.user))


@method_decorator(csrf_exempt, name="dispatch")
class LanyardEmailConnectView(views.View):
    """POST /api/lanyard/email/connect/ — Owner or Admin: the Google consent URL to connect Gmail (read-only)"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, None, lambda company_id, data: lanyard_email.start_connect(company_id, request.user))


class LanyardEmailCallbackView(views.View):
    """GET /api/lanyard/email/google/callback/ — Google's redirect after consent (no JWT: the signed state says who).
    Always redirects back to Settings > Lanyard > Connections with the outcome."""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        target = lanyard_email.finish_connect(
            request.GET.get("code"), request.GET.get("state"), request.GET.get("error")
        )
        return http.HttpResponseRedirect(target)


@method_decorator(csrf_exempt, name="dispatch")
class LanyardEmailDisconnectView(views.View):
    """POST /api/lanyard/email/disconnect/ — Owner or Admin disconnects the mailbox, optionally deleting what we found"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(
            request,
            lanyard_schema.EmailDisconnectSchema(),
            lambda company_id, data: lanyard_email.disconnect(
                company_id, request.user, data.get("delete_history", False)
            ),
        )


class LanyardEmailSendersView(views.View):
    """GET /api/lanyard/email/senders/ — the supplier senders we read and what we found"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, None, lambda company_id, data: lanyard_email.senders(company_id))


@method_decorator(csrf_exempt, name="dispatch")
class LanyardEmailSenderExcludeView(views.View):
    """POST /api/lanyard/email/senders/exclude/ — Owner or Admin stops reading a sender ({sender, include?})"""

    def post(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        def call(company_id: int, data: dict) -> dict:
            if data.get("include"):
                return lanyard_email.include_sender(company_id, request.user, data["sender"])
            return lanyard_email.exclude_sender(company_id, request.user, data["sender"])

        return _json_call(request, lanyard_schema.EmailSenderSchema(), call)


class LanyardTradeView(views.View):
    """GET /api/lanyard/trade/ — trade history per supplier and the Level 3 proof"""

    def get(self, request: http.HttpRequest, *args: typing.Any, **kwargs: typing.Any) -> http.HttpResponse:
        return _json_call(request, None, lambda company_id, data: lanyard_trade.history(company_id))
