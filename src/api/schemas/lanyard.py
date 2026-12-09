import datetime

from marshmallow import Schema, fields, validate

ENTITY_TYPES = ["sole_proprietor", "llc", "corporation", "partnership"]


class UpdateBusinessSchema(Schema):
    trade_name = fields.String(required=False, validate=validate.Length(min=1, max=255))
    legal_name = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    entity_type = fields.String(required=False, allow_none=True, validate=validate.OneOf(ENTITY_TYPES))
    # Sent only when the shop types a new one (the app shows just the last 4); the service checks it is 9 digits.
    ein = fields.String(required=False, allow_none=True, validate=validate.Length(max=16))
    registration_state = fields.String(required=False, allow_none=True, validate=validate.Length(max=8))
    founded_year = fields.Integer(
        required=False, allow_none=True, validate=validate.Range(min=1800, max=datetime.date.today().year)
    )
    website = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    phone = fields.String(required=False, allow_none=True, validate=validate.Length(max=32))
    main_contact_id = fields.Integer(required=False, allow_none=True)
    ap_email = fields.Email(required=False, allow_none=True)
    # Names the business also trades as (DBA); the service keeps up to 5.
    dba_names = fields.List(fields.String(validate=validate.Length(max=255)), required=False, allow_none=True)


class SetListingSchema(Schema):
    place_id = fields.String(required=True, validate=validate.Length(min=1, max=255))
    session_token = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))


LOCATION_TYPES = ["shop_bays", "mobile", "retail", "online"]


class UpdateLocationSchema(Schema):
    label = fields.String(required=False, allow_none=True, validate=validate.Length(max=100))
    address1 = fields.String(required=False, validate=validate.Length(max=255))
    address2 = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    city = fields.String(required=False, validate=validate.Length(max=128))
    state = fields.String(required=False, validate=validate.Length(max=8))
    postal_code = fields.String(required=False, validate=validate.Length(max=16))
    location_type = fields.String(required=False, allow_none=True, validate=validate.OneOf(LOCATION_TYPES))


class CreateLocationSchema(UpdateLocationSchema):
    """From a Google listing (place_id), an address, or both: typed fields win over the listing's."""

    place_id = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    session_token = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))


class ConfirmCertificateSchema(Schema):
    """What the shop confirms on its certificate. Dates are YYYY-MM-DD; the service checks them."""

    document_title = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    purchaser_name = fields.String(required=True, allow_none=True, validate=validate.Length(max=255))
    purchaser_address = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    permit_number = fields.String(required=True, allow_none=True, validate=validate.Length(max=64))
    signed_by = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))
    signed_on = fields.String(required=False, allow_none=True, validate=validate.Length(max=10))
    valid_until = fields.String(required=False, allow_none=True, validate=validate.Length(max=10))


class SubmitSchema(Schema):
    """The shop confirms it may act for the business and that the details are true."""

    attest = fields.Boolean(required=True)


class UpdateTaxDetailsSchema(Schema):
    """What every resale certificate says about the shop (empty means our default)."""

    business_type = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))
    items_description = fields.String(required=False, allow_none=True, validate=validate.Length(max=500))


class ReplyRequestSchema(Schema):
    """The shop answers something our reviewer asked."""

    reply = fields.String(required=True, validate=validate.Length(min=1, max=4000))


class ReplyBrandQuestionSchema(Schema):
    """POST /api/lanyard/brand-questions/<id>/reply/: the shop's answer to a brand's question."""

    reply = fields.String(required=True, validate=validate.Length(min=1, max=4000))


class SettleCheckSchema(Schema):
    """A reviewer settles one check: Verified, Failed (note_to_shop required, the shop sees it), reopen, or not_needed
    (a dropship store's photos, with a reason the shop sees)."""

    action = fields.String(required=True, validate=validate.OneOf(["verify", "fail", "reopen", "not_needed"]))
    note_to_shop = fields.String(required=False, allow_none=True, validate=validate.Length(max=2000))
    note_internal = fields.String(required=False, allow_none=True, validate=validate.Length(max=4000))


class AskShopSchema(Schema):
    """A reviewer asks the shop for one thing, about one check where there is one."""

    message = fields.String(required=True, validate=validate.Length(min=1, max=2000))
    check_id = fields.Integer(required=False, allow_none=True)


class DecideFlagSchema(Schema):
    """A reviewer clears or confirms a risk flag. Confirm says what it does: fail the related check (note_to_shop
    required, never naming the other account) or close the profile. A note for the team is always required."""

    action = fields.String(required=True, validate=validate.OneOf(["clear", "confirm"]))
    outcome = fields.String(required=False, allow_none=True, validate=validate.OneOf(["fail_check", "close"]))
    note = fields.String(required=True, validate=validate.Length(min=1, max=4000))
    note_to_shop = fields.String(required=False, allow_none=True, validate=validate.Length(max=2000))


class NotVerifiedSchema(Schema):
    note = fields.String(required=False, allow_none=True, validate=validate.Length(max=2000))


class UpdateCertificateTemplateSchema(Schema):
    name = fields.String(required=False, validate=validate.Length(min=1, max=128))
    statement_text = fields.String(required=False, validate=validate.Length(max=4000))
    validity_rule = fields.Dict(required=False)
    accepts_electronic_signature = fields.Boolean(required=False)
    active = fields.Boolean(required=False)
    notes = fields.String(required=False, allow_none=True, validate=validate.Length(max=2000))


class CertificatePreviewSchema(Schema):
    provider_id = fields.Integer(required=True)


class SignCertificatesSchema(Schema):
    certificate_ids = fields.List(fields.Integer(), required=True, validate=validate.Length(min=1, max=20))
    accept = fields.Boolean(required=True)
    name = fields.String(required=True, validate=validate.Length(min=2, max=128))
    title = fields.String(required=True, validate=validate.Length(min=2, max=128))


class EmailDisconnectSchema(Schema):
    delete_history = fields.Boolean(required=False, load_default=False)


class EmailSenderSchema(Schema):
    sender = fields.String(required=True, validate=validate.Length(min=3, max=255))
    include = fields.Boolean(required=False, load_default=False)


class PersonSchema(Schema):
    """An owner or officer (Lanyard People). Partial on PATCH; the service checks the rules (25-100%, total 100)."""

    full_name = fields.String(required=False, validate=validate.Length(max=128))
    title = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))
    is_owner = fields.Boolean(required=False)
    is_officer = fields.Boolean(required=False)
    ownership_percent = fields.Integer(required=False, allow_none=True, strict=True)
    email = fields.String(required=False, allow_none=True, validate=validate.Length(max=254))


class SegmentSchema(Schema):
    segment = fields.String(required=True, validate=validate.Length(max=32))
    share_pct = fields.Integer(required=True, strict=True)


class FactsSchema(Schema):
    """What you do (CR-2 / CR-11): the keys given are saved; the service checks the values and that shares add to 100."""

    business_type = fields.String(required=False, validate=validate.Length(max=32))
    segments = fields.List(fields.Nested(SegmentSchema), required=False, validate=validate.Length(max=10))
    services = fields.List(fields.String(validate=validate.Length(max=32)), required=False)
    sales_channels = fields.List(fields.String(validate=validate.Length(max=32)), required=False)
    fulfillment = fields.String(required=False, allow_none=True, validate=validate.Length(max=32))


class ChannelSchema(Schema):
    id = fields.Integer(required=False, allow_none=True, strict=True)
    kind = fields.String(required=True, validate=validate.Length(max=16))
    url = fields.String(required=True, validate=validate.Length(max=500))
    seller_name = fields.String(required=False, allow_none=True, validate=validate.Length(max=200))
    seller_id = fields.String(required=False, allow_none=True, validate=validate.Length(max=100))
    is_primary = fields.Boolean(required=False, load_default=False)


class ChannelsSchema(Schema):
    """Where the business sells online: the whole list (CR-11)."""

    channels = fields.List(fields.Nested(ChannelSchema), required=True)


class RelatedSchema(Schema):
    """A related business, declared by legal name and EIN (CR-11)."""

    legal_name = fields.String(required=True, validate=validate.Length(max=200))
    ein = fields.String(required=True, validate=validate.Length(max=16))
    relation = fields.String(required=True, validate=validate.Length(max=24))


class ControlStartSchema(Schema):
    """Confirm you run this business: the part before the @ at the business's own domain (domain_email), or a text or
    call to the number on the Google listing (listed_phone)."""

    method = fields.String(required=True, validate=validate.OneOf(["domain_email", "listed_phone"]))
    local_part = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))
    channel = fields.String(required=False, allow_none=True, validate=validate.OneOf(["sms", "call"]))


class ControlVerifySchema(Schema):
    code = fields.String(required=True, validate=validate.Length(max=12))


class ControlHelpSchema(Schema):
    """Ask our team to call instead."""

    phone = fields.String(required=False, allow_none=True, validate=validate.Length(max=40))
    note = fields.String(required=False, allow_none=True, validate=validate.Length(max=500))


class DecideChannelSchema(Schema):
    """A reviewer verifies, fails (note_to_shop required, the shop sees it) or reopens an online channel."""

    action = fields.String(required=True, validate=validate.OneOf(["verify", "fail", "reopen"]))
    note_to_shop = fields.String(required=False, allow_none=True, validate=validate.Length(max=200))
    note_internal = fields.String(required=False, allow_none=True, validate=validate.Length(max=4000))


class WebsiteCodeSchema(Schema):
    """Level 4: an address on the shop's website domain to send the code to."""

    email = fields.String(required=True, validate=validate.Length(max=254))


class WebsiteConfirmSchema(Schema):
    """Level 4: the code the shop got by email."""

    code = fields.String(required=True, validate=validate.Length(max=12))


class EmailConfirmSchema(Schema):
    """Level 1: the token from the confirm link."""

    token = fields.String(required=True, validate=validate.Length(min=1, max=512))
