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
