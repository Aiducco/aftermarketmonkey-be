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
