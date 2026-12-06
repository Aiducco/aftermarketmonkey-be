from marshmallow import Schema, fields, validate


class RequestAccessSchema(Schema):
    """POST /api/direct-brands/<provider_id>/request-access/: optional consent to share the Lanyard with the brand,
    and a note to it (kept with the share). An empty body asks without sharing."""

    share = fields.Boolean(required=False, load_default=False)
    message = fields.String(required=False, allow_none=True, validate=validate.Length(max=1000))


class AskShopSchema(Schema):
    """POST /api/brand-portal/requests/<id>/ask/: the brand's question to the shop."""

    message = fields.String(required=True, validate=validate.Length(min=1, max=2000))


class DealerAccountSchema(Schema):
    """POST /api/brand-portal/requests/<id>/approve/ and PATCH /api/brand-portal/requests/<id>/: the shop's account
    number at the brand. Required; trimmed by the service, which refuses a blank value."""

    dealer_account_number = fields.String(required=True, validate=validate.Length(min=1, max=64))


class DecisionReasonSchema(Schema):
    """POST /api/brand-portal/requests/<id>/decline/ and /revoke/."""

    reason = fields.String(required=False, allow_none=True, validate=validate.Length(max=500))


class ActivityQuerySchema(Schema):
    """GET /api/brand-portal/activity/ query: YYYY-MM-DD, UTC, inclusive."""

    # "from" is a Python keyword, so the attribute is renamed but the wire name stays "from".
    from_date = fields.Date(required=False, format="%Y-%m-%d", data_key="from")
    to_date = fields.Date(required=False, format="%Y-%m-%d", data_key="to")
