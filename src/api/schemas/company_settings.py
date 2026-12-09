from marshmallow import Schema, fields, validate


class UpdateProfileSchema(Schema):
    first_name = fields.String(required=False, validate=validate.Length(min=1, max=150))
    last_name = fields.String(required=False, validate=validate.Length(min=1, max=150))
    email = fields.Email(required=False)


class UpdateCompanySettingsSchema(Schema):
    name = fields.String(required=False, validate=validate.Length(max=255))
    business_type = fields.List(fields.String(validate=validate.Length(max=64)), required=False)
    country = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))
    state_province = fields.String(required=False, allow_none=True, validate=validate.Length(max=128))
    city = fields.String(required=False, allow_none=True, validate=validate.Length(max=128))
    postal_code = fields.String(required=False, allow_none=True, validate=validate.Length(max=32))
    tax_id = fields.String(required=False, allow_none=True, validate=validate.Length(max=64))
    # Shared with Lanyard's Business section.
    phone = fields.String(required=False, allow_none=True, validate=validate.Length(max=32))
    website = fields.String(required=False, allow_none=True, validate=validate.Length(max=255))


class AddCompanyUserSchema(Schema):
    email = fields.Email(required=True)
    first_name = fields.String(required=True, validate=validate.Length(min=1, max=150))
    last_name = fields.String(required=True, validate=validate.Length(min=1, max=150))
    password = fields.String(required=True, validate=validate.Length(min=8))
    is_company_admin = fields.Boolean(required=False, load_default=False)
    # Multi-spaces companies only; not read for the others.
    space_ids = fields.List(fields.Integer(), required=False, load_default=None)


class SetCompanyUserSpacesSchema(Schema):
    space_ids = fields.List(fields.Integer(), required=True)


class UpdateCompanyUserRoleSchema(Schema):
    is_company_admin = fields.Boolean(required=True)


class ResetCompanyUserPasswordSchema(Schema):
    new_password = fields.String(required=True, validate=validate.Length(min=8))
