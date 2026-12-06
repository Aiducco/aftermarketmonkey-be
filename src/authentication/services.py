import datetime
import logging

import jwt
from django import http
from django.conf import settings
from django.contrib.auth import authenticate
from django.contrib.auth import models as auth_models
from django.contrib.auth.hashers import check_password
from django.db import transaction

from common import utils as common_utils
from src import enums as src_enums
from src import models as src_models
from src.api.services import inventory_access as inventory_access_services
from src.authentication import exceptions as authentication_exceptions

_LOG_PREFIX = "[AUTHENTICATION-SERVICE]"

logger = logging.getLogger(__name__)


def decode_jwt_token(token: str) -> dict:
    try:
        return jwt.decode(
            jwt=token,
            key=settings.JWT_SECRET,
            algorithms=["HS256"],
        )
    except jwt.PyJWTError as e:
        msg = "Unable to decode JWT token (token={}). Error: {}".format(
            token, common_utils.get_exception_message(exception=e)
        )
        logger.exception("{} {}.".format(_LOG_PREFIX, msg))
        raise authentication_exceptions.InvalidJWTTokenError(msg)


def _is_brand_user(company_id) -> bool:
    # Navigation-only flag (the brand-portal APIs re-check server-side). Never let it break login.
    if company_id is None:
        return False
    try:
        with transaction.atomic():  # a savepoint: a failed query must not abort the caller's transaction
            return src_models.DirectBrand.objects.filter(brand_company_id=company_id).exists()
    except Exception:
        logger.exception("{} Unable to resolve is_brand_user (company_id={}).".format(_LOG_PREFIX, company_id))
        return False


def create_jwt_token(user: auth_models.User) -> str:
    company_id = None
    is_company_admin = False
    try:
        profile = user.profile
        company_id = profile.company_id
        is_company_admin = getattr(profile, "is_company_admin", False)
    except src_models.UserProfile.DoesNotExist:
        pass
    return jwt.encode(
        payload={
            "user_id": user.id,
            "email": user.email,
            "first_name": user.first_name,
            "last_name": user.last_name,
            "company_id": company_id,
            "is_company_admin": is_company_admin,
            # Django's own platform-wide staff flag -- gates the staff-only admin panel on the
            # frontend. Independent of is_company_admin (per-company role) above.
            "is_staff": user.is_staff,
            # ShopMonkey inventory sync's nav gate (contract.md Decision 7): router.beforeEach
            # needs a synchronous read, same constraint is_company_admin/is_staff above already
            # solve this way -- an endpoint would mean async-gating every navigation. Accepted
            # consequence: flipping this flag needs a re-login within the 12-hour token life; the
            # real backstop is the backend's own feature_not_available 403 on the API itself.
            # Plan (Inventory Management) or the per-company flag -- see inventory_access.
            "has_shopmonkey_inventory_sync": inventory_access_services.company_has_inventory_access(company_id),
            "is_brand_user": _is_brand_user(company_id),
            "exp": datetime.datetime.utcnow() + datetime.timedelta(hours=12),
        },
        key=settings.JWT_SECRET,
        algorithm="HS256",
    )


def login_user(email: str, password: str) -> dict:
    try:
        user = authenticate(
            username=email,
            password=password,
        )
    except Exception as e:
        msg = "Unable to authenticate user (email={}). Error: {}".format(
            email, common_utils.get_exception_message(exception=e)
        )
        logger.exception("{} {}.".format(_LOG_PREFIX, msg))
        raise e
    is_company_admin = False
    try:
        is_company_admin = user.profile.is_company_admin
    except (src_models.UserProfile.DoesNotExist, AttributeError):
        pass
    return {
        "user_id": user.id,
        "access_token": create_jwt_token(user=user),
        "is_company_admin": is_company_admin,
        "is_staff": user.is_staff,
    }


def user_change_password(user: auth_models.User, current_password: str, new_password: str) -> None:
    if not check_password(current_password, user.password):
        raise authentication_exceptions.UserCurrentPasswordDoesNotMatchError(
            "User (id={}) current password does not match".format(user.id)
        )

    user.set_password(raw_password=new_password)
    user.save(update_fields=["password"])


def logout_user(user_token: str) -> None:
    return
