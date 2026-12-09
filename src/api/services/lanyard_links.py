"""
CR-11, related businesses: one EIN is one profile, so a separate company with the same owners (or a parent or a
subsidiary) gets its own Lanyard, linked to this one.

The shop declares the other business by its legal name and EIN. We match the EIN on ein_hash and never tell the shop
whether a profile has it: the answer is always "Sent". When one does, its Owners and Admins are emailed and confirm or
decline. Brands see "Related to X" only once it is confirmed, on both profiles.

Suggestions from the registry's officers (CR-9) come later; only declared links for now.
"""

import logging
import re
import threading

from django.conf import settings
from django.contrib.auth import models as auth_models
from django.db import close_old_connections, transaction
from django.utils import timezone

from src import enums as src_enums
from src import models as src_models
from src.api.services import lanyard, lanyard_flags
from src.integrations.services import notifications

logger = logging.getLogger(__name__)

LanyardError = lanyard.LanyardError
Link = src_models.LanyardProfileLink

RELATIONS = [Link.RELATION_SAME_OWNERS, Link.RELATION_PARENT_SUBSIDIARY]
RELATION_LABELS = {
    Link.RELATION_SAME_OWNERS: "Same owners",
    Link.RELATION_PARENT_SUBSIDIARY: "Parent or subsidiary",
}
MAX_LINKS = 10
EVENT_LINK_DECLARED = "related_declared"
EVENT_LINK_CONFIRMED = "related_confirmed"
EVENT_LINK_DECLINED = "related_declined"
EVENT_LINK_REMOVED = "related_removed"
_DIGITS = re.compile(r"\D")


def _company_name(profile: src_models.LanyardProfile) -> str:
    return profile.company.name or profile.legal_name or "A business"


def payload(profile: src_models.LanyardProfile) -> dict:
    """What the shop sees: the businesses it declared (a confirmed one by its name on Lanyard), and requests from
    others to confirm."""
    declared = []
    for link in profile.links.select_related("related_profile__company").order_by("created_at", "id"):
        confirmed = link.status == Link.STATUS_CONFIRMED
        declared.append(
            {
                "id": link.id,
                "declared_name": link.declared_name,
                "ein_last4": link.ein_last4,
                "relation": link.relation,
                # Pending and declined read the same to the declaring shop: never whether a profile has the EIN.
                "status": Link.STATUS_CONFIRMED if confirmed else Link.STATUS_PENDING,
                "related_name": _company_name(link.related_profile) if confirmed else None,
                "created_at": link.created_at.isoformat(),
                "confirmed_at": link.confirmed_at.isoformat() if confirmed and link.confirmed_at else None,
            }
        )
    incoming = [
        {
            "id": link.id,
            "from_name": _company_name(link.profile),
            "relation": link.relation,
            "status": link.status,
            "created_at": link.created_at.isoformat(),
        }
        for link in profile.incoming_links.select_related("profile__company")
        .exclude(status=Link.STATUS_DECLINED)
        .order_by("created_at", "id")
    ]
    return {"declared": declared, "incoming": incoming}


def confirmed_names(profile: src_models.LanyardProfile) -> list[dict]:
    """The related businesses brands see: confirmed links either way."""
    rows = []
    for link in profile.links.filter(status=Link.STATUS_CONFIRMED).select_related("related_profile__company"):
        rows.append({"name": _company_name(link.related_profile), "relation": link.relation})
    for link in profile.incoming_links.filter(status=Link.STATUS_CONFIRMED).select_related("profile__company"):
        rows.append({"name": _company_name(link.profile), "relation": link.relation})
    return rows


def declare(company_id: int, user: auth_models.User, data: dict) -> dict:
    """POST lanyard/related/: legal name, EIN and relation. Always answers the same way."""
    lanyard.require_editor(user, company_id)
    name = (data.get("legal_name") or "").strip()[:200]
    if not name:
        raise LanyardError(
            "Enter the other business's legal name", lanyard.ERROR_INVALID_FIELD, 400, field="legal_name"
        )
    digits = _DIGITS.sub("", data.get("ein") or "")
    if len(digits) != 9:
        raise LanyardError("Enter the 9-digit EIN", lanyard.ERROR_INVALID_FIELD, 400, field="ein")
    if data.get("relation") not in RELATIONS:
        raise LanyardError("Pick how it's related", lanyard.ERROR_INVALID_FIELD, 400, field="relation")
    hashed = lanyard_flags.ein_hash(digits)
    if not hashed:
        raise LanyardError("Related businesses aren't set up yet", lanyard.ERROR_NOT_CONFIGURED, 503)
    profile = lanyard.get_or_create_profile(company_id, user)
    if profile.ein_hash and profile.ein_hash == hashed:
        raise LanyardError(
            "That's your own EIN. One EIN is one business: add its other locations in Locations instead.",
            lanyard.ERROR_INVALID_FIELD,
            400,
            field="ein",
        )
    if profile.links.count() >= MAX_LINKS:
        raise LanyardError(
            "Add up to {} related businesses".format(MAX_LINKS), lanyard.ERROR_INVALID_FIELD, 400, field="ein"
        )
    if profile.links.filter(ein_hash=hashed).exists():
        raise LanyardError("You've already added this business", lanyard.ERROR_INVALID_FIELD, 400, field="ein")
    related = src_models.LanyardProfile.objects.filter(ein_hash=hashed).exclude(id=profile.id).order_by("id").first()
    with transaction.atomic():
        link = Link.objects.create(
            profile=profile,
            related_profile=related,
            declared_name=name,
            ein_hash=hashed,
            ein_last4=digits[-4:],
            relation=data["relation"],
            created_by=user,
        )
        lanyard.log_event(profile, user, EVENT_LINK_DECLARED, link_id=link.id, matched=related is not None)
        if related is not None:
            link_id = link.id
            transaction.on_commit(lambda: _email_request_in_background(link_id))
    return lanyard.profile_payload(profile, user)


def remove(company_id: int, user: auth_models.User, link_id: int) -> dict:
    """DELETE lanyard/related/<id>/: the declaring shop takes a link back."""
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    link = profile.links.filter(id=link_id).first()
    if link is None:
        raise LanyardError("Not found", lanyard.ERROR_NOT_FOUND, 404)
    with transaction.atomic():
        link.delete()
        lanyard.log_event(profile, user, EVENT_LINK_REMOVED, link_id=link_id)
    return lanyard.profile_payload(profile, user)


def decide(company_id: int, user: auth_models.User, link_id: int, confirm: bool) -> dict:
    """POST lanyard/related/<id>/confirm/ or decline/: an Owner or Admin of the other business answers."""
    lanyard.require_editor(user, company_id)
    profile = lanyard.get_or_create_profile(company_id, user)
    with transaction.atomic():
        link = profile.incoming_links.select_for_update().filter(id=link_id).first()
        if link is None:
            raise LanyardError("Not found", lanyard.ERROR_NOT_FOUND, 404)
        link.status = Link.STATUS_CONFIRMED if confirm else Link.STATUS_DECLINED
        link.confirmed_by = user if confirm else None
        link.confirmed_at = timezone.now() if confirm else None
        link.save(update_fields=["status", "confirmed_by", "confirmed_at"])
        event = EVENT_LINK_CONFIRMED if confirm else EVENT_LINK_DECLINED
        lanyard.log_event(profile, user, event, link_id=link.id)
        lanyard.log_event(link.profile, user, event, link_id=link.id)
    return lanyard.profile_payload(profile, user)


def _email_request_in_background(link_id: int) -> None:
    if not lanyard.SEND_IN_THREAD:
        _email_request(link_id)
        return
    threading.Thread(target=_email_request, args=(link_id,), daemon=True).start()


def _email_request(link_id: int) -> None:
    """Asks the other business's Owners and Admins to confirm."""
    try:
        link = Link.objects.select_related("profile__company", "related_profile__company").get(id=link_id)
        company = link.related_profile.company
        url = "{}/settings/lanyard?section=what-you-do".format(settings.FRONTEND_BASE_URL.rstrip("/"))
        lines = [
            "{} says it is related to {} ({}).".format(
                _company_name(link.profile), company.name, RELATION_LABELS[link.relation].lower()
            ),
            "If that's right, confirm it in your Lanyard. Brands you share with will then see the two are related.",
            "If it isn't, decline it; we won't tell them why.",
        ]
        notifications.send_company_users_email(
            company,
            src_enums.NotificationEmailType.LANYARD_SHOP_UPDATE,
            {
                "subject": "Is {} related to {}?".format(_company_name(link.profile), company.name),
                "lines": lines,
                "button": "Answer in Lanyard",
                "app_url": url,
            },
            admins_only=True,
        )
    except Exception:
        logger.exception("Lanyard related-business email failed for link %s", link_id)
    finally:
        close_old_connections()
