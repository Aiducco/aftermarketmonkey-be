"""Private file storage for Lanyard documents (certificates, IRS letters, shop photos).

Two backends behind one interface:
- S3-compatible bucket (settings.LANYARD_S3_BUCKET set): private objects, read through presigned GET links that
  expire in minutes. Works with AWS S3, Cloudflare R2, Backblaze B2 or MinIO via LANYARD_S3_ENDPOINT_URL.
- Local folder (settings.LANYARD_FILE_STORE set, for development): files on disk, read through a signed, short-lived
  link to LanyardFileView, because an <img> tag cannot send our JWT.
With neither set, `is_configured()` is False and uploads are refused with a clear message.
"""

import logging
import pathlib

from django.conf import settings
from django.core import signing

logger = logging.getLogger(__name__)

LINK_TTL_SECONDS = 300
_SIGNING_SALT = "lanyard.file"


class LanyardStorageError(Exception):
    pass


def _bucket() -> str:
    return getattr(settings, "LANYARD_S3_BUCKET", "") or ""


def _local_root() -> pathlib.Path | None:
    root = getattr(settings, "LANYARD_FILE_STORE", "") or ""
    return pathlib.Path(root) if root else None


def is_configured() -> bool:
    return bool(_bucket() or _local_root())


def _s3_client():
    import boto3  # Imported here so environments without uploads never load it.

    return boto3.client(
        "s3",
        endpoint_url=getattr(settings, "LANYARD_S3_ENDPOINT_URL", "") or None,
        region_name=getattr(settings, "LANYARD_S3_REGION", "") or None,
        aws_access_key_id=getattr(settings, "LANYARD_S3_ACCESS_KEY_ID", "") or None,
        aws_secret_access_key=getattr(settings, "LANYARD_S3_SECRET_ACCESS_KEY", "") or None,
    )


def _local_path(key: str) -> pathlib.Path:
    root = _local_root().resolve()
    path = (root / key).resolve()
    if root not in path.parents:
        raise LanyardStorageError("Invalid file key")
    return path


def put(key: str, data: bytes, content_type: str) -> None:
    if _bucket():
        try:
            _s3_client().put_object(Bucket=_bucket(), Key=key, Body=data, ContentType=content_type)
        except Exception as e:  # botocore raises several unrelated types; all mean the same to the shop.
            logger.exception("Lanyard upload to S3 failed for %s", key)
            raise LanyardStorageError("We couldn't store that file. Please try again.") from e
        return
    if _local_root() is None:
        raise LanyardStorageError("File uploads aren't set up yet")
    path = _local_path(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def read(key: str) -> bytes:
    if _bucket():
        return _s3_client().get_object(Bucket=_bucket(), Key=key)["Body"].read()
    return _local_path(key).read_bytes()


def link(key: str, file_name: str | None, ttl: int = LINK_TTL_SECONDS) -> str | None:
    """A link that shows the file inline for `ttl` seconds, or None when storage is not set up."""
    if _bucket():
        params = {"Bucket": _bucket(), "Key": key}
        if file_name:
            params["ResponseContentDisposition"] = 'inline; filename="{}"'.format(file_name.replace('"', ""))
        try:
            return _s3_client().generate_presigned_url("get_object", Params=params, ExpiresIn=ttl)
        except Exception:
            logger.exception("Lanyard presign failed for %s", key)
            return None
    if _local_root() is None:
        return None
    token = signing.dumps({"k": key}, salt=_SIGNING_SALT)
    base = (getattr(settings, "LANYARD_FILE_BASE_URL", "") or "").rstrip("/")
    return "{}/api/lanyard/files/{}/".format(base, token)


def key_from_local_token(token: str, ttl: int = LINK_TTL_SECONDS) -> str:
    """The file key in a local link, if it is ours and fresh; raises LanyardStorageError otherwise."""
    try:
        return signing.loads(token, salt=_SIGNING_SALT, max_age=ttl)["k"]
    except (signing.BadSignature, KeyError, TypeError) as e:
        raise LanyardStorageError("This link has expired") from e
