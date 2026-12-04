"""
File store for the files a direct brand sends us (Demon: price list, fitment workbooks, stock).

Two backends behind one interface, chosen by ``settings.DIRECT_BRANDS_FILE_STORE``:
- ``"sftp"``: the house company's folder ``uploads/<slug>/`` on the shared relay (the same host the S&B relay
  client uses; credentials are the house connection's ``credentials["feed"]`` ``sftp_user`` / ``sftp_password``,
  passed in by the caller);
- any other value: a local directory root, files under ``<root>/<slug>/``.

Writes go to ``.tmp-<uuid>`` first and are renamed into place, so a reader never sees a half-written file;
listings skip ``.tmp-`` names. Stored names are ``<UTC yyyymmddTHHMMSSZ>__<sanitised original name>``, and a
pattern such as ``Demon MC*.xlsx`` matches the original name inside that prefix.
"""
import datetime
import fnmatch
import hashlib
import logging
import os
import re
import typing
import uuid

import paramiko
from django.conf import settings

from src import constants as src_constants
from src.integrations.clients.demon import exceptions

logger = logging.getLogger(__name__)

_LOG_PREFIX = "[DEMON-FILE-STORE]"

TMP_PREFIX = ".tmp-"
MAX_NAME_LENGTH = 100
CONNECT_TIMEOUT_SECONDS = 15
_PREFIX_RE = re.compile(r"^\d{8}T\d{6}Z__", re.IGNORECASE)
_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._ -]")


class StoredFile(typing.NamedTuple):
    name: str  # name in the store (with its timestamp prefix, if it has one)
    mtime: float


def storage_name(original_name: str, now: typing.Optional[datetime.datetime] = None) -> str:
    """``<UTC yyyymmddTHHMMSSZ>__<sanitised name>``: basename, ``\\`` as ``/``, unsafe chars -> ``_``, no leading dots."""
    base = os.path.basename(str(original_name or "").replace("\\", "/"))
    base = _UNSAFE_RE.sub("_", base).lstrip(".")[:MAX_NAME_LENGTH] or "attachment"
    stamp = (now or datetime.datetime.now(datetime.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    return "{}__{}".format(stamp, base)


def name_matches(name: str, pattern: str) -> bool:
    """Case-insensitive glob against the stored name or against the original name inside its timestamp prefix."""
    if name.startswith(TMP_PREFIX):
        return False
    pattern = pattern.lower()
    lowered = name.lower()
    return fnmatch.fnmatchcase(lowered, pattern) or fnmatch.fnmatchcase(_PREFIX_RE.sub("", lowered), pattern)


def _newest(files: typing.Iterable[StoredFile], pattern: str) -> typing.Optional[StoredFile]:
    matching = [f for f in files if name_matches(f.name, pattern)]
    return max(matching, key=lambda f: (f.mtime, f.name)) if matching else None


class FileStore:
    slug: str

    def list_files(self) -> typing.List[StoredFile]:
        raise NotImplementedError

    def read(self, name: str) -> bytes:
        raise NotImplementedError

    def _write_new(self, name: str, data: bytes) -> None:
        raise NotImplementedError

    # Shared API ---------------------------------------------------------------------------
    def newest(self, pattern: str) -> typing.Optional[StoredFile]:
        """Newest file (by mtime) whose name matches ``pattern``; ``.tmp-`` files never match."""
        return _newest(self.list_files(), pattern)

    def newest_per_pattern(
        self, patterns: typing.Mapping[str, typing.Optional[str]]
    ) -> typing.Dict[str, typing.Optional[StoredFile]]:
        """``{key: newest matching file or None}``; a None pattern (e.g. stock, no sample yet) gives None."""
        files = self.list_files()
        return {key: (_newest(files, pattern) if pattern else None) for key, pattern in patterns.items()}

    def read_with_sha256(self, name: str) -> typing.Tuple[bytes, str]:
        data = self.read(name)
        return data, hashlib.sha256(data).hexdigest()

    def put(self, original_name: str, data: bytes, now: typing.Optional[datetime.datetime] = None) -> str:
        """Store ``data`` under a sanitised, timestamp-prefixed name (temp file, then rename); returns that name."""
        name = storage_name(original_name, now)
        self._write_new(name, data)
        return name


class LocalFileStore(FileStore):
    def __init__(self, root: str, slug: str):
        self.slug = slug
        self.directory = os.path.join(os.path.realpath(str(root)), slug)

    def _safe_path(self, name: str) -> str:
        path = os.path.realpath(os.path.join(self.directory, name))
        base = os.path.realpath(self.directory)
        if os.path.dirname(path) != base or not name or name != os.path.basename(name):
            raise exceptions.DemonFileStoreError("Unsafe file name {!r}".format(name))
        return path

    def list_files(self) -> typing.List[StoredFile]:
        try:
            entries = list(os.scandir(self.directory))
        except FileNotFoundError:
            return []
        return [
            StoredFile(e.name, e.stat().st_mtime) for e in entries if e.is_file() and not e.name.startswith(TMP_PREFIX)
        ]

    def read(self, name: str) -> bytes:
        with open(self._safe_path(name), "rb") as handle:
            return handle.read()

    def _write_new(self, name: str, data: bytes) -> None:
        final_path = self._safe_path(name)
        os.makedirs(self.directory, exist_ok=True)
        tmp_path = self._safe_path("{}{}".format(TMP_PREFIX, uuid.uuid4().hex))
        try:
            with open(tmp_path, "wb") as handle:
                handle.write(data)
            os.replace(tmp_path, final_path)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)


class SftpFileStore(FileStore):
    """The house company's relay folder. Each call opens and closes its own connection."""

    def __init__(self, credentials: typing.Optional[typing.Mapping], slug: str):
        creds = dict(credentials or {})
        self.slug = slug
        self.host = str(getattr(settings, "DIRECT_BRANDS_SFTP_HOST", "") or src_constants.SB_RELAY_SFTP_HOST).strip()
        try:
            self.port = int(getattr(settings, "DIRECT_BRANDS_SFTP_PORT", None) or src_constants.SB_RELAY_SFTP_PORT)
        except (TypeError, ValueError):
            self.port = int(src_constants.SB_RELAY_SFTP_PORT)
        self.user = str(creds.get("sftp_user") or creds.get("ftp_user") or "").strip()
        self.password = str(creds.get("sftp_password") or creds.get("ftp_password") or "").strip()
        if not self.user or not self.password:
            raise exceptions.DemonFileStoreError("Relay SFTP credentials (sftp_user / sftp_password) are missing")
        self.directory = "/{}/{}".format(src_constants.SB_RELAY_SFTP_DIRECTORY.strip("/"), slug)

    def _open(self):
        transport = None
        try:
            transport = paramiko.Transport((self.host, self.port))
            transport.banner_timeout = CONNECT_TIMEOUT_SECONDS
            transport.connect(username=self.user, password=self.password)
            return transport, paramiko.SFTPClient.from_transport(transport)
        except Exception as e:
            if transport is not None:
                transport.close()
            raise exceptions.DemonSFTPConnectionError("Failed to connect to the relay SFTP: {}".format(e))

    @staticmethod
    def _close(transport, sftp) -> None:
        try:
            sftp.close()
            transport.close()
        except Exception as e:
            logger.warning("{} Disconnect error: {}.".format(_LOG_PREFIX, e))

    @staticmethod
    def _check_name(name: str) -> None:
        if not name or "/" in name or "\\" in name or ".." in name:
            raise exceptions.DemonFileStoreError("Unsafe file name {!r}".format(name))

    def _remote(self, name: str) -> str:
        self._check_name(name)
        return "{}/{}".format(self.directory, name)

    def list_files(self) -> typing.List[StoredFile]:
        transport, sftp = self._open()
        try:
            try:
                attrs = sftp.listdir_attr(self.directory)
            except FileNotFoundError:
                return []
            return [
                StoredFile(a.filename, float(a.st_mtime or 0))
                for a in attrs
                if a.filename and not a.filename.startswith(TMP_PREFIX) and not _is_dir(a)
            ]
        finally:
            self._close(transport, sftp)

    def read(self, name: str) -> bytes:
        remote = self._remote(name)
        transport, sftp = self._open()
        try:
            with sftp.open(remote, "rb") as handle:
                return handle.read()
        except exceptions.DemonException:
            raise
        except Exception as e:
            raise exceptions.DemonFileStoreError("Relay read failed for {}: {}".format(remote, e))
        finally:
            self._close(transport, sftp)

    def _write_new(self, name: str, data: bytes) -> None:
        final_remote = self._remote(name)
        tmp_remote = self._remote("{}{}".format(TMP_PREFIX, uuid.uuid4().hex))
        transport, sftp = self._open()
        try:
            try:
                sftp.stat(self.directory)
            except FileNotFoundError:
                sftp.mkdir(self.directory)
            try:
                with sftp.open(tmp_remote, "wb") as handle:
                    handle.write(data)
                sftp.posix_rename(tmp_remote, final_remote)
            except Exception as e:
                try:
                    sftp.remove(tmp_remote)
                except Exception:
                    pass
                raise exceptions.DemonFileStoreError("Relay write failed for {}: {}".format(final_remote, e))
        finally:
            self._close(transport, sftp)


def _is_dir(attr) -> bool:
    return bool(attr.st_mode is not None and (attr.st_mode & 0o170000) == 0o040000)


def get_file_store(slug: str = "demon", credentials: typing.Optional[typing.Mapping] = None) -> FileStore:
    """
    The store for this environment: ``DIRECT_BRANDS_FILE_STORE == "sftp"`` -> the house relay folder
    (``credentials`` = the house connection's ``credentials["feed"]``); any other non-empty value -> a local
    directory root. An empty or unset value is an error rather than a guess.
    """
    setting = str(getattr(settings, "DIRECT_BRANDS_FILE_STORE", "") or "").strip()
    if not setting:
        raise exceptions.DemonFileStoreError("DIRECT_BRANDS_FILE_STORE is not set")
    if setting.lower() == "sftp":
        return SftpFileStore(credentials, slug)
    return LocalFileStore(setting, slug)
