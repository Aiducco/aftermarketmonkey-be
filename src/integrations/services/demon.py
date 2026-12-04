"""
Demon (direct brand) file glue: finds the newest file per kind in the file store and parses it.
BE-6 adds the ingest on top of these entry points.
"""
import typing

from src import constants, enums
from src.integrations.clients.demon import feed_spec
from src.integrations.clients.demon.file_store import (
    FileStore,
    StoredFile,
    get_file_store,
)

STORE_SLUG = "demon"


def _catalog() -> typing.Dict[str, typing.Any]:
    return constants.catalog_entry_for_kind(enums.BrandProviderKind.DEMON.value)


def file_patterns() -> typing.Dict[str, typing.Optional[str]]:
    """``{"price_list": pattern, "fitment:DEMON": pattern, "fitment:RUGGED": pattern, "stock": pattern or None}``."""
    entry = _catalog()
    patterns: typing.Dict[str, typing.Optional[str]] = {"price_list": entry.get("price_list_file_pattern")}
    for line_key, pattern in (entry.get("fitment_file_patterns") or {}).items():
        patterns["fitment:{}".format(line_key)] = pattern
    patterns["stock"] = entry.get("stock_file_pattern")
    return patterns


def newest_files(store: typing.Optional[FileStore] = None) -> typing.Dict[str, typing.Optional[StoredFile]]:
    """Newest stored file per kind (see ``file_patterns``); None where nothing matches or no pattern exists."""
    store = store or get_file_store(STORE_SLUG)
    return store.newest_per_pattern(file_patterns())


def parse_price_list(data: bytes) -> feed_spec.PriceListResult:
    return feed_spec.parse_price_list(data, _catalog()["product_lines"])


def parse_fitment(data: bytes) -> feed_spec.FitmentResult:
    return feed_spec.parse_fitment(data)


def parse_stock(data: bytes, filename: str = "") -> feed_spec.StockResult:
    return feed_spec.parse_stock(data, filename)
