"""The domain lever's readers, as the app service principal (R-29, R-30, A-31).

- ``SqlDomainReader``: every ``system.information_schema.table_tags`` row, in one SELECT (the only
  statement anything under ``recommend/`` runs). Refused is PermissionError; failed, or a result
  not shown complete, is OSError: the same rules as ``tracing.gateway_join.SqlSystemTables``.
- ``DomainNames``: the Domains API's names, behind a protocol. The SDK has no Domains API and raw
  HTTP is a protected capability, so production sets none (A-31, Q-11) and every plan names its
  domain by the tag. ``names_from_pages`` holds the listing's rules for a reader built later.
- ``WorkspaceDomains``: ``artifact.DomainReader`` from the two; a names reader that raises or
  answers outside the shape gives ``{}``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Protocol

from genie_one_eval.domain_names import entry_name
from genie_one_eval.scorers.reference import is_no_access
from genie_one_eval.store.sql import SqlError, SqlExecutor

TABLE_TAGS = "system.information_schema.table_tags"
TAGS_SQL = f"SELECT catalog_name, schema_name, table_name, tag_name, tag_value FROM {TABLE_TAGS}"


@dataclass
class SqlDomainReader:
    executor: SqlExecutor

    def table_tags(self) -> list[dict]:
        try:
            result = self.executor.execute(TAGS_SQL, [])
        except SqlError as exc:  # the executor's one error, with the SDK's and transport's converted to it
            if exc.access_denied or is_no_access(str(exc)):
                raise PermissionError(TABLE_TAGS) from None
            raise OSError(f"{TABLE_TAGS}: read failed") from None
        except OSError as exc:  # an executor that doesn't convert: the SDK's errors are OSErrors
            from databricks.sdk.errors import PermissionDenied

            if isinstance(exc, (PermissionError, PermissionDenied)):
                raise PermissionError(TABLE_TAGS) from None
            raise OSError(f"{TABLE_TAGS}: read failed") from None
        if result.incomplete is not None:
            # Never a plan from part of the tags (R-29 truncated): unreadable, as an error.
            raise OSError(f"{TABLE_TAGS}: read incomplete")
        return result.dicts()


class DomainNames(Protocol):
    def domain_names(self) -> dict:
        """tag_key -> (name, description), published domains only (``names_from_pages``)."""
        ...


def _text(value) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def names_from_pages(pages: Iterable[dict]) -> dict[str, tuple[str, str | None]]:
    """tag_key -> (name, description) from every page of ``GET /api/2.0/domains`` (P-10's fields).

    Fail closed to ``{}`` (every plan then uses the tag name): a page not in the listed shape, a
    ``next_page_token`` seen twice, or pages that stop while the last one still names a next
    token. A draft domain (``effective_draft`` true, or not a boolean), or one with no
    ``tag_key`` or name, is left out; two domains naming one key differently (the name comes from the key, so
    by subtitle-fallback or description) drop it.
    """
    out: dict[str, tuple[str, str | None]] = {}
    clash: set[str] = set()
    seen: set[str] = set()
    token: str | None = None
    for page in pages:
        if not isinstance(page, dict):
            return {}
        domains = page.get("domains", [])
        if not isinstance(domains, list):
            return {}
        for dom in domains:
            if not isinstance(dom, dict):
                continue
            draft = dom.get("effective_draft", False)  # an absent false is how the API leaves it out
            # The name is the tag key's last segment (else the subtitle); the API's name is a resource path.
            key = _text(dom.get("tag_key"))
            name = entry_name(dom) if key is not None else None
            if draft is not False or key is None or name is None:
                continue
            description = _text(dom.get("description"))
            if key in out and out[key] != (name, description):
                clash.add(key)
            out.setdefault(key, (name, description))
        token = _text(page.get("next_page_token"))
        if token is not None:
            if token in seen:
                return {}
            seen.add(token)
    if token is not None:  # the last page read still points at another
        return {}
    return {k: v for k, v in out.items() if k not in clash}


def _shaped(names) -> dict[str, tuple[str, str | None]]:
    if not isinstance(names, dict):
        return {}
    out = {}
    for key, value in names.items():
        if (isinstance(key, str) and key.strip() and isinstance(value, tuple) and len(value) == 2
                and isinstance(value[0], str) and value[0].strip() and (value[1] is None or isinstance(value[1], str))):
            out[key] = value
    return out


@dataclass
class WorkspaceDomains:
    """``artifact.DomainReader``: the tags by SQL, the names from ``names`` when one is given."""

    executor: SqlExecutor
    names: DomainNames | None = None

    def table_tags(self) -> list[dict]:
        return SqlDomainReader(self.executor).table_tags()

    def domain_names(self) -> dict[str, tuple[str, str | None]]:
        if self.names is None:
            return {}
        try:
            return _shaped(self.names.domain_names())
        except Exception:  # noqa: BLE001 -- refused, Beta off or failed: the tag name names the domain (R-30)
            return {}
