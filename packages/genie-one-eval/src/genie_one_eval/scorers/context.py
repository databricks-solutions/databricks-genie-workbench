"""What the checks read besides the observations.

``MetadataReader`` is the metadata reader: the app service principal looking up
Unity Catalog assets and Pages, and the evaluation identity's privileges on them.
Every call is a read; none reaches Genie One. ``SdkMetadataReader`` is the real one;
``FakeMetadataReader`` answers from dicts in tests and records each call.

``SlotContext`` is what a filled step slot gets beside the question and its
observations (``scorers/slots.py``): the run's reference results, the baseline run
freshness compares with, and the ``pages`` audit reader.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Iterable, Literal, Mapping, Protocol

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import PersonaAccess
from genie_one_eval.store.sql import Param

if TYPE_CHECKING:
    from genie_one_eval.scorers.ai import Grader
    from genie_one_eval.scorers.exact import ReferenceResult
    from genie_one_eval.scorers.scope_match import ScopeRefs

AssetKind = Literal["table", "metric_view"]
# Privileges the evaluation identity needs on each level of a table or metric view's name.
NEEDED = (("catalog", "USE_CATALOG"), ("schema", "USE_SCHEMA"), ("table", "SELECT"))


class MetadataAccessError(Exception):
    """The metadata reader can't look (no BROWSE, or the effective-permissions call was refused).

    ``grant_id`` names the api/openapi.yaml grant that would let it look; ``object`` what it
    tried to read."""

    def __init__(self, grant_id: str, object: str):
        super().__init__(f"{grant_id} on {object}")
        self.grant_id = grant_id
        self.object = object


class SourceUnreadable(Exception):
    """The metadata reader has no way to read the source: a Page, until a Pages read API exists (design §6.4
    ``source_text_unreadable``). Nothing refused it, so no grant would help and no access request goes with it.

    ``object`` is what it tried to read."""

    def __init__(self, object: str):
        super().__init__(f"unreadable: {object}")
        self.object = object


@dataclass(frozen=True)
class TableMeta:
    full_name: str  # catalog.schema.name, as Unity Catalog returns it
    kind: AssetKind
    comment: str | None = None
    updated_at: datetime | None = None  # Unity Catalog's updated_at: moves on data writes and comment edits


@dataclass(frozen=True)
class PageMeta:
    page_id: str
    title: str
    text: str | None = None  # None: the text can't be read
    draft: bool = False  # a draft is visible only to its owner, so it never counts as context


class MetadataReader(Protocol):
    def table(self, full_name: str) -> TableMeta | None:
        """The asset, or None when it doesn't exist. Raises MetadataAccessError if it can't look."""
        ...

    def page(self, page_id: str) -> PageMeta | None:
        """The Page, or None when it doesn't exist. Raises MetadataAccessError if it can't look, and
        SourceUnreadable if it has no way to read Pages."""
        ...

    def privileges(self, securable_type: str, full_name: str, principal: str) -> frozenset[str]:
        """The principal's effective privileges on one securable. Raises MetadataAccessError if refused."""
        ...

    def context_text(self, full_name: str) -> str | None:
        """A table's or view's context text (uc 1.32, prepare's contamination check). None when it doesn't exist."""
        ...

    def agent_context_text(self, agent_id: str) -> str | None:
        """A Genie Agent's title and description as its context text (uc 1.32). Raises when it can't be read."""
        ...


def missing_privilege(reader: MetadataReader, full_name: str, principal: str) -> str | None:
    """The first privilege the principal lacks to read a table or metric view (``USE CATALOG``,
    ``USE SCHEMA``, ``SELECT``), or None when it can read it."""
    parts = full_name.split(".")
    for (level, needed), depth in zip(NEEDED, (1, 2, 3)):
        held = reader.privileges(level, ".".join(parts[:depth]), principal)
        if needed not in held and "ALL_PRIVILEGES" not in held:
            return needed.replace("_", " ")
    return None


class TagReader(Protocol):
    def tag_rows(self, full_name: str) -> Iterable[tuple[str, object]]:
        """The asset's (tag_name, tag_value) rows. Raises if they can't be read (a refusal, a failed read)."""
        ...


class PageAudit(Protocol):
    def page_changed_at(self, page_id: str) -> datetime | None:
        """Latest `pages` audit event that changed the Page within the audit's 365-day retention; None if
        none. Raises PermissionError when system.access.audit is unreadable, OSError on any other failure."""
        ...


@dataclass(frozen=True)
class Baseline:
    """The earlier run freshness compares with (the latest earlier run of the question set)."""

    run_id: str
    started_at: datetime
    descriptions: Mapping[str, str | None]  # asset ref (casefolded catalog.schema.name) -> description


@dataclass(frozen=True)
class SlotContext:
    run_id: str
    llm_endpoint: str | None = None
    grader: "Grader | None" = None
    metadata: MetadataReader | None = None
    eval_principal: str | None = None  # whose privileges source_exists checks
    run_observations: tuple[Observation, ...] = ()  # every question's, for "cited anywhere in the run"
    references: Mapping[str, "ReferenceResult | None"] = field(default_factory=dict)  # question_id -> reference
    baseline: Baseline | None = None  # None: no earlier run (no_baseline)
    page_audit: PageAudit | None = None  # None: no reader (Page freshness not evaluable)
    tags: TagReader | None = None  # the certification tags (source_certified, deprecated_cited); None: unknown
    rubric_items: tuple[str, ...] = ()  # the scope's plain-language rubric items (rubric judges); none: no rubric rows
    # lane Q26j (scope_match): the run's scope version, its resolved refs and domains; None: no scope
    scope: "ScopeRefs | None" = None
    # CS-1 (diagnosis 1.29): each Genie Agent's tables and metric views as the run's scope version's resolution recorded
    # them (rules/sources.py agent_tables_of), keyed by ref_key; None: no scope record (citation_match stays strict)
    agent_tables: "Mapping[str, frozenset[str]] | None" = None
    # L5 (benchmark 1.68): persona_id -> that persona's asking group's read access per expected asset, read by the app at
    # run start (config_json.persona_access); a persona with none here has unknown access (not evaluable)
    persona_access: Mapping[str, PersonaAccess] = field(default_factory=dict)
    # PX2 (uc 1.81): the start's code when it recorded no persona's access (config_json.persona_access_reason); None else
    persona_access_reason: str | None = None


# --- the real reader --------------------------------------------------------------


def context_text(comment: str | None, column_comments) -> str:
    """The text leaks_context reads for a table or view: its comment, then each column's, the non-empty ones one per
    line. generate's qualify and prepare's contamination check both read it through here."""
    return "\n".join(text for text in (comment, *column_comments) if text)


class SdkMetadataReader:
    """Unity Catalog through the Databricks SDK, as the job's identity (the app service principal).

    There is no known read API for Pages, so ``page`` raises SourceUnreadable (design §6.4
    ``source_text_unreadable``), which ``source_exists`` reports for that Page alone."""

    def __init__(self, workspace_client):
        self.w = workspace_client

    def table(self, full_name: str) -> TableMeta | None:
        from databricks.sdk.errors import NotFound, PermissionDenied
        from databricks.sdk.service.catalog import TableType

        try:
            info = self.w.tables.get(full_name, include_browse=True)
        except NotFound:
            return None
        except (PermissionDenied, OSError) as exc:  # no BROWSE, or the call failed
            raise MetadataAccessError("app_sp.scope_catalog.browse", full_name) from exc
        kind = "metric_view" if info.table_type is TableType.METRIC_VIEW else "table"
        # TableInfo.updated_at is epoch milliseconds.
        updated = datetime.fromtimestamp(info.updated_at / 1000, timezone.utc) if info.updated_at is not None else None
        return TableMeta(full_name=info.full_name or full_name, kind=kind, comment=info.comment, updated_at=updated)

    def context_text(self, full_name: str) -> str | None:
        """A table's or metric view's context text as generate's qualify reads it: the comment and
        each column's comment, one per line. None when the asset doesn't exist; MetadataAccessError when it can't look."""
        from databricks.sdk.errors import NotFound, PermissionDenied

        try:
            info = self.w.tables.get(full_name)
        except NotFound:
            return None
        except (PermissionDenied, OSError) as exc:
            raise MetadataAccessError("app_sp.scope_catalog.browse", full_name) from exc
        return context_text(info.comment, [col.comment for col in (info.columns or [])])

    def agent_context_text(self, agent_id: str) -> str | None:
        """A Genie Agent's context text as generate's gate reads it (benchmark 1.18 §4): its title and description, read
        as the app service principal. None when it has no readable title; a read that fails raises."""
        from genie_one_eval.generate.agent_questions import agent_context

        return agent_context(self.w.genie.get_space(agent_id, include_serialized_space=True))

    def page(self, page_id: str) -> PageMeta | None:
        raise SourceUnreadable(f"page:{page_id}")

    def privileges(self, securable_type: str, full_name: str, principal: str) -> frozenset[str]:
        from databricks.sdk.service.catalog import Privilege

        try:
            result = self.w.grants.get_effective(securable_type, full_name, principal=principal)
        except OSError as exc:  # refused unless the reader holds READ METADATA on it
            raise MetadataAccessError("app_sp.effective_permissions.read_metadata", full_name) from exc
        held = set()
        for assignment in result.privilege_assignments or []:
            for p in assignment.privileges or []:
                held.add(p.privilege.name if isinstance(p.privilege, Privilege) else str(p.privilege))
        return frozenset(held)


TAG_TABLE = "system.information_schema.table_tags"
TAG_COLUMNS = "catalog_name, schema_name, table_name, tag_name, tag_value"


def _asset_key(full_name: str) -> str:
    """The asset's name as the tag reader compares it: quoting dropped, case folded (Unity Catalog names)."""
    return full_name.replace("`", "").strip().casefold()


class TableTagReader:
    """``TagReader`` over one scoped read per grade run: the certification tags of exactly the assets the
    run's observations cite and its questions expect (``sources.certification_assets``), from
    ``system.information_schema.table_tags``. The
    names are bound as parameters, one (catalog, schema, table) per asset, compared case-insensitively.

    The read happens once, on the first lookup, and its failure is kept: every later lookup raises it again, so no
    asset reads as having no tags when the read failed. A lookup for an asset outside the read set raises, since
    that asset was never read and "no tags" would be a guess."""

    def __init__(self, executor, assets: Iterable[str]):
        self.executor = executor
        self._asked = frozenset(_asset_key(a) for a in assets)
        self._by_asset: dict[str, list[tuple[str, object]]] | None = None
        self._error: Exception | None = None

    def _read(self) -> list[dict]:
        triples = sorted({tuple(key.split(".")) for key in self._asked if key.count(".") == 2})
        if not triples:
            return []  # no table of three names is cited, so there is nothing to read
        clauses, params = [], []
        for i, (catalog, schema, table) in enumerate(triples):
            clauses.append(f"(lower(catalog_name) = :c{i} AND lower(schema_name) = :s{i} AND lower(table_name) = :t{i})")
            params += [Param(f"c{i}", catalog), Param(f"s{i}", schema), Param(f"t{i}", table)]
        result = self.executor.execute(f"SELECT {TAG_COLUMNS} FROM {TAG_TABLE} WHERE {' OR '.join(clauses)}", params)
        if result.incomplete is not None:
            raise OSError(f"{TAG_TABLE}: read incomplete")  # never tags from part of the read
        return result.dicts()

    def _load(self) -> dict[str, list[tuple[str, object]]]:
        if self._error is not None:
            raise self._error
        if self._by_asset is None:
            try:
                rows = self._read()
                by_asset: dict[str, list[tuple[str, object]]] = {}
                for row in rows:
                    name = ".".join(str(row[k]) for k in ("catalog_name", "schema_name", "table_name"))
                    by_asset.setdefault(_asset_key(name), []).append((row["tag_name"], row["tag_value"]))
            except Exception as exc:  # noqa: BLE001 -- kept and raised again: the read's refusal or failure
                self._error = exc if isinstance(exc, OSError) else OSError(f"{TAG_TABLE}: read failed")
                raise self._error from exc
            self._by_asset = by_asset
        return self._by_asset

    def tag_rows(self, full_name: str) -> list[tuple[str, object]]:
        key = _asset_key(full_name)
        if key not in self._asked:
            raise LookupError(f"{full_name}: not in this run's tag read (it is not cited by the run)")
        return list(self._load().get(key, []))


# --- the fake reader ----------------------------------------------------------------


@dataclass
class FakeMetadataReader:
    """Answers from dicts; ``calls`` records each lookup as (method, name)."""

    tables: dict[str, TableMeta] = field(default_factory=dict)
    pages: dict[str, PageMeta] = field(default_factory=dict)
    grants: dict[tuple[str, str], frozenset[str]] = field(default_factory=dict)  # (principal, name) -> privileges
    no_browse: bool = False  # every lookup refused
    refuse_privileges: bool = False  # effective-permissions calls refused
    unreadable_pages: bool = False  # no Pages read API, as for the real reader
    calls: list[tuple[str, str]] = field(default_factory=list)

    def table(self, full_name: str) -> TableMeta | None:
        self.calls.append(("table", full_name))
        if self.no_browse:
            raise MetadataAccessError("app_sp.scope_catalog.browse", full_name)
        return next((t for n, t in self.tables.items() if n.casefold() == full_name.casefold()), None)

    def page(self, page_id: str) -> PageMeta | None:
        self.calls.append(("page", page_id))
        if self.no_browse:
            raise MetadataAccessError("app_sp.scope_catalog.browse", f"page:{page_id}")
        if self.unreadable_pages:
            raise SourceUnreadable(f"page:{page_id}")
        return self.pages.get(page_id.casefold())

    def privileges(self, securable_type: str, full_name: str, principal: str) -> frozenset[str]:
        self.calls.append(("privileges", full_name))
        if self.refuse_privileges:
            raise MetadataAccessError("app_sp.effective_permissions.read_metadata", full_name)
        return self.grants.get((principal, full_name.casefold()), frozenset())
