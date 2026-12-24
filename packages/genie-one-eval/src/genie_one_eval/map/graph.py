"""A run's map (api 1.77 RunMap, uc 1.38 map_snapshots).

The estate sub-graph the run's questions touched, in the ported renderer's graph shape (OntologyGraph,
``frontend/src/components/estate-map/types.ts``), built by grade from what is stored:

- **assets**: every asset a question expected (``expected_sources``), and every asset its observed path reached
  (``observation.path``: the hand-off agent, the tables its SQL read, its citations) or its missing sources name
  (``observation.missing``). A step, a tool call, the answer, a query result, a conversation, a web citation or a
  question is no estate asset. One asset named two ways (``table:`` from lineage, ``table_or_metric_view:`` from a
  citation, a column of it) is one node.
- **domains**: only the Domains API's entries (``DomainView.domains``, the listed shape the scopes service's
  ``_domain_list`` reads), each asset under the entry whose tag key the resolver placed it in
  (``DomainView.members``). A tag key no entry lists is never a domain: that asset is ungrouped. No view (the Domains
  API couldn't be read), or a listing off its shape, gives every asset the ungrouped tray (``domain_id`` null) and the
  reason ``domains_unreadable``. A sub-domain's parent is listed
  whenever the sub-domain is.
- **size**: the number of the run's questions that touched the node (expected it, reached it or missed it), each
  question once however many repeats it had; a domain counts the questions that touched it or its sub-domains.
  ``x`` and ``y`` are 0: the renderer lays the map out.
- **questions**: each question's ``path_ids`` (the stored path's assets in time order: repeat by repeat, each by its
  ``seq``, an asset once at its first reach) and ``missing_ids`` (the same, from ``missing``); api 1.207:
  ``expected_ids``, each expected source's node, reached or not, first each (a conversation's turns', each turn its
  own too), never a missing definition, so a question that missed nothing still names what it expected.
  api 1.78: ``held_out`` when the question's stored item is held out (``holdout``, which a benchmark question carries through
  ``run_keys.with_stored_item``); left out while false, as for a curated question.
- **names** (api 1.95): a data asset is named by its Unity Catalog name. A Genie Agent, dashboard, Page or
  snippet by the first real title found: a path event's or citation's label (a hand-off's is generic, never one),
  then, for an agent or dashboard, the title the evaluation identity's listing for the run recorded (``titles``,
  ``run_asset_titles``: the uc 1.33 snapshot the run's prepare wrote as that identity, so no second read). A node no
  title names keeps its ID's remainder and ``meta.unnamed`` says why (not_listed, untitled, listing_unread,
  no_title_source), so the screen says so and never reads the ID as a name.
- **marks** (api 1.78): a data asset's ``meta`` carries ``certified`` or ``deprecated`` "true" when its certification
  says so, read through the tag reader grade's source checks read (``sources.asset_status``, generate/ported
  certification; the run's one scoped tag read). No reader, an unread or unreadable asset, none or unknown: no mark.
- **missing definitions** (api 1.78): each ``missing`` entry with reason ``missing_definition`` is its own node of kind
  ``missing_definition`` (``missing_definition:<asset node ID or ref>``), in its question's ``missing_ids``: under its
  asset when its ref names one (the asset is on the map too), else under the listed domain its ``domain_ref`` names
  (by tag key, else by a name only one entry has), else ungrouped. It counts toward its domain's size, never its
  member_count.

The estate map (scope estate; ``build_estate_map``) is the same graph over the whole of the run's scope: the run
map's nodes plus every asset the scope version resolved (``scope_assets``), an untouched one with size 0, a coverage
gap. Grade writes it beside the run map for a run with a scope; the one cap rule cuts both.

The run's domains come from its scope (``scope_domains``): the definition's domains, which the scopes service read
from the Domains API when the scope was saved (``domain_id`` null while it couldn't be), and the resolver's placement
of each asset (``included_because`` via ``domain``). The engine has no Domains API reader of its own (the SDK has no
Domains service, and raw HTTP is a protected capability, test_s005), so this is the only Domains API read it has.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import AbstractSet, Iterable, Mapping, Sequence

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.domain_names import PATH_SEPARATOR, domain_segments, entry_name
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS

SCHEMA_VERSION = 1  # uc 1.38 map_snapshots.graph_json
RUN_SCOPE = "run"
ESTATE_SCOPE = "estate"  # The scope's estate map, beside the run's
READY = "ready"
DOMAINS_UNREADABLE = "domains_unreadable"
LAYOUT = "tree"
PATH_ASSET_EVENTS = ("handoff", "sql_table", "citation")  # the path events that reach an estate asset
MISSING_DEFINITION = "missing_definition"  # api 1.78: a missing definition's node kind, and its missing reason
MARKS = ("certified", "deprecated")  # api 1.78: the certification statuses the map marks
CAP_NODES = 2000  # The most asset nodes a map graph carries; past it the assets are cut and truncated

_DATA_KINDS = {"table": "table", "table_or_metric_view": "table", "view": "view", "metric_view": "metric_view"}
_ID_KINDS = {"agent": "genie_agent", "genie_agent": "genie_agent", "page": "page", "dashboard": "dashboard",
             "snippet": "snippet"}
# api 1.95: the node kinds named by a title, not by their ref; the ones the evaluation identity's listing
# for the run names (uc 1.33 eval_identity_assets kinds); and meta.unnamed's reasons when no title is found.
_TITLED_KINDS = ("genie_agent", "dashboard", "page", "snippet")
_LISTED_KINDS = ("genie_agent", "dashboard")
UNNAMED = "unnamed"
NOT_LISTED, UNTITLED, LISTING_UNREAD, NO_TITLE_SOURCE = "not_listed", "untitled", "listing_unread", "no_title_source"


@dataclass(frozen=True)
class DomainView:
    """The Domains API's entries (``domain_id``, ``tag_key``, ``name``, ``parent_domain_id``) and the resolver's
    placement: asset node ID -> the tag key of the domain it was resolved under; ``kinds``: asset node ID -> its
    resolved kind (table, view, metric_view, genie_agent)."""

    domains: Sequence[dict]
    members: Mapping[str, str]
    kinds: Mapping[str, str] = field(default_factory=dict)


def node_of(ref: str | None) -> tuple[str, str] | None:
    """``"<kind>:<ref>"`` -> (node ID, node kind), or None when it names no estate asset. Data assets share one ID
    whatever kind named them (``table:<name>``, backticks stripped and case folded); a column is its table."""
    if not ref or ":" not in ref:
        return None
    kind, _, rest = ref.partition(":")
    rest = rest.replace("`", "").strip()
    if not rest:
        return None
    if kind == "column":
        parts = rest.split(".")
        if len(parts) < 4:
            return None
        kind, rest = "table", ".".join(parts[:-1])
    if kind in _DATA_KINDS:
        return f"table:{rest.casefold()}", _DATA_KINDS[kind]
    if kind in _ID_KINDS:
        return f"{_ID_KINDS[kind]}:{rest}", _ID_KINDS[kind]
    return None


def _text(value) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _parent_key(tag_key) -> str | None:
    """The tag key of a domain's parent by its tag path (``A/B`` is under ``A``), or None at the top."""
    segments = domain_segments(tag_key)
    return PATH_SEPARATOR.join(segments[:-1]) if len(segments) > 1 else None


def _listing(view: DomainView | None) -> dict[str, dict] | None:
    """tag_key -> {name, parent tag_key}, or None when there is no view or any entry is off the listed shape (fail
    closed: a listing that can't be read in full groups nothing)."""
    if view is None or not isinstance(view.domains, (list, tuple)):
        return None
    entries = list(view.domains)
    if not all(isinstance(d, dict) for d in entries):
        return None
    key_of: dict[str, str] = {}
    out: dict[str, dict] = {}
    for d in entries:
        # A domain's label is its tag key's last segment (else its subtitle), never the API's resource path.
        key, domain_id, parent = _text(d.get("tag_key")), d.get("domain_id"), d.get("parent_domain_id")
        name = entry_name(d) if key is not None else None
        if key is None or name is None or (parent is not None and not isinstance(parent, str)):
            return None
        if domain_id is not None and not isinstance(domain_id, str):
            return None
        if isinstance(domain_id, str) and domain_id:
            key_of[domain_id] = key
        out[key] = {"name": name, "parent_domain_id": parent}
    for entry in out.values():
        parent = entry.pop("parent_domain_id")
        entry["parent"] = key_of.get(parent) if parent else None
    return out


def _ordered(observations: Iterable[Observation]) -> list[Observation]:
    """Turn by turn, repeat by repeat: a plain ask (no turn) first, then each conversation turn (item C)."""
    return sorted(observations, key=lambda o: (o.turn or 0, o.repeat))


def _first_each(ids: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(ids))


def data_asset_refs(questions, observations) -> list[str]:
    """The refs of every data asset the run map shows, the one set the run's tag read covers and the
    map marks from. Each question's expected sources; each of its stored observations' path events of an asset kind
    (a path-only asset is an asset too); and its missing sources, but not a missing definition (a ghost node, not an
    asset). ``build_run_map`` reaches exactly these, so the read and the map can't drift."""
    asked = {q.id for q in questions}
    refs: list[str] = []
    for question in questions:  # An expected MCP server or skill is no data asset (no UC name to read a tag of)
        refs += [f"{s.kind}:{s.ref}" for s in question.expected_sources if s.kind not in TOOL_SOURCE_KINDS]
    for o in observations:
        if o.question_id not in asked:
            continue
        refs += [e.ref for e in (o.path or []) if e.kind in PATH_ASSET_EVENTS and e.ref]
        refs += [m.ref for m in (o.missing or []) if m.reason != MISSING_DEFINITION]
    return refs


def data_asset_names(questions, observations) -> list[str]:
    """The Unity Catalog names (``catalog.schema.table``, as node IDs carry them) of ``data_asset_refs``, each once:
    the map's data nodes, the names the run's tag read is scoped to, and the only assets a mark may be given."""
    names: dict[str, None] = {}
    for ref in data_asset_refs(questions, observations):
        found = node_of(ref)
        if found is not None and found[0].startswith("table:"):
            names.setdefault(found[0].split(":", 1)[1], None)
    return list(names)


def _marks(node_id: str, tags, marked: set[str]) -> dict[str, str] | None:
    """api 1.78: a data asset's certification mark from the run's tag reader, the source checks' own reading
    (``sources.asset_status``): ``{"certified": "true"}`` or ``{"deprecated": "true"}``; None for none and for unknown
    (no reader, a refused or failed read, an asset outside the read, tags off their lists), never a guess. ``marked``
    is ``data_asset_names``: only the map's own data assets are marked."""
    if tags is None or not node_id.startswith("table:") or node_id.split(":", 1)[1] not in marked:
        return None
    from genie_one_eval.scorers.sources import asset_status

    status = asset_status(node_id.split(":", 1)[1], tags)
    return {status: "true"} if status in MARKS else None


def _domain_key(domain_ref: str | None, listed: dict[str, dict] | None) -> str | None:
    """A missing definition's ``domain_ref`` (``domain:<name>``) as a listed domain's tag key: the entry with that tag
    key, else the one entry with that name; None when no entry (or more than one) is it, or nothing is listed."""
    name = domain_ref.split(":", 1)[1].strip() if domain_ref and domain_ref.startswith("domain:") else None
    if not name or not listed:
        return None
    if name in listed:
        return name
    named = [key for key, entry in listed.items() if entry["name"] == name]
    return named[0] if len(named) == 1 else None


def cap_assets(nodes: Sequence[Mapping], edges: Sequence[Mapping], *, first: AbstractSet[str],
               citations: Mapping[str, int]) -> tuple[list, list, bool, int]:
    """The one cap rule, for every map builder. Past CAP_NODES nodes, the kept ones are the first
    CAP_NODES in this order: the path and expected nodes (``first``), then the most cited (``citations``), then by
    name (label, then ID). Returns the kept nodes, the edges whose two ends were both kept, whether any were cut, and
    the candidate total before the cap (api 1.93 ``total``, set here and nowhere else)."""
    total = len(nodes)
    if total <= CAP_NODES:
        return list(nodes), list(edges), False, total
    ranked = sorted(nodes, key=lambda n: (n["id"] not in first, -citations.get(n["id"], 0), n["label"], n["id"]))
    kept = {n["id"] for n in ranked[:CAP_NODES]}
    return ([n for n in nodes if n["id"] in kept],
            [e for e in edges if e["src"] in kept and e["dst"] in kept], True, total)


def run_asset_titles(store, run_id: str) -> dict[str, str | None] | None:
    """api 1.95: node ID -> title for each Genie Agent and dashboard the evaluation identity's listing for
    this run held (uc 1.33, written by the run's prepare as that identity; the latest complete one when prepare ran
    more than once). A title the listing gave none is None. None when the run has no complete listing, or it can't be
    read: unread, never a guess, and never another run's or an incomplete listing."""
    from genie_one_eval.store.ddl import EVAL_IDENTITY_ASSETS, EVAL_IDENTITY_SNAPSHOTS

    try:
        snapshots = [r for r in store.select(EVAL_IDENTITY_SNAPSHOTS, run_ref=run_id)
                     if r.get("recorded_by") == "prepare" and r.get("complete") in (True, "true")]
        if not snapshots:
            return None
        latest = max(snapshots, key=lambda r: r["recorded_at"])
        return {f"{r['kind']}:{r['ref']}": _text(r.get("title"))
                for r in store.select(EVAL_IDENTITY_ASSETS, snapshot_id=latest["snapshot_id"])
                if r.get("kind") in _LISTED_KINDS and _text(r.get("ref"))}
    except Exception:  # noqa: BLE001 -- refused, failed or off its shape: unread
        return None


def _named(node_id: str, kind: str, label: str | None, titles: Mapping[str, str | None] | None) -> tuple[str, str | None]:
    """api 1.95: a node's (label, meta.unnamed reason). A data asset is named by its ref; a titled kind by
    the first real title found (a path event's or citation's label, then the run's listing), else its ID's remainder
    and the reason no title was found. api 1.150: a listed kind (agent, dashboard) takes
    the listing's title first: Genie One cuts a name at its first "]", so the title read by the ref is the one name."""
    rest = node_id.split(":", 1)[1]
    if kind in _LISTED_KINDS and titles and titles.get(node_id):
        return titles[node_id], None
    if label and label.strip() and label.strip() != rest:
        return label, None
    if kind not in _TITLED_KINDS:
        return label or rest, None
    if kind not in _LISTED_KINDS:
        return rest, NO_TITLE_SOURCE
    if titles is None:
        return rest, LISTING_UNREAD
    if node_id not in titles:
        return rest, NOT_LISTED
    return (titles[node_id], None) if titles[node_id] else (rest, UNTITLED)


def build_estate_map(run_id: str, questions: Sequence[Question], observations: Sequence[Observation],
                     domains: DomainView | None, scope_assets: Mapping[str, str], *, now: datetime, tags=None,
                     titles: Mapping[str, str | None] | None = None) -> dict:
    """ ('s 6.2; api and uc 1.49): the estate map, scope estate. The run map's graph over the whole of the
    run's scope: every asset the run's questions touched, as the run map has them, plus every asset the scope version
    resolved (``scope_assets``, node ID -> kind, from ``scope_assets``), each under its domain. An asset no question
    touched has size 0, a coverage gap; a domain counts it as a member and its size counts only touched questions.
    The one cap rule applies: the run's path and expected nodes first, then citations, then name."""
    return build_run_map(run_id, questions, observations, domains, now=now, tags=tags, titles=titles,
                         extra_assets=scope_assets, scope=ESTATE_SCOPE)


def scope_assets(store, run_id: str) -> dict[str, str] | None:
    """The run's scope version's resolved assets, node ID -> kind (scopes.resolved_assets_json, the read
    scope_domains makes for the assets' placement). None for a run with no scope, which has no estate map; raises
    when the scope version can't be read or is off its shape (grade records it; no estate snapshot is written)."""
    from genie_one_eval.store.ddl import SCOPES

    run = store.get_run(run_id) or {}
    scope_id = run.get("scope_id")
    if not scope_id:
        return None
    rows = store.select(SCOPES, scope_id=scope_id, version=int(run.get("scope_version")))
    if len(rows) != 1:
        raise ValueError("scopes: the run's scope version is not one row")
    resolved = rows[0].get("resolved_assets_json")
    assets: dict[str, str] = {}
    for asset in (json.loads(resolved)["assets"] if resolved else []):
        found = node_of(f"{asset['kind']}:{asset['ref']}")
        if found is not None:
            assets.setdefault(found[0], found[1])
    return assets


def build_run_map(run_id: str, questions: Sequence[Question], observations: Sequence[Observation],
                  domains: DomainView | None, *, now: datetime, tags=None,
                  titles: Mapping[str, str | None] | None = None, extra_assets: Mapping[str, str] | None = None,
                  scope: str = RUN_SCOPE) -> dict:
    """api 1.78 RunMap (status ready) for the run's ``questions`` from its stored ``observations``; ``tags``: the
    TagReader grade's source checks read (None: no marks); ``titles``: ``run_asset_titles`` (None: the listing
    unread, api 1.95).: ``extra_assets`` (node ID -> kind) are added untouched, for the estate map."""
    by_question: dict[str, list[Observation]] = {}
    for o in observations:
        by_question.setdefault(o.question_id, []).append(o)
    marked = set(data_asset_names(questions, observations))  # The same set the run's tag read covers

    kinds: dict[str, str] = {}
    labels: dict[str, str] = {}
    touched: dict[str, set[str]] = {}  # node ID -> the questions that touched it
    order: list[str] = []
    ghosts: dict[str, dict] = {}  # missing_definition node ID -> its label, asset, domain_ref and questions
    citations: dict[str, int] = {}  # node ID -> its citation events (AC-WI-M3b-05.3's cap order)
    expected_ids: set[str] = set()  # the nodes a question expected (kept first)

    def reach(ref: str | None, qid: str, label: str | None = None) -> str | None:
        found = node_of(ref)
        if found is None:
            return None
        node_id, kind = found
        if node_id not in kinds:
            kinds[node_id] = kind
            order.append(node_id)
        # The first label that names it: a citation whose label fell back to its ref names nothing (api 1.95).
        if label and node_id not in labels and (kind not in _TITLED_KINDS or label.strip() != node_id.split(":", 1)[1]):
            labels[node_id] = label
        touched.setdefault(node_id, set()).add(qid)
        return node_id

    questions_out = []
    for question in questions:
        path_ids: list[str] = []
        missing_ids: list[str] = []
        turn_path: dict[int, list[str]] = {}  # CV1 (item C): a conversation's path per turn, in turn order
        for o in _ordered(by_question.get(question.id, [])):
            for event in sorted(o.path or [], key=lambda e: e.seq):
                if event.kind not in PATH_ASSET_EVENTS:
                    continue
                label = event.label if event.kind != "handoff" else None
                node_id = reach(event.ref, question.id, label)
                if node_id is not None:
                    path_ids.append(node_id)
                    if o.turn:
                        turn_path.setdefault(o.turn, []).append(node_id)
                    if event.kind == "citation":
                        citations[node_id] = citations.get(node_id, 0) + 1
            for m in o.missing or []:
                node_id = reach(m.ref, question.id, None if m.reason == MISSING_DEFINITION else m.label)
                if m.reason == MISSING_DEFINITION:
                    ghost_id = f"{MISSING_DEFINITION}:{node_id or m.ref.strip()}"
                    ghost = ghosts.setdefault(ghost_id, {"label": m.label, "asset": node_id,
                                                         "domain_ref": m.domain_ref, "questions": set()})
                    ghost["questions"].add(question.id)
                    missing_ids.append(ghost_id)
                elif node_id is not None:
                    missing_ids.append(node_id)
        # CV1 (item C): a conversation's expected sources are its turns' (the item itself holds none). MX1 (api 1.207):
        # the same reach gives the question's own expected_ids, and each turn's, reached or not; never a ghost.
        # The benchmark's saved name (question_set 1.108) names an expected source no path label or listing titled,
        # so an expected Genie Agent the answer never reached reads by its name, never as "Unnamed".
        def expect(sources) -> list[str]:
            found = [reach(f"{source.kind}:{source.ref}", question.id, source.name)
                     for source in sources or []]
            return _first_each(i for i in found if i is not None)

        own = expect(question.expected_sources)
        turn_expected = {t.turn: expect(t.expected_sources) for t in question.turns or []}
        question_expected = _first_each([*own, *(i for ids in turn_expected.values() for i in ids)])
        expected_ids.update(question_expected)
        entry = {"question_id": question.id, "path_ids": _first_each(path_ids),
                 "missing_ids": _first_each(missing_ids), "expected_ids": question_expected}
        if question.turns:  # api 1.204: each turn's own path, in turn order; absent for a single question
            entry["turns"] = [{"turn": t.turn, "path_ids": _first_each(turn_path.get(t.turn, [])),
                               "expected_ids": turn_expected[t.turn]} for t in question.turns]
        if question.holdout:  # api 1.78: the stored item's holdout; left out while false
            entry["held_out"] = True
        questions_out.append(entry)

    # The estate's other assets, untouched (size 0, a coverage gap), after every asset the questions touched.
    for node_id, kind in sorted((extra_assets or {}).items()):
        if node_id not in kinds:
            kinds[node_id] = kind
            order.append(node_id)
            touched[node_id] = set()
    if scope == ESTATE_SCOPE and extra_assets is not None:
        # Walk 3: the estate is the scope's assets. One the run touched that the scope didn't resolve (an agent
        # it handed to, a Page or snippet it cited) is on the run's Path map, never here; a missing-definition ghost
        # stays only with its asset in the scope.
        order = [i for i in order if i in extra_assets]
        ghosts = {g: v for g, v in ghosts.items() if v["asset"] in extra_assets}

    listed = _listing(domains)
    members = domains.members if (listed is not None and domains is not None) else {}
    resolved_kinds = domains.kinds if domains is not None else {}

    def home(node_id: str) -> str | None:
        key = members.get(node_id)
        return key if key in (listed or {}) else None

    asset_nodes = []
    domain_touched: dict[str, set[str]] = {}
    domain_members: dict[str, int] = {}

    def count(key: str | None, qids: set[str], member: bool) -> None:
        seen: set[str] = set()
        while key is not None and key not in seen:  # the domain and each parent above it (a cycle stops)
            seen.add(key)
            domain_touched.setdefault(key, set()).update(qids)
            domain_members[key] = domain_members.get(key, 0) + (1 if member else 0)
            parent = listed[key]["parent"]
            key = parent if parent in listed else None

    # The one cap rule. The path and expected nodes come first, and a ghost's asset with its ghost.
    first = set(expected_ids)
    for entry in questions_out:
        first.update(entry["path_ids"], entry["missing_ids"])
    first.update(g["asset"] for g in ghosts.values() if g["asset"] is not None)
    named = {i: _named(i, kinds[i], labels.get(i), titles) for i in order}  # api 1.95: (label, unnamed reason)
    candidates = [{"id": i, "label": named[i][0]} for i in order]
    candidates += [{"id": g, "label": ghosts[g]["label"]} for g in ghosts]
    kept_nodes, _, cut, total = cap_assets(candidates, [], first=first, citations=citations)
    kept = {n["id"] for n in kept_nodes}
    for entry in questions_out:  # a question names only nodes the graph carries
        entry["path_ids"] = [i for i in entry["path_ids"] if i in kept]
        entry["missing_ids"] = [i for i in entry["missing_ids"] if i in kept]
        entry["expected_ids"] = [i for i in entry["expected_ids"] if i in kept]
        for t in entry.get("turns", []):
            t["path_ids"] = [i for i in t["path_ids"] if i in kept]
            t["expected_ids"] = [i for i in t["expected_ids"] if i in kept]

    names: dict[str, str] = {}
    for node_id in sorted(order):
        if node_id not in kept:
            continue
        key = home(node_id)
        # Walk 3: the scope's resolved kind wins over the first one a citation or an expected source gave (a
        # metric view named as table_or_metric_view reads as a table), with or without the scope's domains.
        kind = resolved_kinds.get(node_id) or (extra_assets or {}).get(node_id) or kinds[node_id]
        domain_id = f"domain:{key}" if key else None
        names[node_id], unnamed = named[node_id]
        node = {
            "id": node_id, "label": names[node_id], "kind": kind,
            "domain_id": domain_id, "parent_id": domain_id, "parent_name": listed[key]["name"] if key else None,
            "x": 0, "y": 0, "size": len(touched[node_id]),
        }
        meta = _marks(node_id, tags, marked)
        if unnamed is not None:  # api 1.95: why it has no name; its label is never read as one
            meta = {**(meta or {}), UNNAMED: unnamed}
        if meta:
            node["meta"] = meta
        asset_nodes.append(node)
        count(key, touched[node_id], member=True)
    for ghost_id in sorted(ghosts):  # api 1.78: under its asset, else its listed domain, else ungrouped
        if ghost_id not in kept:  # the cap cut it
            continue
        ghost = ghosts[ghost_id]
        asset = ghost["asset"]
        key = home(asset) if asset is not None else _domain_key(ghost["domain_ref"], listed)
        domain_id = f"domain:{key}" if key else None
        asset_nodes.append({
            "id": ghost_id, "label": ghost["label"], "kind": MISSING_DEFINITION, "domain_id": domain_id,
            "parent_id": asset if asset is not None else domain_id,
            "parent_name": names[asset] if asset is not None else (listed[key]["name"] if key else None),
            "x": 0, "y": 0, "size": len(ghost["questions"]),
        })
        count(key, ghost["questions"], member=False)

    domain_nodes = []
    for key in sorted(domain_touched):
        parent = listed[key]["parent"]
        parent = parent if parent in listed else None
        domain_nodes.append({
            "id": f"domain:{key}", "label": listed[key]["name"], "kind": "sub_domain" if parent else "domain",
            "domain_id": f"domain:{parent or key}", "parent_id": f"domain:{parent}" if parent else None,
            "parent_name": listed[parent]["name"] if parent else None,
            "x": 0, "y": 0, "size": len(domain_touched[key]), "member_count": domain_members[key],
        })

    graph = {
        "domains": {"nodes": domain_nodes, "edges": [], "truncated": False, "total": len(domain_nodes)},
        "assets": {"nodes": asset_nodes, "edges": [], "truncated": cut, "total": total},
        "layout": LAYOUT, "node_count": len(domain_nodes) + len(asset_nodes), "edge_count": 0,
        "state": "fresh", "as_of": now.isoformat(), "root": None,
    }
    return {"run_id": run_id, "scope": scope, "status": READY, "graph": graph, "questions": questions_out,
            "reason": DOMAINS_UNREADABLE if listed is None else None}


def snapshot_row(run_map: dict, created_at: datetime) -> dict:
    """The uc 1.38 map_snapshots row: RunMap's graph, questions and reason as JSON, schema_version 1."""
    body = {"schema_version": SCHEMA_VERSION, "graph": run_map["graph"], "questions": run_map["questions"],
            "reason": run_map["reason"]}
    return {"run_id": run_map["run_id"], "scope": run_map["scope"], "graph_json": json.dumps(body, sort_keys=True),
            "created_at": created_at}


def scope_domains(store, run_id: str) -> DomainView | None:
    """The run's domains from its scope version: the definition's Domains API entries and the resolution's
    placement. A run with no scope has none and nothing unread. None (unreadable) when the scope version can't be
    read, isn't there or is off its shape, a domain has no tag key, or the scope has domains but no resolution to
    place its assets.

    scope 1.1: tag_key alone matches. A domain in a definition is a Domains API pick (source domains_api, the only way
    a domain is listed), so its tag key is the one fact the map needs; a null domain_id (the picker's form, api 1.16)
    is not an unreadable domain. A domain's identity in the listing is its domain_id, else its tag key."""
    from genie_one_eval.store.ddl import SCOPES

    run = store.get_run(run_id) or {}
    scope_id = run.get("scope_id")
    if not scope_id:
        return DomainView(domains=(), members={})
    try:
        rows = store.select(SCOPES, scope_id=scope_id, version=int(run.get("scope_version")))
        if len(rows) != 1:
            return None
        definition = json.loads(rows[0]["definition_json"])
        listed = definition["domains"]
        if not isinstance(listed, list) or not all(isinstance(d, dict) for d in listed):
            return None
        if any(_text(d.get("tag_key")) is None for d in listed):
            return None
        # scope 1.1's Domain holds no parent, so a definition's domain sits under the one whose tag key is its tag
        # path's parent ("A/B" under "A"), when the definition holds that one too; else top-level. Its label
        # is its tag key's last segment (``_listing``), never the stored name, which may be the API's resource path.
        ident = {_text(d["tag_key"]): _text(d.get("domain_id")) or _text(d["tag_key"]) for d in listed}
        entries = tuple({"domain_id": ident[_text(d["tag_key"])], "tag_key": d.get("tag_key"), "name": entry_name(d),
                         "parent_domain_id": ident.get(_parent_key(d.get("tag_key")))} for d in listed)
        if not entries:
            return DomainView(domains=(), members={})
        resolved = rows[0].get("resolved_assets_json")
        if not resolved:
            return None
        members: dict[str, str] = {}
        kinds: dict[str, str] = {}
        for asset in json.loads(resolved)["assets"]:
            found = node_of(f"{asset['kind']}:{asset['ref']}")
            if found is None:
                continue
            kinds[found[0]] = asset["kind"]
            keys = [b["ref"] for b in asset["included_because"] if b.get("via") == "domain"]
            if keys:
                members.setdefault(found[0], keys[0])
        return DomainView(domains=entries, members=members, kinds=kinds)
    except Exception:  # noqa: BLE001 -- refused, failed or off its shape: unreadable, never a guess
        return None
