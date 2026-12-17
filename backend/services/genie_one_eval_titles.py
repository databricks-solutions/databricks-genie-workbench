"""Walk 3 L3-36 (api 1.150 Citation.label): a cited Genie Agent's or dashboard's one name is its title read
by its ref. Genie One cuts a name at its first "]" (its link holds only a bracketed tag, "[[dev team](#source-…) Rest]",
and its source block reads "\\[dev team"), so no parse of its text recovers the name.

The title comes from the run's own listing (uc eval_identity_assets, the snapshot the run's prepare wrote as the
evaluation identity: the title the map names the node by), else the caller's own read by the ref (their token, so a
title they can't read is never shown); the citation's text only when neither gives one. Stored observations keep Genie
One's text: the name is read at read time, so earlier runs read right too."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from typing import Any

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

# A citation's kind -> the listing's kind (uc eval_identity_assets.kind) for the kinds a title names.
TITLED_KINDS = {"agent": "genie_agent", "dashboard": "dashboard"}
_CITATION_KIND = {listing: kind for kind, listing in TITLED_KINDS.items()}
# The caller's own reads for one answer's citations at most: an answer cites a few agents; the rest keep their text.
CALLER_READS = 8

Key = tuple[str, str]  # (citation kind, ref lower-cased)


def _key(kind: Any, ref: Any) -> Key | None:
    return (kind, ref.strip().lower()) if kind in TITLED_KINDS and isinstance(ref, str) and ref.strip() else None


def _event_key(ref: Any) -> Key | None:
    """A path event's ref, "<kind>:<ref>", as a citation's key; None for any other."""
    if not isinstance(ref, str) or ":" not in ref:
        return None
    kind, rest = ref.split(":", 1)
    return _key(_CITATION_KIND.get(kind, kind), rest)


def keys_of(citations: Iterable[Any] = (), path: Iterable[Any] = ()) -> list[Key]:
    """Each titled (kind, ref) the citations and the citation events name, once, in order."""
    out: list[Key] = []
    for c in citations:
        k = _key(_get(c, "kind"), _get(c, "ref"))
        if k is not None and k not in out:
            out.append(k)
    for e in path:
        k = _event_key(_get(e, "ref")) if _get(e, "kind") == "citation" else None
        if k is not None and k not in out:
            out.append(k)
    return out


def _get(item: Any, name: str) -> Any:
    return item.get(name) if isinstance(item, dict) else getattr(item, name, None)


def _title(value: Any) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def run_titles(settings: EvalSettings, run_id: str) -> dict[Key, str]:
    """The run's listing's titles (its prepare's newest complete snapshot, as the map reads it); {} when it has none or
    the read fails (the class is logged)."""
    try:
        snapshots = store._rows_or_empty(
            settings,
            f"SELECT snapshot_id FROM {settings.table('eval_identity_snapshots')} WHERE run_ref = :run_id "
            "AND recorded_by = 'prepare' AND complete = true ORDER BY recorded_at DESC LIMIT 1", {"run_id": run_id})
        if not snapshots:
            return {}
        rows = store._rows_or_empty(
            settings, f"SELECT kind, ref, title FROM {settings.table('eval_identity_assets')} WHERE snapshot_id = :sid",
            {"sid": snapshots[0]["snapshot_id"]})
    except Exception as exc:  # noqa: BLE001 - the names fall back to the citations' text; the class is logged
        logger.warning("Genie One Eval: the run's listing titles weren't read (%s)", type(exc).__name__)
        return {}
    out: dict[Key, str] = {}
    for r in rows:
        k = _key(_CITATION_KIND.get(r.get("kind")), r.get("ref"))
        if k is not None and (t := _title(r.get("title"))):
            out[k] = t
    return out


def _caller_client():
    from backend.services.auth import get_workspace_client

    return get_workspace_client()


def caller_titles(keys: Iterable[Key], client=None) -> dict[Key, str]:
    """The caller's own read of each titled asset's title, by its ref (at most CALLER_READS); one they can't read, or
    any failure, names nothing."""
    wanted = [k for k in keys if k[0] in TITLED_KINDS][:CALLER_READS]
    if not wanted:
        return {}
    try:
        ws = client if client is not None else _caller_client()
    except Exception as exc:  # noqa: BLE001 - no caller client: the citations keep their text
        logger.warning("Genie One Eval: no caller client for titles (%s)", type(exc).__name__)
        return {}
    out: dict[Key, str] = {}
    for kind, ref in wanted:
        try:
            title = ws.genie.get_space(ref).title if kind == "agent" else ws.lakeview.get(ref).display_name
        except Exception:  # noqa: BLE001 - refused, not found or failed: this one keeps its text
            continue
        if (t := _title(title)) is not None:
            out[(kind, ref)] = t
    return out


def titles_for(settings: EvalSettings, run_id: str, keys: list[Key]) -> dict[Key, str]:
    """Each key's title: the run's listing's, else the caller's own read."""
    if not keys:
        return {}
    listed = run_titles(settings, run_id)
    missing = [k for k in keys if k not in listed]
    return {**listed, **(caller_titles(missing) if missing else {})}


def named(citations: list, titles: dict[Key, str]) -> list:
    """The citations with each titled one's label its title; the rest as they are (models or dicts)."""
    return [_relabel(c, titles.get(_key(_get(c, "kind"), _get(c, "ref")) or ("", ""))) for c in citations]


def named_path(path: list, titles: dict[Key, str]) -> list:
    """The path with each citation event to a titled asset labelled by its title."""
    return [_relabel(e, titles.get(_event_key(_get(e, "ref")) or ("", ""))) if _get(e, "kind") == "citation" else e
            for e in path]


def _relabel(item: Any, title: str | None) -> Any:
    if title is None:
        return item
    if isinstance(item, dict):
        return {**item, "label": title}
    return item.model_copy(update={"label": title})


def title_reader(client=None) -> Callable[[str, str], str | None]:
    """A (kind, ref) -> title reader over the caller's own client, each ref read once (the live ask's stream)."""
    seen: dict[Key, str | None] = {}

    def title_of(kind: str, ref: str) -> str | None:
        k = _key(kind, ref)
        if k is None:
            return None
        if k not in seen:
            seen[k] = caller_titles([k], client).get(k) if len(seen) < CALLER_READS else None
        return seen[k]

    return title_of
