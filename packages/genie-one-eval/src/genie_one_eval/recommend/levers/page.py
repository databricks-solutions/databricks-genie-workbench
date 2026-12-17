"""The page lever: a Genie One Page in Markdown, for the curator.

A new or updated Page has a definition placeholder, the synonyms (the ``key_terms`` of every
grouped diagnosis's question, F-049 r2 R5) and the related assets (the target's name). Conflicting
definitions get a consolidation with the cited and the expected sources (of every member) side by
side. On a Page target (``update_page``, ``consolidate_pages``) the Page's current text is read
through ``ctx.metadata.page``: a readable, published Page's text is ``current_text``, carried
whole in ``content`` at ``current_spans``; an unreadable Page (or no reader) or a draft has no
current text, and a prerequisite says which. The lever never runs for Hidden from this identity:
``levers.build`` sends that to the access lever.

F-049 r2: a draft fills only the one prose field each action marks (``Artifact.prose``): the
definition of ``create_page`` and ``update_page``, the consolidated definition of
``consolidate_pages``. Everything else stays the template's. ``valid`` checks a draft as that
prose: it holds no Markdown structure of its own (no heading, table row or field label).
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers.comment import WHY
from genie_one_eval.recommend.levers.refs import kind_name

DEFINITION = "<to be written by the curator>"
UPDATED = "<updated text>"
CONSOLIDATED = "<one definition for every source above>"
NONE_LISTED = "<none listed>"
NONE_IN_SCOPE = "none in scope"
REVIEW = (("review", "A curator writes the definition; nothing here is applied."),)
PAGE_TEXT_UNREADABLE = ("page_text_unreadable",
                        "The Page's current text couldn't be read: keep its existing text when you apply this.")
PAGE_IS_DRAFT = ("page_is_draft",
                 "The Page is a draft, visible only to its owner, so its text wasn't read: "
                 "review it with its owner before you apply this.")
_NAMED = ("table", "metric_view", "column", "agent", "domain")


def _key_terms(members: Sequence[Diagnosis], ctx: LeverContext) -> list[str]:
    """Every member's question's key terms, in member order, each once."""
    out: list[str] = []
    for d in members:
        q = ctx.questions.get(d.question_id)
        out += [t.strip() for t in (q.key_terms if q is not None else []) if isinstance(t, str) and t.strip()]
    return list(dict.fromkeys(out))


def _related(d: Diagnosis) -> tuple[str, tuple[str, ...]]:
    """The target as the Page's related asset, and the identifier it copies."""
    kind, name = kind_name(d)
    if kind in _NAMED:
        return name, (name,)
    if kind == "page":
        return f"Page {name}", (name,)
    return NONE_IN_SCOPE, ()


def page_text(ctx: LeverContext, page_id: str) -> tuple[str | None, tuple[tuple[str, str], ...]]:
    """(the Page's current text, the prerequisite when there is none to read): a published Page's
    text; unreadable (MetadataAccessError, any failure, no reader, no Page or no text) or a draft,
    None and the prerequisite that says which."""
    if ctx.metadata is None:
        return None, (PAGE_TEXT_UNREADABLE,)
    try:
        meta = ctx.metadata.page(page_id)
    except Exception:  # noqa: BLE001 -- MetadataAccessError or any failure: unreadable, stated
        return None, (PAGE_TEXT_UNREADABLE,)
    if meta is None:
        return None, (PAGE_TEXT_UNREADABLE,)
    if meta.draft is not False:
        return None, (PAGE_IS_DRAFT,)
    text = meta.text
    if not isinstance(text, str):
        return None, (PAGE_TEXT_UNREADABLE,)
    return (text if text.strip() else None), ()


def _artifact(action: str, pieces: list[str | tuple[str]], identifiers: tuple[str, ...],
              current: str | None, prerequisites: tuple[tuple[str, str], ...], prose: str) -> Artifact:
    """The Page's artifact from its pieces: a string as written, a 1-tuple the owner's current text,
    whose span in the content is recorded."""
    content, spans = "", []
    for piece in pieces:
        if isinstance(piece, tuple):
            spans.append((len(content), len(content) + len(piece[0])))
            content += piece[0]
        else:
            content += piece
    return Artifact(lever="page", action=action, content=content, identifiers=tuple(dict.fromkeys(identifiers)),
                    current_text=current, prerequisites=(*REVIEW, *prerequisites), reach="asset",
                    current_spans=tuple(spans), prose=prose)


def _current_pieces(current: str | None, label: str) -> list[str | tuple[str]]:
    return [f"**{label}:**\n\n", (current,), "\n\n"] if current is not None else []


def build(members: Sequence[Diagnosis], ctx: LeverContext) -> Artifact:
    d = members[0]
    kind, name = kind_name(d)
    synonyms = ", ".join(_key_terms(members, ctx)) or NONE_LISTED
    on_page = kind == "page" and (d.category in WHY or d.category == "conflicting_definitions")
    current, prereqs = page_text(ctx, name) if on_page else (None, ())
    if d.category == "conflicting_definitions":
        return _consolidate(members, ctx, synonyms, current, prereqs)
    why = f"{WHY[d.category]}\n\n" if d.category in WHY else ""
    if kind == "page" and d.category in WHY:
        pieces = [f"# Update this Page\n\n**Page:** {name}\n\n{why}", *_current_pieces(current, "Current text"),
                  f"**Definition:** {UPDATED}\n\n**Synonyms:** {synonyms}\n"]
        return _artifact("update_page", pieces, (name,), current, prereqs, UPDATED)
    related, ids = _related(d)
    content = (f"# Definition needed\n\n{why}**Definition:** {DEFINITION}\n\n**Synonyms:** {synonyms}\n\n"
               f"**Related assets:** {related}\n")
    return _artifact("create_page", [content], ids, None, (), DEFINITION)


def _consolidate(members: Sequence[Diagnosis], ctx: LeverContext, synonyms: str, current: str | None,
                 prereqs: tuple[tuple[str, str], ...]) -> Artifact:
    """Every member's cited source and expected sources side by side."""
    cited_pairs = [_related(m) for m in members]
    cited = list(dict.fromkeys(c for c, _ in cited_pairs))
    ids = tuple(i for _, pair_ids in cited_pairs for i in pair_ids)
    expected: list[str] = []
    for m in members:
        q = ctx.questions.get(m.question_id)
        expected += [s.ref for s in (q.expected_sources if q is not None else []) if s.ref]
    expected = list(dict.fromkeys(expected))
    rows = max(1, len(cited), len(expected))
    lines = [f"| {cited[i] if i < len(cited) else ''} | {expected[i] if i < len(expected) else NONE_LISTED} |"
             for i in range(rows)]
    pieces = ["# Consolidate definitions\n\nThe cited and the expected definitions differ.\n\n",
              *_current_pieces(current, "Cited Page's current text"),
              # Each field named for what it holds, the cited source's and the expected's.
              "| Cited | Expected |\n|---|---|\n" + "\n".join(lines) + "\n| <cited source definition> | <expected source definition> |\n\n"
              f"**Consolidated definition:** {CONSOLIDATED}\n\n**Synonyms:** {synonyms}\n"]
    return _artifact("consolidate_pages", pieces, (*ids, *expected), current, prereqs, CONSOLIDATED)


# A line of Markdown structure: a heading, a table row, a rule or a code fence; and a field label.
_STRUCTURE_LINE = re.compile(r"^\s*(#|\||---|```|~~~)")
_FIELD_LABEL = re.compile(r"\*\*[^*\n]+:\*\*")
_PLACEHOLDER = re.compile(r"<[^<>\n]*>")
MAX_PROSE = 2000


def valid_prose(text: str) -> bool:
    """A draft of a marked prose field: non-empty text of at most ``MAX_PROSE`` characters, with no
    structure of its own (no heading, table row, rule, code fence, field label or placeholder), so
    it can't stand in for the parts the template holds."""
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_PROSE:
        return False
    if _FIELD_LABEL.search(text) or _PLACEHOLDER.search(text):
        return False
    return not any(_STRUCTURE_LINE.match(line) for line in text.splitlines())


def valid(text: str) -> bool:
    """A Page draft is the prose of its marked field (``valid_prose``), never a whole Page."""
    return valid_prose(text)
