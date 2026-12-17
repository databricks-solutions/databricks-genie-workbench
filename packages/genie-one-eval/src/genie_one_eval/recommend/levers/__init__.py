"""The P0 lever generators (WI-M2-20, F-049, AC-25 to AC-29; package/recommendation.yaml 1.3 levers).

``build`` gives a diagnosis its lever's artifact, always one:

- Hidden from this identity: the access lever (a grant or a confirmation), never a ``create_*``.
- Missing context on a table or metric view no domain names: the domain lever's plan; else, or
  with ``table_tags`` unreadable, the page lever (``create_page``).
- Stale, vague or unsupported context: the comment lever on a table, metric view or column
  (``add_comment`` when no current comment can be read), else the page lever.
- Conflicting definitions: the page lever's consolidation.
- Wrong agent or wrong query inside an agent: Auto-Optimize seeds.
- Benchmark fix: the question-set author's review (``templates``).

``build`` takes a group's member diagnoses, ``members[0]`` the primary (F-049 r2, R5).
``validate`` checks a text as an artifact of a lever (W-11 runs it on drafts; a comment against
the diagnosed target, R3). ``final_items`` is the evidence of the text that ships (R7). Nothing here
applies anything or runs a statement; the one read is ``readers.SqlDomainReader``'s SELECT.
"""

from __future__ import annotations

from collections.abc import Sequence

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend import templates
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers import (
    access,
    auto_optimize_seeds,
    comment,
    domain,
    gso_handoff,
    page,
    repeatability_note,
    revoke_sql,
)
from genie_one_eval.recommend.levers.invariants import shortfall
from genie_one_eval.recommend.levers.readers import (
    DomainNames,
    SqlDomainReader,
    WorkspaceDomains,
    names_from_pages,
)

CONTEXT = ("stale_context", "vague_context", "unsupported_claim")
SEEDED = ("wrong_agent", "wrong_query_in_agent")
LEVERS = ("comment", "page", "domain", "access", "auto_optimize_seeds", "benchmark_fix", "access_removal",
          "gso_handoff", "repeatability_note")
TOO_MUCH = "too_much_access"  # FX-1 (ADR-120 step 2): a persona's answer used an asset outside its scope


def from_template(t: templates.Template) -> Artifact:
    """A template as an Artifact: its slot values are the identifiers it copied."""
    return Artifact(lever=t.lever, action=t.action, content=t.content,
                    identifiers=tuple(dict.fromkeys(v for v in t.slots.values() if v)),
                    prerequisites=t.prerequisites, reach=t.reach)


def _domain_or_page(members: Sequence[Diagnosis], ctx: LeverContext) -> Artifact:
    try:
        plan = domain.build(members[0], ctx)
    except Exception:  # noqa: BLE001 -- any reader failure keeps the page lever (AC-27)
        plan = None
    return plan if plan is not None else page.build(members, ctx)


def build(members: Sequence[Diagnosis] | Diagnosis, missing_privilege: str | None, ctx: LeverContext) -> Artifact:
    """The artifact of one group: ``members`` share the target and category, ``members[0]`` is the
    primary (F-049 r2, R5). Seeds take every member's question; a Page every member's key terms and
    sources. A lone Diagnosis is a group of one."""
    if isinstance(members, Diagnosis):
        members = (members,)
    members = tuple(members)
    if not members:
        raise ValueError("members: a group has at least one diagnosis")
    d = members[0]
    c = d.category
    if c == "hidden_from_identity":
        return access.build(members, missing_privilege, ctx)  # FX-1: one GRANT per persona's asking group
    if c == TOO_MUCH:
        return revoke_sql.build(members, ctx)
    if c == "ambiguous_repeatable":  # ADR-120 step 5: a note for the agent's author; the app changes nothing
        return repeatability_note.build(members, ctx)
    # recommendation 1.10 (lane Q26j, ADR-116): an out-of-scope cause's lever is its subject's. On the scope's
    # domain, the domain lever's note; on an agent, its seeds; on a source, that source's comment.
    if c in templates.OUT_OF_SCOPE and (d.asset_ref or "").startswith("domain:"):
        return from_template(templates.template(d))
    if c == "out_of_scope_agent":
        return auto_optimize_seeds.build(members, ctx) or from_template(templates.template(d))
    if c == "out_of_scope_source":
        on_source = comment.build(d, ctx)
        return on_source if on_source is not None else page.build(members, ctx)
    if c == "vague_context" and (d.asset_ref or "").startswith("agent:"):
        # ADR-120 step 3: an agent's vague context is its instructions (GSO lever 5), handed off, never started here.
        handoff = gso_handoff.build(members, ctx)
        if handoff is not None:
            return handoff
    if c == "missing_context":
        return _domain_or_page(members, ctx)
    if c in CONTEXT:
        return comment.build(d, ctx) or page.build(members, ctx)
    if c == "conflicting_definitions":
        return page.build(members, ctx)
    if c in SEEDED:
        return auto_optimize_seeds.build(members, ctx) or from_template(templates.template(d))
    return from_template(templates.template(d, missing_privilege))


def final_items(artifact: Artifact, final_text: str, *, target: str | None = None) -> tuple[tuple[str, str | None, str], ...]:
    """The artifact's evidence items for the text that ships (``final_text``: the template or the
    validated draft, F-049 r2 R7): the comment lever's ``comment_diff`` is the current text against
    the comment ``final_text`` sets. ``target`` is the item's ref (pass the recommendation's
    target_ref: the Artifact doesn't hold it); None without it. Raises ValueError when a comment
    ``final_text`` sets no comment (it never passed ``validate``)."""
    items = tuple(artifact.items)
    if artifact.lever != "comment":
        return items
    return (*items, comment.diff_item(artifact, final_text, target))


def fill(artifact: Artifact, prose: str) -> str:
    """The artifact's content with its one marked prose field (``Artifact.prose``) holding ``prose``
    (F-049 r2 N1): every other part stays the template's. Raises ValueError when the artifact marks
    no field, or its placeholder isn't in the content exactly once."""
    if artifact.prose is None or artifact.content.count(artifact.prose) != 1:
        raise ValueError("artifact: no single marked prose field")
    head, _, tail = artifact.content.partition(artifact.prose)
    return head + prose.strip() + tail


def validate(lever: str, text: str, *, current_text: str | None = None, target: str | None = None) -> bool:
    """Whether ``text`` is a valid draft for ``lever``: comment statements that parse, each a
    comment on exactly the diagnosed ``target`` (a target ref, R3), keeping ``current_text`` whole at
    their start (no target: invalid); for a Page or a domain plan, the prose of its marked field and
    nothing else (``page.valid_prose``, N1); a grant or a confirmation for access, the seeds' JSON.
    Any other lever, or any error, is False."""
    if not isinstance(text, str):
        return False
    try:
        if lever == "comment":
            return comment.valid(text, current_text, target)
        if lever == "page":
            return page.valid(text)
        if lever == "domain":
            return domain.valid(text)
        if lever == "access":
            return access.valid(text)
        if lever == "access_removal":
            return revoke_sql.valid(text)
        if lever == "gso_handoff":
            return gso_handoff.valid(text)
        if lever == "repeatability_note":
            return repeatability_note.valid(text)
        if lever == "auto_optimize_seeds":
            return auto_optimize_seeds.valid(text)
        if lever == "benchmark_fix":
            return bool(text.strip())
    except Exception:  # noqa: BLE001 -- a check that fails is a text that doesn't validate
        return False
    return False


# The readers are exported from here (W-11 builds WorkspaceDomains): named so they read as used.
READERS = (DomainNames, SqlDomainReader, WorkspaceDomains, names_from_pages)
# N1's invariants (levers/invariants.py) are exported from here: recommend runs them on the final text.
CHECKS = (shortfall,)
