"""The recommendation templates (package/recommendation.yaml levers).

One lever and action per diagnosis category, chosen by the target's kind. Each artifact is one of
the registered ``FORMS`` (fixed text written here) filled only with identifier slots: an asset
name, a Page or agent ID, a question ID, or a privilege, each matching its pattern in ``SLOTS``.
Never a question's text, a result value or the reference SQL, which belong in the evidence
. From F-049 these are the fallback forms of the lever generators
(``recommend/levers``), and every text, template or AI draft, goes through the one gate
(``firewall.gate``, recommendation 1.3) by its destination; the shape rule is retired.

Hidden from this identity never gets a ``create_*`` action: the access lever runs instead.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.question_set import QUESTION_ID_PATTERN

TABLE_KINDS = ("table", "metric_view", "column")
_NAMED = (*TABLE_KINDS, "agent", "domain")  # the asset kinds a {name} slot names in a consolidate form

# Slot name -> the only values it may hold.
_UC_PART = r"[A-Za-z0-9_]+"
SLOTS: dict[str, re.Pattern] = {
    "name": re.compile(rf"{_UC_PART}(\.{_UC_PART}){{0,3}}"),  # catalog.schema.name[.column]
    "page": re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"),
    "question_id": re.compile(QUESTION_ID_PATTERN.strip("^$")),
    "privilege": re.compile(r"(USE CATALOG|USE SCHEMA|SELECT)"),
}

_REVIEW_OWNER = "The source owner writes the description; nothing here is applied."
_REVIEW_CURATOR = "A curator writes the definition; nothing here is applied."
# A-34 (F-049 r2): a column's own comment can't be read, so applied as written a column comment
# would replace one. The warning is a prerequisite, which no draft rewrites, on every column comment.
KEEP_EXISTING_TEXT = ("keep_existing_text",
                      "The column's current comment couldn't be read: keep any existing text when you apply this.")
_GRANT = ("-- Grant access, or confirm it's intentional.\n"
          "GRANT {privilege} ON TABLE {name} TO `<evaluation-identity>`;\n")
_CONFIRM_NAME = "-- Confirm whether the evaluation identity should see {name}.\n"
_CONFIRM_PAGE = "-- Confirm whether the evaluation identity should see Page {page}.\n"
_CONFIRM_QUESTION = "-- Confirm what the evaluation identity should see for question {question_id}.\n"
_COMMENT = ("-- {why}\n-- Extend the existing comment; never replace it silently.\n"
            "COMMENT ON TABLE {name} IS '<extended description>';\n")
_WHY = {
    "stale_context": "The cited description is older than the expected source, or changed.",
    "vague_context": "The cited description wasn't enough to answer.",
    "unsupported_claim": "The answer stated something the description doesn't support.",
    "out_of_scope_source": "The answer read a source outside this scope instead of this one.",  # lane Q26j
}
# recommendation 1.10: an out-of-scope cause on the scope's domain. The reached agent
# or source is in the evidence, never a slot.
_SCOPE_WHY = ("Genie One answered a question about this scope's data from a Genie Agent or source outside the "
              "scope. Check that the scope's assets carry this domain's tag, and that the domain's description "
              "says what they answer, so Genie One routes to them.\n")
_SCOPE_DOMAIN = "# Keep this scope's questions on its own assets\n\n**Domain:** {name}\n\n" + _SCOPE_WHY
# A tag key that isn't one name-shaped token (a Parent/Child key) is never a slot: the form names no domain.
_SCOPE_DOMAIN_NONE = "# Keep this scope's questions on its own assets\n\n**Domain:** this scope's domain\n\n" + _SCOPE_WHY
OUT_OF_SCOPE = ("out_of_scope_agent", "out_of_scope_source")
_CREATE_NAME = "# Definition needed\n\n**Asset:** {name}\n\n**Definition:** <to be written by the curator>\n\n**Related assets:** <list>\n"
_CREATE_NONE = "# Definition needed\n\n**Asset:** none in scope\n\n**Definition:** <to be written by the curator>\n\n**Related assets:** <list>\n"
_UPDATE_PAGE = "# Update this Page\n\n**Page:** {page}\n\n{why}\n\n**Definition:** <updated text>\n"
_CREATE_WHY = "# Definition needed\n\n{why}\n\n**Definition:** <to be written by the curator>\n"
_CONSOLIDATE = ("# Consolidate definitions\n\n**Cited:** {cited}\n\nThe cited and the expected definitions differ.\n\n"
                "| Cited | Expected |\n|---|---|\n| <cited source definition> | <expected source definition> |\n")
# No cited asset (an empty asset_ref): no slot to fill, as _CREATE_NONE for the other categories.
_CONSOLIDATE_NONE = _CONSOLIDATE.replace("{cited}", "none in scope")
_SEEDS = '{{"seeds": [{{"question_id": "{question_id}", "source": "question_set"}}]}}\n'
_BENCHMARK = ("# Reference query to review\n\n**Question:** {question_id}\n\n"
              "The reference query's rows were judged wrong for the question. "
              "Check it against the evidence and fix the question set.\n")
# The fixed sentences a form may carry in its {why} slot, and the cited-ref forms of {cited}.
FIXED_SLOTS: dict[str, tuple[str, ...]] = {"why": tuple(_WHY.values())}


def _expand(form: str) -> tuple[str, ...]:
    """A form with its {why} sentence fixed in, once per allowed sentence: {why} is never a slot."""
    if "{why}" not in form:
        return (form,)
    return tuple(form.replace("{why}", w) for w in FIXED_SLOTS["why"])


# Every form the firewall admits, after its fixed sentences are filled in. {cited} is a {name} or
# {page} slot, written into its own forms below.
FORMS: frozenset[str] = frozenset(
    f
    for form in (_GRANT, _CONFIRM_NAME, _CONFIRM_PAGE, _CONFIRM_QUESTION, _COMMENT, _CREATE_NAME, _CREATE_NONE,
                 _UPDATE_PAGE, _CREATE_WHY, _CONSOLIDATE.replace("{cited}", "{name}"),
                 _CONSOLIDATE.replace("{cited}", "Page {page}"), _CONSOLIDATE_NONE, _SEEDS, _BENCHMARK, _SCOPE_DOMAIN, _SCOPE_DOMAIN_NONE)
    for f in _expand(form)
)


@dataclass(frozen=True)
class Template:
    lever: str
    action: str
    form: str  # one of FORMS
    slots: dict[str, str] = field(default_factory=dict)
    prerequisites: tuple[tuple[str, str], ...] = ()
    reach: str = "asset"

    @property
    def content(self) -> str:
        return self.form.format(**self.slots)

    @property
    def identifier_spans(self) -> tuple[tuple[int, int], ...]:
        """The ``[start, end)`` span of each slot value in ``content``: the identifiers copied from
        the target's metadata (recommendation 1.2 ``gate.identifiers``). Rendered piece by piece
        from the form, so each span is exactly where its slot went."""
        spans, pos = [], 0
        for piece in _FORM_PIECE.finditer(self.form):
            literal, name = piece.group("literal"), piece.group("name")
            if literal is not None:
                pos += len(literal.replace("{{", "{").replace("}}", "}"))
            else:
                value = self.slots[name]
                spans.append((pos, pos + len(value)))
                pos += len(value)
        return tuple(spans)


# A form read as its pieces: literal text (with {{ and }} escapes) or one {slot}.
_FORM_PIECE = re.compile(r"(?P<literal>(?:\{\{|\}\}|[^{}])+)|\{(?P<name>[a-z_]+)\}")


def target_ref(d: Diagnosis) -> str:
    """The asset to change, or the question itself when no asset is known."""
    return d.asset_ref or f"question:{d.question_id}"


def _kind_name(ref: str) -> tuple[str, str]:
    kind, _, name = ref.partition(":")
    return kind, name


def _why(form: str, category: str) -> str:
    return form.replace("{why}", _WHY[category])


# FD-15 (diagnosis 1.26): the answer cited a less certified source than the expected one. The curator decides; nothing is applied.
_CERTIFIED = ("Point Genie One at {name}, the certified source this question expects: the answer cited a less certified "
              "source. The curator decides; nothing here is applied.")
_CERTIFIED_NONE = ("Point Genie One at the certified source this question expects: the answer cited a less certified source. "
                   "The curator decides; nothing here is applied.")


def template(d: Diagnosis, missing_privilege: str | None = None) -> Template:
    target = target_ref(d)
    kind, name = _kind_name(target)
    c, qid = d.category, d.question_id
    owner = (("review", _REVIEW_OWNER),)
    curator = (("review", _REVIEW_CURATOR),)
    if c == "hidden_from_identity":
        access = (("access", "Confirm the evaluation identity should see this asset."),)
        if kind in TABLE_KINDS and missing_privilege:
            return Template("access", "grant_access", _GRANT, {"privilege": missing_privilege, "name": name}, access)
        if kind in TABLE_KINDS:
            return Template("access", "confirm_intent", _CONFIRM_NAME, {"name": name}, access)
        if kind == "page":
            return Template("access", "confirm_intent", _CONFIRM_PAGE, {"page": name}, access)
        return Template("access", "confirm_intent", _CONFIRM_QUESTION, {"question_id": qid}, access)
    if c in OUT_OF_SCOPE and kind == "domain":
        review = (("review", "A domain curator (MANAGE DOMAIN) checks the tags; nothing here is applied."),)
        if SLOTS["name"].fullmatch(name):
            return Template("domain", "assign_domain", _SCOPE_DOMAIN, {"name": name}, review, reach="domain")
        return Template("domain", "assign_domain", _SCOPE_DOMAIN_NONE, {}, review, reach="domain")
    if c == "out_of_scope_agent":
        return Template("auto_optimize_seeds", "seed_benchmark", _SEEDS, {"question_id": qid},
                        (("review", "Run Auto-Optimize on the agent with these seeds."),))
    if c == "missing_context":
        if kind in TABLE_KINDS:
            return Template("page", "create_page", _CREATE_NAME, {"name": name}, curator)
        return Template("page", "create_page", _CREATE_NONE, {}, curator)
    if c in _WHY:
        if kind in TABLE_KINDS:
            prereqs = (*owner, KEEP_EXISTING_TEXT) if kind == "column" else owner
            return Template("comment", "extend_comment", _why(_COMMENT, c), {"name": name}, prereqs)
        if kind == "page":
            return Template("page", "update_page", _why(_UPDATE_PAGE, c), {"page": name}, curator)
        return Template("page", "create_page", _why(_CREATE_WHY, c), {}, curator)
    if c == "conflicting_definitions":
        if kind == "page":
            return Template("page", "consolidate_pages", _CONSOLIDATE.replace("{cited}", "Page {page}"), {"page": name}, curator)
        if kind in _NAMED:
            return Template("page", "consolidate_pages", _CONSOLIDATE.replace("{cited}", "{name}"), {"name": name}, curator)
        # No cited asset: the question fallback (qa's al-m1-04), never its ID in a name slot.
        return Template("page", "consolidate_pages", _CONSOLIDATE_NONE, {}, curator)
    if c in ("wrong_agent", "wrong_query_in_agent"):
        return Template("auto_optimize_seeds", "seed_benchmark", _SEEDS, {"question_id": qid},
                        (("review", "Run Auto-Optimize on the agent with these seeds."),))
    if c == "benchmark_fix":
        return Template("benchmark_fix", "fix_reference", _BENCHMARK, {"question_id": qid},
                        (("review", "The question-set author decides; nothing here is applied."),))
    if c == "uncertified_source":  # diagnosis 1.26: the expected certified source, named for the curator to point at
        if kind in _NAMED:
            return Template("page", "point_to_certified", _CERTIFIED, {"name": name}, curator)
        return Template("page", "point_to_certified", _CERTIFIED_NONE, {}, curator)
    raise ValueError(f"category: no template for {c}")
