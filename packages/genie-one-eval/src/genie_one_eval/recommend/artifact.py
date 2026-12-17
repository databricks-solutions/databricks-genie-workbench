"""What a lever generator hands to ``recommend``.

The shared shape between the lever generators (``recommend/levers/``), the gate
(``recommend/firewall.gate``), the draft brief (``recommend/brief.py``) and ``recommend`` itself,
which builds the record. Nothing here reads, writes or checks anything.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.scorers.context import MetadataReader


@dataclass(frozen=True)
class Artifact:
    """One lever's text for one recommendation, before the gate.

    ``content`` is the finished text the record would carry as ``proposed_content``.
    ``identifiers`` are the values in it copied unchanged from the target's metadata (an asset
    name, a Page, agent or domain ID, a catalog, schema, table or column name, a tag key or
    value read from ``table_tags``): the gate compares each whole (recommendation 1.2
    ``gate.identifiers``). ``current_text`` is the target's current text as its owner wrote it,
    carried over unchanged inside ``content`` (an extended comment), or None: the gate checks the
    text minus it (``gate.checked_text``). ``items`` are extra evidence items, (kind, ref, detail).
    """

    lever: str  # package/recommendation.yaml levers[].id
    action: str  # one of that lever's actions
    content: str
    identifiers: tuple[str, ...] = ()
    current_text: str | None = None
    prerequisites: tuple[tuple[str, str], ...] = ()
    reach: str = "asset"
    items: tuple[tuple[str, str | None, str], ...] = ()
    # F-049 r2: the [start, end) spans of ``content`` where the owner's current text sits, in
    # the representation the lever wrote it (an SQL string literal's doubled quotes, Markdown as is).
    # The gate blanks exactly these; anything the engine adds outside them is checked.
    current_spans: tuple[tuple[int, int], ...] = ()
    # F-049 r2: the one free-prose field a draft may fill, as its placeholder (once in ``content``).
    # None: a draft replaces nothing in ``content`` (a comment's statements are checked whole). The
    # rest of a Page or domain plan (targets, terms, sources, the asset, domain and tag) is never
    # model text.
    prose: str | None = None
    # The metadata the lever selected from a reader, outside any text: (name, value) pairs, such
    # as the domain lever's ("domain", ...), ("tag_key", ...), ("tag_value", ...).
    selected: tuple[tuple[str, str], ...] = ()


class DomainReader(Protocol):
    """Domain membership and names, as the app service principal."""

    def table_tags(self) -> list[dict]:
        """Every ``system.information_schema.table_tags`` row ({catalog_name, schema_name,
        table_name, tag_name, tag_value}). Raises PermissionError when the table is unreadable,
        OSError on any other failure or an incomplete read."""
        ...

    def domain_names(self) -> dict[str, tuple[str, str | None]]:
        """tag_key -> (name, description) from the Domains API; {} when it refuses or fails
        (optional: the plan then uses the tag name as the domain name)."""
        ...


@dataclass
class LeverContext:
    """What the lever generators may read. Every reader is the app service principal's; None
    means it isn't available, and the generator falls back as its AC says."""

    metadata: "MetadataReader | None" = None  # the target's current comment and schema names
    domains: DomainReader | None = None
    eval_principal: str | None = None  # the evaluation identity a grant names
    questions: dict[str, "Question"] = field(default_factory=dict)  # question_id -> Question (seeds only)
    # FX-1 (ADR-120 step 2): persona_id -> the persona's asking group's name, read from the run's persona
    # registry. A persona's access grant names its group, never <evaluation-identity>; a persona with no name here
    # gets the <asking-group> placeholder.
    asking_groups: dict[str, str] = field(default_factory=dict)
