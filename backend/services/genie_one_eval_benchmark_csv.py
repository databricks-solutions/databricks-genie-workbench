"""A CSV file of questions, read for a draft (phase 1b; question_set draft.csv).

``parse`` reads the whole file or refuses it (CsvRefused, 422 in words): at most 1 MB and 500 data rows, UTF-8 (a
byte-order mark allowed), a header row with a ``question`` column; ``expected_answer`` and ``expected_sources`` are
optional, every name matched case-insensitively, and any other column is ignored. Each data row becomes a CsvRow: its
fields, or the reason it can't be read (an empty question, or a sources cell that isn't ``kind:ref`` values or bare
three-part names). The draft applies the rows (genie_one_eval_drafts.import_csv), so its own check has the last word.

A bare three-part name reads as a table or metric view through the public asset-kind mapping (contracts/source_kinds),
never a second copy of it. A reason names the column, never the cell's text.
"""

from __future__ import annotations

import csv
import hashlib
import io
import re
from dataclasses import dataclass, field

from genie_one_eval.contracts.source_kinds import expected_source_kind

MAX_BYTES = 1024 * 1024
MAX_ROWS = 500
QUESTION, ANSWER, SOURCES = "question", "expected_answer", "expected_sources"
TOOLS = "expected_tools"  # question_set 1.20
SOURCE_KINDS = ("page", "table_or_metric_view", "agent", "snippet", "dashboard", "mcp_server", "skill")  # 1.32
TOOL_KINDS = ("mcp", "skill", "tool")
_TOOL_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}")
_THREE_PART = re.compile(r"^[^.\s:;]+\.[^.\s:;]+\.[^.\s:;]+$")


class CsvRefused(Exception):
    """The file can't be read as a whole; nothing is added. ``detail`` is in words."""

    def __init__(self, detail: str):
        self.detail = detail
        super().__init__(detail)


@dataclass(frozen=True)
class CsvRow:
    """One data row, numbered from 1 (the first row after the header): its fields, or why it can't be read."""

    row: int
    question: str = ""
    expected_answer: str | None = None
    expected_sources: list[dict] = field(default_factory=list)
    expected_tools: list[dict] = field(default_factory=list)  # question_set 1.20
    reason: str | None = None

    @property
    def question_id(self) -> str:
        """``csv-`` and the first 12 hex of the question text's SHA-256: the same question, the same ID."""
        return "csv-" + hashlib.sha256(self.question.encode("utf-8")).hexdigest()[:12]


def _sources(cell: str) -> list[dict] | None:
    """The sources cell as expected sources, or None when a value is neither ``kind:ref`` nor a three-part name."""
    out: list[dict] = []
    for value in (v.strip() for v in cell.split(";")):
        if not value:
            continue
        kind, sep, ref = value.partition(":")
        if sep and kind.strip() in SOURCE_KINDS and ref.strip():
            source = {"kind": kind.strip(), "ref": ref.strip()}
        elif not sep and _THREE_PART.match(value):
            source = {"kind": expected_source_kind("table"), "ref": value, "name": value}  # 1.108 (B7a): its own name
        else:
            return None
        if (source["kind"], source["ref"]) not in {(s["kind"], s["ref"]) for s in out}:  # one per kind and ref
            out.append(source)
    return out


def parse(content: bytes) -> list[CsvRow]:
    """Every data row of the file, or CsvRefused when the file can't be read as a whole."""
    if len(content) > MAX_BYTES:
        raise CsvRefused(f"The file is larger than {MAX_BYTES // (1024 * 1024)} MB. Split it and upload each part.")
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise CsvRefused("The file isn't UTF-8 text. Save it as CSV UTF-8 and upload it again.") from None
    reader = csv.reader(io.StringIO(text, newline=""))
    try:
        header = next(reader, None)
        if header is None:
            raise CsvRefused("The file is empty. It needs a header row with a question column.")
        names = [h.strip().lower() for h in header]
        if QUESTION not in names:
            raise CsvRefused("The file has no question column. Its first row must name the columns, question first.")
        at = {name: names.index(name) for name in (QUESTION, ANSWER, SOURCES, TOOLS) if name in names}
        rows: list[CsvRow] = []
        for cells in reader:
            if not any(c.strip() for c in cells):
                continue  # a blank line is no row
            if len(rows) == MAX_ROWS:
                raise CsvRefused(f"The file has more than {MAX_ROWS} rows. Split it and upload each part.")
            rows.append(_row(len(rows) + 1, cells, at))
    except csv.Error:
        raise CsvRefused("The file can't be read as CSV. Check its quotes and save it as CSV again.") from None
    return rows


def _cell(cells: list[str], at: dict[str, int], name: str) -> str:
    index = at.get(name)
    return cells[index].strip() if index is not None and index < len(cells) else ""


def _row(number: int, cells: list[str], at: dict[str, int]) -> CsvRow:
    question = _cell(cells, at, QUESTION)
    if not question:
        return CsvRow(row=number, reason="question: the cell is empty")
    sources = _sources(_cell(cells, at, SOURCES))
    if sources is None:
        return CsvRow(row=number, question=question,
                      reason="expected_sources: each value must be kind:ref or a three-part name, separated by ;")
    tools = _tools(_cell(cells, at, TOOLS))
    if tools is None:
        return CsvRow(row=number, question=question,
                      reason="expected_tools: each value must be kind:name (mcp, skill or tool) or a name, separated by ;")
    return CsvRow(row=number, question=question, expected_answer=_cell(cells, at, ANSWER) or None,
                  expected_sources=sources, expected_tools=tools)


def _tools(cell: str) -> list[dict] | None:
    """question_set 1.20: the tools cell as expected tools, each ``kind:name`` or a bare name (kind tool), one
    per kind and name; None when a value is neither."""
    out: list[dict] = []
    for value in (v.strip() for v in cell.split(";")):
        if not value:
            continue
        kind, sep, name = value.partition(":")
        kind, name = (kind.strip(), name.strip()) if sep else ("tool", value)
        if kind not in TOOL_KINDS or not _TOOL_NAME.fullmatch(name):
            return None
        if {"name": name, "kind": kind} not in out:
            out.append({"name": name, "kind": kind})
    return out
