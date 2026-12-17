"""Lane M4 (dev, slice-2 after the generator moved to Opus 5.5): a newer model's reply shapes are read as what they
are. A model may wrap its JSON in one fenced block, with or without leading newlines, and end its one statement with
a semicolon. Those are the same answer, so the parsers read them. Anything else they refused still refuses: two
blocks, text beside the block, or a second statement.

Fakes only (the phrase, round trip and route tests' own doubles); synthetic values."""

from __future__ import annotations

import json

import pytest

from genie_one_eval.generate.phrase import PhraseError
from genie_one_eval.generate.qualify import _answer_sql

from .test_wi_m3g_05_route import ORDERS_SQL, route, writers
from .test_wi_m3g_06_phrase import GOOD, Completer, classes, run  # noqa: F401 -- the autouse fixture

DOC = json.dumps({"question": GOOD})


@pytest.mark.parametrize("raw", [f"```json\n{DOC}\n```", f"\n\n```json\n{DOC}\n```\n", f"```\n{DOC}\n```", f" {DOC} "],
                         ids=["fenced", "leading-newlines", "plain-fence", "whitespace"])
def test_a_question_in_one_fenced_json_block_is_read(raw):
    assert run(complete=Completer(raw=raw)).question == GOOD


@pytest.mark.parametrize("raw", [f"```json\n{DOC}\n```\n```json\n{DOC}\n```", f"Here it is:\n```json\n{DOC}\n```",
                                 f"```json\n{DOC}\n``` thanks", "```json\nnot json\n```", "```sql\nSELECT 1\n```"],
                         ids=["two-blocks", "text-before", "text-after", "fenced-non-json", "sql-fence"])
def test_anything_but_one_json_document_is_still_unparseable(raw):
    with pytest.raises(PhraseError) as err:
        run(complete=Completer(raw=raw))
    assert err.value.args == ("unparseable_output",)


@pytest.mark.parametrize("raw", ['```json\n{"sql": "SELECT 1"}\n```', '\n\n```json\n{"sql": "SELECT 1"}\n```'])
def test_the_round_trips_fenced_json_answer_is_read(raw):
    assert _answer_sql(raw) == "SELECT 1"


def test_the_round_trip_still_refuses_text_beside_its_json():
    assert _answer_sql('Sure: ```json\n{"sql": "SELECT 1"}\n```') is None


OPUS_5_5 = f"```sql\n{ORDERS_SQL};\n```"  # no leading newline, a trailing semicolon; ORDERS_SQL has an aggregate alias
OPUS_4_6 = f"\n\n```sql\n{ORDERS_SQL};\n```"


@pytest.mark.parametrize("answer", [OPUS_5_5, OPUS_4_6, f"{ORDERS_SQL} ;"], ids=["opus-5-5", "opus-4-6", "bare"])
def test_a_writers_one_statement_with_a_trailing_semicolon_runs(answer):
    out, ex, _ = route("table", ws=writers(a=answer))
    assert out.excluded is None and out.key_strength == "inferred"
    assert ex.calls[0][0] == ORDERS_SQL  # the statement as written, without its terminator


@pytest.mark.parametrize("answer", [f"{ORDERS_SQL}; SELECT 1", f"{ORDERS_SQL};;"], ids=["second-statement", "two-terminators"])
def test_a_second_statement_is_still_refused(answer):
    out, ex, _ = route("table", ws=writers(a=answer))
    assert out.excluded is not None and out.excluded.startswith("route_error:") and ex.calls == []  # never run
