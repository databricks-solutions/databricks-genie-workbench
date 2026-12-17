"""WI-M3G-06 W-06, the phraser: planted faults, run by path (see plantkit). The layering rule's
plants put a key cell, the rows, the rows hash or the route's SQL into the phrasing input, each by
another way in; the gate's plants let a key value or a copied example through; the rest break pinned
time, the restatement's no-call rule and the fail-closed reads."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

P = "src/genie_one_eval/generate/phrase.py"
T = "-k test_wi_m3g_06_"
CALL = "        raw = complete(PHRASE_V2, phrase_input(r, examples))\n"
EDGES = "r2_a_literal_that_isnt_whole_in_the_question_exempts_nothing"

PLANTS = [
    # the layering rule: only the allow-listed route fields reach the call
    Plant("the key's rows added to the phrasing input", P, CALL,
          '        raw = complete(PHRASE_V2, {**phrase_input(r, examples), "rows": key.rows_sample})\n',
          T + "the_phrasing_input_holds_only_the_allow_listed_route_fields"),
    Plant("key cells passed as style examples", P, CALL,
          "        raw = complete(PHRASE_V2, phrase_input(r, (*examples, *map(str, cells))))\n",
          T + "no_key_value_row_or_hash_reaches_the_phrasing_input"),
    Plant("the rows hash passed as a style example", P, CALL,
          "        raw = complete(PHRASE_V2, phrase_input(r, (*examples, rows_hash)))\n",
          T + "no_key_value_row_or_hash_reaches_the_phrasing_input"),
    Plant("the route's SQL passed as a style example", P, CALL,
          "        raw = complete(PHRASE_V2, phrase_input(r, (*examples, route.sql)))\n",
          T + "no_key_value_row_or_hash_reaches_the_phrasing_input"),
    Plant("the route's run_as passed in the time period", P,
          '        "time_period": {"time_grain": r.time_grain, "as_of": r.as_of, "timezone": r.timezone},\n',
          '        "time_period": {"time_grain": r.time_grain, "as_of": r.as_of, "timezone": r.timezone,\n'
          '                        "run_as": getattr(route, "run_as", None)},\n',
          T + "the_phrasing_input_holds_only_the_allow_listed_route_fields"),
    # the output gate (F-049's matching)
    Plant("a key text cell in the question passes", P,
          "    hits = _text_hits(folded, {t for t in texts if t}) + _number_hits(folded, numbers)\n",
          "    hits = _number_hits(folded, numbers)\n",
          T + "a_question_carrying_a_key_value_is_refused"),
    Plant("a key number in the question passes", P,
          "    hits = _text_hits(folded, {t for t in texts if t}) + _number_hits(folded, numbers)\n",
          "    hits = _text_hits(folded, {t for t in texts if t})\n",
          T + "a_question_carrying_a_key_value_is_refused"),
    # An occurrence is exempt only where a whole route literal covers it entirely
    Plant("r2: substring blanking restored (a literal overlapping a key value exempts it)", P,
          "    if any(not any(a <= start and end <= b for a, b in allowed) for start, end in hits):\n",
          "    if any(not any(a < end and start < b for a, b in allowed) for start, end in hits):\n",
          T + "r2_a_route_literal_inside_a_key_value_exempts_nothing"),
    # No number is exempt by its components
    Plant("r1: a route literal's numbers exempt everywhere (the round-1 bug)", P,
          "    allowed = _literal_spans(folded, _written(r))\n    texts, numbers = set(), set()\n",
          '    allowed = _literal_spans(folded, [*_written(r), *(p for w in _written(r) for p in re.findall(r"\\d+", w))])\n'
          "    texts, numbers = set(), set()\n",
          T + "r1_a_date_component_never_exempts_a_key_number"),
    Plant("r1: no route literal exempt (a whole route date refused)", P,
          "    allowed = _literal_spans(folded, _written(r))\n    texts, numbers = set(), set()\n",
          "    allowed = []\n    texts, numbers = set(), set()\n",
          T + "r1_a_whole_route_date_in_the_question_passes",
          expect=r"\bgenie_one_eval\.generate\.phrase\.PhraseError: key_value_in_question$"),
    Plant("a number stored as text not read as a number", P,
          "            if isinstance(c, str) and (n := canonical_number(c)) is not None:  # a number stored as text\n",
          "            if False:\n",
          T + "a_question_carrying_a_key_value_is_refused"),
    Plant("the rows hash not gated", P,
          "    if rows_hash:\n        texts.add(normalize(rows_hash))\n", "",
          T + "a_question_carrying_a_key_value_is_refused"),
    Plant("the question not folded before matching", P,
          "    folded = _fold(question)\n    allowed = _literal_spans(folded, _written(r))\n    texts, numbers = set(), set()\n",
          "    folded = question\n    allowed = _literal_spans(folded, _written(r))\n    texts, numbers = set(), set()\n",
          T + "a_question_carrying_a_key_value_is_refused"),
    Plant("a cell matched inside a longer word", P,
          "            if want and words[i:i + len(want)] == want:\n",
          "            if want and len(words[i:i + len(want)]) == len(want) and all(\n"
          "                    w.startswith(x) for w, x in zip(words[i:i + len(want)], want)):\n",
          T + "a_route_value_in_the_question_is_not_refused",
          expect=r"\bgenie_one_eval\.generate\.phrase\.PhraseError: key_value_in_question$"),
    Plant("a question copying a style example passes", P,
          "    if normalize(question) in {normalize(e) for e in examples}:\n", "    if False:\n",
          T + "a_question_copying_a_style_example_is_refused"),
    # style examples
    Plant("more than five style examples", P,
          "        if len(out) == MAX_EXAMPLES:\n            break\n", "",
          T + "up_to_five_history_questions_go_as_style_examples"),
    Plant("a non-string history entry skipped, not refused", P,
          "        if not isinstance(q, str):\n            raise PhraseError(\"bad_history\")\n",
          "        if not isinstance(q, str):\n            continue\n",
          T + "a_bad_history_is_refused_before_the_call"),
    # pinned time and the restatement
    Plant("the route's as_of not kept", P,
          "    return Phrasing(question, restatement, PHRASE_V2.ref, r.as_of, scope_timezone)\n",
          "    return Phrasing(question, restatement, PHRASE_V2.ref, None, scope_timezone)\n",
          T + "a_relative_period_keeps_the_routes_as_of_and_the_scopes_timezone"),
    Plant("a timezone other than the scope's accepted", P,
          "    if _zone(r.timezone) != _zone(scope_timezone):\n", "    if _zone(r.timezone) is None:\n",
          T + "a_bad_period_is_refused_before_the_call"),
    Plant("an as_of that isn't a plain ISO date accepted", P,
          "len(as_of) != 10 or date.fromisoformat(as_of).isoformat() != as_of", "len(as_of) != 10",
          T + "a_bad_period_is_refused_before_the_call"),
    Plant("the restatement made by a model call", P,
          "    restatement = restate(r)\n", "    restatement = complete(PHRASE_V2, phrase_input(r, examples))\n",
          T + "the_restatement_is_built_from_the_route_with_no_model_call"),
    Plant("the prompt text changed without a version bump", P,
          '    "You write one question a business user would ask a data assistant.\\n"\n',
          '    "You write one question a user would ask a data assistant.\\n"\n',
          T + "phrase_prompt_hash_is_pinned"),
    # fail-closed reads
    Plant("a partial key phrased", P,
          '    if len(rows) < row_count:\n        raise PhraseError("key_partial")\n', "",
          T + "an_incomplete_key_or_route_is_refused_before_the_call"),
    Plant("a missing key read as no key", P,
          '    if key is None:\n        raise PhraseError("key_missing")\n    if key is NO_KEY:\n',
          "    if key is None or key is NO_KEY:\n",
          T + "a_route_with_no_key_is_phrased_only_when_stated"),
    Plant("a non-finite cell accepted", P,
          "(isinstance(c, float) and math.isfinite(c))", "isinstance(c, float)",
          T + "an_incomplete_key_or_route_is_refused_before_the_call"),
    Plant("a filter item with an extra field accepted", P,
          '        if set(item) != {"dimension", "op", "values"}:\n            raise PhraseError("bad_route")\n', "",
          T + "an_incomplete_key_or_route_is_refused_before_the_call"),
    Plant("the completer's message kept in the error", P,
          "    except Exception as exc:  # a gateway error, a timeout: the code only, never the exception's text\n"
          '        error = PhraseError("completer_error")\n',
          "    except Exception as exc:  # a gateway error, a timeout: the code only, never the exception's text\n"
          '        error = PhraseError("completer_error", str(exc))\n',
          T + "a_completer_error_is_a_phrase_error"),
    Plant("an output with extra keys accepted", P,
          'set(document) != {"question"}', '"question" not in document',
          T + "an_unusable_output_is_refused"),
    Plant("a two-line output accepted", P,
          '    if "\\n" in question or "\\r" in question:\n', "    if False:\n",
          T + "an_unusable_output_is_refused"),
    # qa's semantics r2 evidence: each rule of the gate that no lane test pinned, lost one at a time
    Plant("a literal may start inside a word", P,
          '_LITERAL_START = r"(?<![0-9a-z_])(?<!\\d[.,])"', '_LITERAL_START = r"(?<!\\d[.,])"', T + EDGES),
    Plant("a literal may end inside a word", P,
          '_LITERAL_END = r"(?![0-9a-z_])(?![.,]\\d)"', '_LITERAL_END = r"(?![.,]\\d)"', T + EDGES),
    Plant("a literal may start after a decimal point", P,
          '_LITERAL_START = r"(?<![0-9a-z_])(?<!\\d[.,])"', '_LITERAL_START = r"(?<![0-9a-z_])"', T + EDGES),
    Plant("a literal may end before a decimal point", P,
          '_LITERAL_END = r"(?![0-9a-z_])(?![.,]\\d)"', '_LITERAL_END = r"(?![0-9a-z_])"', T + EDGES),
    Plant("the question folded without NFKC", P,
          '    return unicodedata.normalize("NFKC", text).casefold()', "    return text.casefold()",
          T + "r2_a_key_value_is_found_in_the_nfkc_folded_question"),
    # F-081 (review A P1): a relative period with no as_of is refused in code, whatever the prompt says
    Plant("a relative period with no as_of passes", P,
          "    if r.as_of is None and _unpinned_period(question, r):  # F-081: the period has no as_of to pin it\n"
          "        raise PhraseError(\"bad_as_of\")\n",
          "",
          T + "f081_a_relative_period_with_no_as_of_is_refused_in_code"),
    Plant("the period's words read only when as_of is set", P,
          "    if r.as_of is None and _unpinned_period(question, r):",
          "    if False and _unpinned_period(question, r):",
          T + "f081_the_same_relative_question_is_phrased_when_the_route_pins_an_as_of"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
