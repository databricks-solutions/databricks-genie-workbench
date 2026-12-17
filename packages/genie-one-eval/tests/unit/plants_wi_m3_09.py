"""Planted faults in the signal collectors and the suggestion builder, run by path (see
plantkit). Each breaks one row of lanes/contracts/requirements-f102.md (R-01 to R-05, upstream text) or one
AC, and the named test must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

C = "src/genie_one_eval/signals/collectors.py"
G = "src/genie_one_eval/signals/suggest.py"
T = "tests/unit/test_wi_m3_09_signals.py::"
S = "tests/unit/test_wi_m3_09_sdk_logging.py::"
R2 = "tests/unit/test_wi_m3_09_screening_r2.py::"
SHAPE = "        if _OPAQUE.fullmatch(body) or (pad is not None and len(body) >= _PAD_MIN[pad]):"  # suggest._encoded_shape

PLANTS = [
    # The window, the actions, SELECT only, the exact projection
    Plant("rows outside the window kept", C, "        if not since <= t < until:\n            continue\n", "",
          T + "test_wi_m3_09_collectors_return_only_rows_in_the_window"),
    Plant("an audit action outside the read kept", C,
          "    if action not in AUDIT_ACTIONS.get(service, ()):\n        return None",
          "    if False:\n        return None", T + "test_wi_m3_09_collectors_return_only_rows_in_the_window"),
    Plant("a Page read kept as a Page write", C, "    if action not in PAGE_ACTIONS:\n        return None",
          "    if False:\n        return None", T + "test_wi_m3_09_collectors_return_only_rows_in_the_window"),
    Plant("a statement that isn't one SELECT", C, '    "SELECT usage_start_time, usage_end_time, sku_name',
          '    "WITH b AS (SELECT 1) SELECT usage_start_time, usage_end_time, sku_name',
          T + "test_wi_m3_09_every_statement_is_one_select"),
    Plant("R5: an unlisted, non-banned column selected (request_headers)", C,
          '    "SELECT event_time, action_name, "', '    "SELECT event_time, action_name, request_headers, "',
          T + "test_wi_m3_09_collector_sql_selects_only_allow_listed_columns"),
    Plant("a free-text column selected", C, '"response.status_code AS status_code "\n    "FROM system.access.audit WHERE event_date',
          '"response.status_code AS status_code, request_params[\'feedback_payload\'] AS payload "\n'
          '    "FROM system.access.audit WHERE event_date', T + "test_wi_m3_09_collector_sql_selects_only_allow_listed_columns"),
    # AC-04 and R-01..R-04: fail closed
    Plant("a refused executor read as unread", C, "        denied = exc.access_denied or is_no_access(str(exc))",
          "        denied = False", T + "test_wi_m3_09_audit_unreadable_is_not_evaluable_and_shown_on_suggestions"),
    Plant("an SDK refusal read as unread", C, "        denied = isinstance(exc, (PermissionDenied, NotFound))",
          "        denied = False", T + "test_wi_m3_09_each_collector_fails_closed"),
    Plant("a partial read kept short", C,
          '            return _not_evaluable(source, f"{source}_unread")  # partial: never a short count',
          "            continue", T + "test_wi_m3_09_each_collector_fails_closed"),
    Plant("a truncated read kept", C, "    if result.incomplete is not None:\n", "    if False:\n",
          T + "test_wi_m3_09_each_collector_fails_closed"),
    # upstream text in rows
    Plant("a channel kept as written", C, '"channel": _pick(row.get("channel"), CHANNELS)', '"channel": row.get("channel")',
          T + "test_wi_m3_09_rows_hold_only_allow_listed_keys_and_values"),
    Plant("a rating kept as written", C, '"rating": RATINGS.get(rating) if isinstance(rating, str) else None',
          '"rating": rating', T + "test_wi_m3_09_rows_hold_only_allow_listed_keys_and_values"),
    Plant("an ID kept as written", C, "    return value if isinstance(value, str) and _ID.fullmatch(value) else None",
          "    return value if isinstance(value, str) else None",
          T + "test_wi_m3_09_rows_hold_only_allow_listed_keys_and_values"),
    Plant("N1: match, not fullmatch (a trailing newline passes)", C,
          "    return value if isinstance(value, str) and pattern.fullmatch(value) else UNRECOGNISED",
          "    return value if isinstance(value, str) and pattern.match(value) else UNRECOGNISED",
          T + "test_wi_m3_09_rows_hold_only_allow_listed_keys_and_values"),
    # through the real SDK
    Plant("the read doesn't withhold the SDK's diagnostics", C, "    diagnostics.install()\n", "",
          S + "test_wi_m3_09_collectors_leak_nothing_through_the_real_sdk"),
    Plant("a row printed", C, "    for raw in result.dicts():\n", "    for raw in result.dicts():\n        print(raw)\n",
          S + "test_wi_m3_09_collectors_leak_nothing_through_the_real_sdk"),
    # AC-02, R-05
    Plant("a domain not asked for counted", G, "    if q.domain not in domains or not _DOMAIN.fullmatch(q.domain):",
          "    if not _DOMAIN.fullmatch(q.domain):", T + "test_wi_m3_09_suggestions_carry_domain_frequency_and_draft"),
    Plant("a question outside the window counted", G, "    if not since <= q.asked_at < until:", "    if False:",
          T + "test_wi_m3_09_suggestions_carry_domain_frequency_and_draft"),
    Plant("a suggestion not a draft", G, "frequency=n, draft=True)", "frequency=n, draft=False)",
          T + "test_wi_m3_09_suggestions_carry_domain_frequency_and_draft"),
    Plant("frequency counted by exact text", G, "        key = canonical_question_key(text)\n", "        key = text\n",
          T + "test_wi_m3_09_suggestions_carry_domain_frequency_and_draft"),
    Plant("a writer imported", G, "from collections import Counter\n", "from collections import Counter\nimport shutil\n",
          T + "test_wi_m3_09_suggestions_write_nothing"),
    Plant("unreadable questions read as none", G, '    if questions.status != "ok":', "    if False:",
          T + "test_wi_m3_09_audit_unreadable_is_not_evaluable_and_shown_on_suggestions"),
    Plant("an unreadable signal not shown", G,
          '    reasons = [s.reason for s in signals if s.status != "ok" and s.reason]', "    reasons = []",
          T + "test_wi_m3_09_audit_unreadable_is_not_evaluable_and_shown_on_suggestions"),
    # AC-03 and the fail-closed text rules
    Plant("leaks_context not checked", G,
          '    if state == "read" and any(key in _words(_decoded(c)) for c in texts):', "    if False:",
          T + "test_wi_m3_09_a_question_in_its_context_is_dropped_leaks_context"),
    Plant("principals not checked", G, "    if _PRINCIPAL.search(normal) or _holds_token(normal, principals):",
          "    if False:", T + "test_wi_m3_09_a_suggestion_never_carries_a_secret_principal_or_data_value"),
    Plant("secrets not checked", G, "    if _SECRET.search(normal):", "    if False:",
          T + "test_wi_m3_09_a_suggestion_never_carries_a_secret_principal_or_data_value"),
    Plant("data values not checked", G, "    if _DATA_VALUE.search(normal) or _holds_token(normal, data_values):",
          "    if False:", T + "test_wi_m3_09_a_suggestion_never_carries_a_secret_principal_or_data_value"),
    Plant("a suggestion printed", G, "        key = canonical_question_key(text)\n",
          "        print(text)\n        key = canonical_question_key(text)\n",
          T + "test_wi_m3_09_upstream_text_reaches_no_log_or_stream"),
    # Protected values
    Plant("R1: the length exemption back (tokens of 3+ only)", G,
          "for t in _TOKEN.findall(_decoded(str(v)).casefold()) if len(t) >= 2)",
          "for t in _TOKEN.findall(_decoded(str(v)).casefold()) if len(t) >= 3)",
          R2 + "test_wi_m3_09_r2_every_token_of_a_protected_value_is_protected"),
    Plant("R1: the whole value matched, not its tokens", G,
          "for t in _TOKEN.findall(_decoded(str(v)).casefold()) if len(t) >= 2)",
          "for t in [_decoded(str(v)).casefold()] if len(t) >= 2)",
          R2 + "test_wi_m3_09_r2_every_token_of_a_protected_value_is_protected"),
    Plant("R1: the question not case-folded", G, "not protected.isdisjoint(_TOKEN.findall(normal.casefold()))",
          "not protected.isdisjoint(_TOKEN.findall(normal))",
          R2 + "test_wi_m3_09_r2_every_token_of_a_protected_value_is_protected"),
    # One bounded normalisation, ambiguous_encoding
    Plant("R2: a decoded form that differs is classified, not refused", G,
          '    if spaced != _SPACE.sub(" ", text).strip() or _encoded_shape(spaced):',
          "    if _encoded_shape(spaced):", R2 + "test_wi_m3_09_r2_normalised_once_and_ambiguous_encoding_refused"),
    # review r1 R2, round 3: refused by shape
    Plant("R2r3: (a) the opaque-run shape not checked", G, SHAPE,
          "        if pad is not None and len(body) >= _PAD_MIN[pad]:",
          R2 + "test_wi_m3_09_r3_an_encoding_shaped_token_is_refused_by_shape_alone"),
    Plant("R2r3: (b) the padded-run shape not checked", G, SHAPE, "        if _OPAQUE.fullmatch(body):",
          R2 + "test_wi_m3_09_r3_an_encoding_shaped_token_is_refused_by_shape_alone"),
    Plant("R2r3: (a) back to a 16-character floor", G, '[A-Za-z0-9+/_-]{8,}")  # fullmatch', '[A-Za-z0-9+/_-]{16,}")  # fullmatch',
          R2 + "test_wi_m3_09_r3_an_encoding_shaped_token_is_refused_by_shape_alone"),
    # (round 3's "(a) by search" plant is gone: on a maximal run, search and fullmatch are the same test.)
    Plant("R2r3: an encoding exemption for printable decodes", G,
          '    if spaced != _SPACE.sub(" ", text).strip() or _encoded_shape(spaced):',
          '    if spaced != _SPACE.sub(" ", text).strip() or (_encoded_shape(spaced) and not spaced.isprintable()):',
          R2 + "test_wi_m3_09_r3_an_encoding_shaped_token_is_refused_by_shape_alone"),
    # review r1 R2, round 4 (past the cap): edge punctuation; = filters exempt
    Plant("R2r4: whole whitespace tokens only (round 3: qa's ?, ) and . forms go through)", G,
          "    for run in _RUN.finditer(spaced):",
          "    for run in filter(None, (_RUN.fullmatch(w) for w in spaced.split())):",
          R2 + "test_wi_m3_09_r4_an_encoding_with_edge_punctuation_is_refused"),
    Plant("R2r4: the shape test reads the collapsed text (round 3: year = 2025 refused)", G,
          '    if spaced != _SPACE.sub(" ", text).strip() or _encoded_shape(spaced):',
          '    if spaced != _SPACE.sub(" ", text).strip() or _encoded_shape(_AROUND.sub(r"\\1", spaced)):',
          R2 + "test_wi_m3_09_r4_a_comparison_operator_never_counts_as_padding"),
    Plant("R2r4: any = counts as padding (ab= and a== refused)", G, '_PAD_MIN = {"=": 3, "==": 2}',
          '_PAD_MIN = {"=": 1, "==": 1}', R2 + "test_wi_m3_09_r4_a_trailing_equals_counts_only_on_a_base64_quantum"),
    Plant("R2r4: 4+ characters before the = (TQ== and TWE= go through)", G, '_PAD_MIN = {"=": 3, "==": 2}',
          '_PAD_MIN = {"=": 4, "==": 4}', R2 + "test_wi_m3_09_r4_a_trailing_equals_counts_only_on_a_base64_quantum"),
    Plant("R2r4: the two quanta swapped (TQ== goes through, ab= refused)", G, '_PAD_MIN = {"=": 3, "==": 2}',
          '_PAD_MIN = {"=": 2, "==": 3}', R2 + "test_wi_m3_09_r4_a_trailing_equals_counts_only_on_a_base64_quantum"),
    Plant("R2r4: padding not read with its run (TQ== and TWE= go through)", G,
          '(?P<pad>={1,2})?")  # finditer', '(?P<pad>(?!))?")  # finditer',
          R2 + "test_wi_m3_09_r4_a_trailing_equals_counts_only_on_a_base64_quantum"),
    # review r1 R2, round 5 (the lead's design fix, qa's e46d2720): every maximal base64-alphabet run
    Plant("R2r5: runs split at whitespace only (round 4: qa's comma-joined and possessive forms go through)", G,
          "    for run in _RUN.finditer(spaced):",
          '    for run in filter(None, (_RUN.fullmatch(re.sub(r"^[^A-Za-z0-9+/_-]+|[^A-Za-z0-9+/_=-]+$", "", w)) '
          "for w in spaced.split())):",
          R2 + "test_wi_m3_09_r5_an_encoding_joined_to_other_text_is_refused"),
    Plant("R2r5: the apostrophe taken into a run (the possessive goes through)", G,
          '_RUN = re.compile(r"(?P<body>[A-Za-z0-9+/_-]+)', "_RUN = re.compile(r\"(?P<body>[A-Za-z0-9+/_'-]+)",
          R2 + "test_wi_m3_09_r5_an_encoding_joined_to_other_text_is_refused"),
    Plant("R2r5: a comma taken into a run (Contoso,Q29u... goes through)", G,
          '_RUN = re.compile(r"(?P<body>[A-Za-z0-9+/_-]+)', '_RUN = re.compile(r"(?P<body>[A-Za-z0-9+/_,-]+)',
          R2 + "test_wi_m3_09_r5_every_joiner_outside_the_alphabet_ends_a_run"),
    Plant("R2r5: the mixed rule widened to 6 (an everyday question moves)", G, '[A-Za-z0-9+/_-]{8,}")  # fullmatch',
          '[A-Za-z0-9+/_-]{6,}")  # fullmatch', R2 + "test_wi_m3_09_r5_qa_everyday_questions_are_measured"),
    # review r1 R3, round 3: the container validated once
    Plant("R3r3: a str or generator taken as texts", G,
          "    if not isinstance(read, ContextRead) or not isinstance(read.texts, (tuple, list)):",
          "    if not isinstance(read, ContextRead):",
          R2 + "test_wi_m3_09_r3_a_context_container_other_than_a_tuple_or_list_of_str_is_unavailable"),
    Plant("R3r3: a set taken as texts", G, "not isinstance(read.texts, (tuple, list)):",
          "not isinstance(read.texts, (tuple, list, set, frozenset)):",
          R2 + "test_wi_m3_09_r3_a_context_container_other_than_a_tuple_or_list_of_str_is_unavailable"),
    Plant("R3r3: the container not materialised once", G, "    texts = tuple(read.texts)\n", "    texts = read.texts\n",
          R2 + "test_wi_m3_09_r3_the_context_is_materialised_once_for_both_uses"),
    Plant("R2: no NFKC", G, '    return unicodedata.normalize("NFKC", html.unescape(unquote(text)))',
          "    return html.unescape(unquote(text))", R2 + "test_wi_m3_09_r2_normalised_once_and_ambiguous_encoding_refused"),
    Plant("R2: the context not decoded for the leak check", G, "key in _words(_decoded(c)) for c in",
          "key in _words(c) for c in", R2 + "test_wi_m3_09_r2_entity_encoded_context_still_catches_a_leak"),
    # A domain's context must have been read
    Plant("R3: an unavailable context read as empty", G,
          '    if state == CONTEXT_UNAVAILABLE:\n        return CONTEXT_UNAVAILABLE, ""',
          '    if False:\n        return CONTEXT_UNAVAILABLE, ""',
          R2 + "test_wi_m3_09_r2_a_domain_gets_suggestions_only_when_its_context_was_read"),
    Plant("R3: a read that read nothing accepted", G, '    if read.status == "read" and texts:', '    if read.status == "read":',
          R2 + "test_wi_m3_09_r2_a_domain_gets_suggestions_only_when_its_context_was_read"),
    Plant("R3: a failed read taken as confirmed empty", G,
          '    if read.status == "confirmed_empty" and not texts:',
          '    if read.status in ("confirmed_empty", "failed") and not texts:',
          R2 + "test_wi_m3_09_r2_a_domain_gets_suggestions_only_when_its_context_was_read"),
    # qa's F-102 AC map, row 09.5: a domain with no question in the window shows no error
    Plant("an empty window recorded as a reason", G,
          "    for d in domains:\n        ranked = ",
          '    for d in domains:\n        if not counts[d] and dropped["outside_window"]:\n'
          '            reasons.append("outside_window")\n        ranked = ',
          T + "test_wi_m3_09_a_domain_whose_questions_all_fall_outside_the_window_has_none_and_no_error"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
