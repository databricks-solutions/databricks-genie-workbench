"""F-078's planted faults (lane routes' FAIL CLOSED rules and R-01 to R-03): run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m3g_05_route.py::"
T34 = "tests/unit/test_wi_m3g_34_route.py::"
ROUTE = "src/genie_one_eval/generate/route.py"
DIAG = "src/genie_one_eval/diagnostics.py"
TC = "tests/unit/test_wi_m3g_05_model_client_logging.py::"
LEAK = "test_wi_m3g_05_route_leaks_nothing_through_the_real_model_client"
FIELDS = "test_wi_m3g_05_a_writers_sql_runs_only_over_listed_fields"
SQLCHECK = "src/genie_one_eval/sqlcheck.py"
SCOPE = "src/genie_one_eval/generate/scope.py"
RO = "tests/unit/test_wi_m1_06_exact_checks.py::test_wi_m1_06_reference_sql_must_be_read_only"

PLANTS = [
    # A key comes only from one complete, executed result.
    Plant("an incomplete result keyed", ROUTE,
          "    if (result.incomplete is not None or ", "    if (",
          T + "test_wi_m3g_05_key_from_result_refuses_incomplete"),
    Plant("an executor answer that isn't a Key accepted", ROUTE,
          "    if not isinstance(key, Key):\n        raise _Stop(\"IncompleteResult\")", "    pass",
          T + "test_wi_m3g_05_executor_error_excluded_with_its_class"),
    Plant("an exception's text kept as the reason", ROUTE,
          "        raise _stop(_class_name(exc), detail=detail) from None\n    if not isinstance(key, Key):",
          "        raise _stop(str(exc), detail=detail) from None\n    if not isinstance(key, Key):",
          T + "test_wi_m3g_05_executor_error_excluded_with_its_class"),
    # A view whose certification was read is built with no model call (F-141 step b: never by the forecast word).
    Plant("the governed path calls a writer", ROUTE,
          '        _reads(sql, {ref}, ref)\n        matching = _over(curated, ref)',
          "        _reads(sql, {ref}, ref)\n        if writers:\n            writers[0](ROUTE_SQL_V2, {})\n"
          '        matching = _over(curated, ref)',
          T + "test_wi_m3g_05_governed_route_no_model_call"),
    Plant("the governed path removed", ROUTE,
          '    if owner and cell.route_type == "metric_view":  # a lookup too (ADR-055); certified or not',
          "    if False:  #",
          T + "test_wi_m3g_05_governed_route_no_model_call"),
    Plant("governed SQL written by hand, not by measure_sql", ROUTE,
          "            sql = measure_sql(sem, cell.measure, group_by=group_by, filters=filters, time_grain=cell.time_grain)",
          '            sql = "SELECT region, MEASURE(`net_revenue`) FROM main.demo.mv_revenue GROUP BY region"',
          T + "test_wi_m3g_05_governed_route_no_model_call"),
    # levels.route_level refuses an owner's level over an unread certification too, so these two raise, never key.
    Plant("built by route type alone, the certification unread", ROUTE,
          '    if owner and cell.route_type == "metric_view"',
          '    if cell.route_type == "metric_view"',
          T + "test_wi_m3g_05_governed_route_no_model_call", expect="has no owner's level"),
    # A table's curated statement only over a table whose certification was read, and only its one.
    Plant("a curated statement taken over a table whose certification wasn't read", ROUTE,
          "    if owner:  # a table cell", "    if True:  # a table cell",
          T34 + "test_wi_m3g_34_a_tables_curated_sql_never_keys_an_unread_or_deprecated_table",
          expect="has no owner's level"),
    # DB5 (benchmark 1.71): only the statement that answers the cell keys it; two that answer differently are refused.
    Plant("two statements that answer a cell differently, one taken", ROUTE,
          '        if answer.conflict:  # two statements answer the cell differently: never a silent pick (F-140)\n'
          '            raise _Stop("AmbiguousCurated")',
          "        if False:\n            pass",
          T34 + "test_wi_m3g_34_a_curated_statement_that_doesnt_read_the_table_isnt_its_own"),
    Plant("a statement over the table that doesn't answer the cell taken", ROUTE,
          "        if answer.statement is not None:\n"
          "            c, read = next((s, r) for s, r in matching if s is answer.statement)",
          "        if matching:\n            c, read = matching[0]",
          "tests/unit/test_db5_curated_answers_cell.py::"
          "test_db5_1_a_select_star_dataset_never_keys_a_widget_measure_the_table_builder_does_from_its_definition"),
    # Corroborated needs two writers of different families whose results agree.
    Plant("one family corroborates", ROUTE,
          "    if None in families or families[0] == families[1]:", "    if None in families:",
          T + "test_wi_m3g_05_writers_of_one_family_or_failing_are_draft"),
    Plant("an unknown family corroborates", ROUTE,
          "    if None in families or families[0] == families[1]:", "    if families[0] == families[1]:",
          T + "test_wi_m3g_05_writers_of_one_family_or_failing_are_draft"),
    Plant("a failed writer's answer taken from the other", ROUTE,
          "            sqls.append(None)\n            continue",
          "            sqls.append(sqls[-1] if sqls else None)\n            continue",
          T + "test_wi_m3g_05_writers_of_one_family_or_failing_are_draft"),
    Plant("disagreeing keys keyed", ROUTE,
          "    if not _agree(*keys):\n        return draft(sqls[0])\n", "",
          T + "test_wi_m3g_05_corroborated_disagree_is_draft"),
    Plant("a column count mismatch agreed by hash", ROUTE,
          "    return len(a.columns) == len(b.columns) and a.rows_hash == b.rows_hash",
          "    return a.rows_hash == b.rows_hash",
          T + "test_wi_m3g_05_corroborated_disagree_is_draft"),
    Plant("one model twice passes as a pair", ROUTE,
          " or models[0] == models[1]:", ":",
          T + "test_wi_m3g_05_writers_of_one_family_or_failing_are_draft"),
    # Every SQL is one read-only SELECT or WITH over what it may read, before it runs.
    # is_read_only is not planted: no write passes query_tables' closed SELECT/WITH/TABLE grammar alone, so removing
    # it lets no write run (it still refuses some reads, e.g. a field named comment or owner). The grammar decides.
    Plant("a statement the grammar can't place runs", ROUTE,
          "        objects = set(query_tables(sql))\n        calls_allowed = _calls_allowed(tokenize(sql))\n"
          "    except (OSError, SqlParseError, RecursionError):  # the grammar recurses once per nesting level\n"
          "        raise _Stop(\"RouteRefused\", \"statement_unparsed\") from None\n",
          "        calls_allowed = _calls_allowed(tokenize(sql))\n        objects = set(query_tables(sql))\n"
          "    except (OSError, SqlParseError, RecursionError):\n        objects = {must}\n",
          T + "test_wi_m3g_05_only_read_only_curated_or_built_sql_runs"),
    # A writer's statement naming another table is refused first by _fields_accounted; curated and built ones aren't.
    Plant("a statement reading another table runs", ROUTE,
          "    if not objects <= allowed:", "    if False:",
          T + "test_wi_m3g_05_only_read_only_curated_or_built_sql_runs"),
    # Batch 1 review P1-1 and its re-review: one query block, a name counts by where it stands, and a call only
    # from the closed list. The WITH / second-SELECT refusal is not planted: a statement that doesn't open with
    # SELECT is refused first, and a subquery's relation is a dotted name ending in no field, so it never decides.
    Plant("a column-alias list after the asset accepted", ROUTE,
          "    if text(end) is not None and word(end) not in _AFTER_FROM:", '    if text(end) == ",":', T + FIELDS),
    Plant("an aliased asset's ref still qualifies", ROUTE,
          "    qualifier_ok = (lambda head: head == [alias]) if alias is not None else (",
          "    qualifier_ok = (lambda head: head in ([alias], parts[len(parts) - len(head):])) if alias is not None"
          " else (", T + FIELDS),
    Plant("a select alias read as a column anywhere", ROUTE,
          '        if word(s - 1) == "AS" and depths[s] == 0 and select_list[s]:',
          "        if n in select_aliases:", T + FIELDS),
    Plant("a CAST type word read anywhere", ROUTE,
          '        if word(s - 1) == "AS" and depths[s] > 0 and word(s) in _CAST_TYPES:',
          "        if word(s) in _CAST_TYPES:", T + FIELDS),
    Plant("DATE taken without its literal", ROUTE,
          '(word(s) in ("DATE", "TIMESTAMP") and e < len(tokens)\n                                           and tokens[e].kind == "string")',
          '(word(s) in ("DATE", "TIMESTAMP"))', T + FIELDS),
    # _calls_allowed's _PAREN_WORDS and OVER-after-")" rules are not planted (batch 2 review r1):
    # query_tables runs first on every path and refuses CURRENT(ROWS(OVER(and having(by(is(distinct(
    # all( outside the contexts that force the keyword, so neither rule decides. plants_wi_m3g_02 plants scope's
    # rules. Nor is the digit-led callee refusal: since review r1 query_tables refuses a "(" after a number token
    # (0exfil(1cat.s.fn() on every path, and on a writer's the number shape refuses it too.
    Plant("a suffixed exponent read as a number", ROUTE,
          r'_NUMBER = re.compile(r"\d+[lLsSyY]|\d+(\.\d*)?([eE]\d+)?([dDfF]|[bB][dD])?", re.ASCII)',
          r'_NUMBER = re.compile(r"\d+(\.\d*)?([eE]\d+)?([lLsSyYdDfF]|[bB][dD])?", re.ASCII)', T + FIELDS),
    Plant("a deep writer statement raises out of the route", ROUTE,
          "    except (OSError, SqlParseError, RecursionError):", "    except (OSError, SqlParseError):",
          T + "test_wi_m3g_05_a_statement_nested_past_the_parsers_depth_refuses_the_cell", expect="RecursionError"),
    Plant("a deep trusted statement raises out of the route", ROUTE,
          "        except (OSError, RecursionError):  # one the parser", "        except OSError:  # one the parser",
          T + "test_wi_m3g_05_a_statement_nested_past_the_parsers_depth_refuses_the_cell", expect="RecursionError"),
    # Its second re-review: what the checks read must be what Databricks runs.
    Plant("a bare carriage return in a line comment ignored", SQLCHECK,
          '            if "\\r" in body or body.endswith("\\\\"):', '            if body.endswith("\\\\"):', RO),
    Plant("a line comment's trailing backslash ignored", SQLCHECK,
          '            if "\\r" in body or body.endswith("\\\\"):', '            if "\\r" in body:', RO),
    Plant("a leading hint read as a comment", SQLCHECK,
          '            if sql.startswith("/*+", i):\n', "            if False:\n", RO),
    Plant("a hint inside a comment nested as one", SQLCHECK,
          '                if sql.startswith("/*+", j):\n', "                if False:\n", RO),
    Plant("a ${...} reference passed to Databricks to substitute", SQLCHECK,
          '    if "${" in sql:\n', "    if False:\n", RO),
    Plant("a non-ASCII digit read as a number", ROUTE,
          '([dDfF]|[bB][dD])?", re.ASCII)', '([dDfF]|[bB][dD])?")', T + FIELDS),
    Plant("a comment in a writer's statement accepted", ROUTE,
          '    if "--" in sql or "/*" in sql or "\\r" in sql:\n        return False\n',
          "    if False:\n        return False\n", T + FIELDS),
    Plant("a double-quoted string in a writer's statement accepted", ROUTE,
          '(t.kind == "string" and t.text.lstrip("rR").startswith(\'"\'))', "False", T + FIELDS),
    Plant("a name outside ASCII casefolded onto a field", ROUTE,
          '(t.kind in ("word", "ident") and not t.value.isascii())', "False", T + FIELDS),
    Plant("an alias nested in the outermost ORDER BY read as the alias", ROUTE,
          "        if (n in select_aliases and depths[s] == 0 and order_by[s]",
          "        if (n in select_aliases and order_by[s]", T + FIELDS),
    Plant("a star inside a call projects", ROUTE,
          '_STAR_AFTER = frozenset({"SELECT", "DISTINCT", "ALL", ",", ".", "("})',
          '_STAR_AFTER = frozenset({"SELECT", "DISTINCT", "ALL", ",", "."})', T + FIELDS),
    Plant("a digit-led name read as a number", ROUTE,
          ' or (t.kind == "number" and not _NUMBER.fullmatch(t.text)):', ":", T + FIELDS),
    Plant("a call off the list accepted", ROUTE,
          "        if t.value not in _CALLS:\n            return False\n    return True",
          "        if False:\n            return False\n    return True", T + FIELDS),
    # _calls_allowed's qualified-call refusal is not planted: a writer's dotted name must end in a field, and
    # query_tables' grammar refuses a qualified call, so no qualified call reaches it on any path.
    Plant("a curated or built statement's calls never checked", ROUTE,
          '    if not calls_allowed:\n        raise _Stop("RouteRefused", "call_not_built_in")\n', "",
          T + "test_wi_m3g_05_curated_and_built_sql_call_only_listed_built_ins"),
    Plant("a measure the semantics lack handed to the builder", ROUTE,
          "(m is not None and m not in measures)", "False",
          T + "test_wi_m3g_05_names_outside_semantics_refused"),
    Plant("another asset's semantics accepted", ROUTE,
          "    if sem is None or sem.asset_ref != ref:", "    if sem is None:",
          T + "test_wi_m3g_05_names_outside_semantics_refused"),
    # A writer's input is an allow-list: no key value, row or hash reaches it.
    Plant("a key's rows in the writers' input", ROUTE,
          '"group_by": group_by, "filters": filters, "time_grain": cell.time_grain,\n'
          '               "aggregate": measure_aggregate(sem, cell.measure)}',
          '"group_by": group_by, "filters": filters, "time_grain": cell.time_grain,\n'
          '               "aggregate": measure_aggregate(sem, cell.measure),\n'
          '               "sample": _run(execute, f"SELECT * FROM {ref}", common["run_as"]).rows_sample}',
          T + "test_wi_m3g_05_writer_input_holds_no_key_value"),
    # Review r1: the model client contained, the class kept, the executed SQL and the trusted key proven.
    Plant("the model client's tree left out", DIAG,
          'TREES = ("mlflow", "databricks", "requests", "urllib3", "openai", "httpx", "httpcore")',
          'TREES = ("mlflow", "databricks", "requests", "urllib3", "httpx", "httpcore")', TC + LEAK),
    Plant("the model client's transport left out", DIAG,
          'TREES = ("mlflow", "databricks", "requests", "urllib3", "openai", "httpx", "httpcore")',
          'TREES = ("mlflow", "databricks", "requests", "urllib3", "openai")', TC + LEAK),
    Plant("an unknown class named Exception, not other", ROUTE,
          "_OWN_CLASSES if isinstance(exc, cls)), None) or error_class(exc)",
          '_OWN_CLASSES if isinstance(exc, cls)), None) or "Exception"',
          T + "test_wi_m3g_05_executor_error_excluded_with_its_class"),
    Plant("an unplaceable curated statement skipped", ROUTE,
          "            raise _Stop(\"RouteRefused\", \"curated_unparsed\") from None\n        if ref in read:",
          "            continue\n        if ref in read:",
          T + "test_wi_m3g_05_an_unplaceable_curated_statement_refuses_the_cell"),
    Plant("a writer's fields never checked", ROUTE,
          "        if not _fields_accounted(sql, sem, ref):\n", "        if False:\n",
          T + "test_wi_m3g_05_a_writers_sql_runs_only_over_listed_fields"),
    Plant("an unlisted bare name accepted", ROUTE,
          "        return False\n\n    for i, t in enumerate(tokens):\n",
          "        continue\n\n    for i, t in enumerate(tokens):\n", T + FIELDS),
    Plant("a star projection accepted", ROUTE,
          '        if t.kind == "param" or (', '        if t.kind == "param" and (',
          T + "test_wi_m3g_05_a_writers_sql_runs_only_over_listed_fields"),
    # A lookup is governed; a metric view statement that breaks mv_lint's rules is never run
    Plant("a governed lookup sent to the writers", ROUTE,
          '    if owner and cell.route_type == "metric_view":  # a lookup too (ADR-055); certified or not',
          '    if owner and cell.route_type == "metric_view" and cell.measure is not None:  #',
          T + "test_wi_m3g_05_adr055_a_governed_lookup_is_built_with_no_writer"),
    Plant("a writer's metric view misuse run", ROUTE,
          '        if own[0]["kind"] == "metric_view" and _misuse(sql, sem):\n            raise _Stop("MetricViewMisuse")\n',
          "", T + "test_wi_m3g_05_adr055_a_writers_metric_view_misuse_is_never_run"),
    Plant("the writers told no metric view rules", ROUTE,
          'f"set operation. {mv_lint.RULES} Reply with the SQL and nothing else."',
          '"set operation. Reply with the SQL and nothing else."', T + "test_wi_m3g_05_route_prompt_pinned"),
    Plant("a curated statement's FROM hidden by a column named distinct", SCOPE,
          '    return i >= 1 and words[i] == "IS" and _ends_operand(tokens[i - 1], words[i - 1])',
          '    return words[k - 2] in ("IS", "NOT")', T + "test_wi_m3g_05_a_name_called_distinct_never_hides_a_curated_statements_from"),
    Plant("a curated statement's relation hidden by an alias named like a clause", SCOPE,
          "        _clause_shapes(self.tokens, self.words, i, b)\n", "",
          T + "test_wi_m3g_05_a_name_called_like_a_clause_never_hides_a_curated_statements_relation"),
    Plant("a curated statement's relation hidden after an alias named window", SCOPE,
          'raise _Unaccounted("a clause word without its BY")\n            if clause == "WINDOW" and',
          'raise _Unaccounted("a clause word without its BY")\n            if False and',
          T + "test_wi_m3g_05_a_name_called_like_a_clause_never_hides_a_curated_statements_relation"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
