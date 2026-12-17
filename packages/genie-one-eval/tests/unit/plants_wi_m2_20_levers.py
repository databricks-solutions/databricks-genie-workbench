"""WI-M2-20 lever generators, AC-25 to AC-29: planted faults, run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_20_levers.py::"
G = "tests/unit/test_wi_m2_20_levers_guard.py::"
L = "src/genie_one_eval/recommend/levers/"

PLANTS = [
    Plant("AC-25: a comment that replaces the current text", L + "comment.py",
          '    proposed = f"{current}\\n\\n{EXTENSION}" if current is not None else EXTENSION\n',
          "    proposed = EXTENSION\n",
          "-k test_wi_m2_20_levers_comment_extends_the_current_comment_whole_at_its_start"),
    Plant("AC-25: a comment that doesn't parse (a quote left unescaped)", L + "refs.py",
          """    return "'" + text.replace("\\\\", "\\\\\\\\").replace("'", "\\\\'") + "'"\n""",
          """    return "'" + text.replace("\\\\", "\\\\\\\\") + "'"\n""",
          "-k test_wi_m2_20_levers_comment_statements_parse_with_quotes_in_the_comment"),
    Plant("AC-26: a create_page for a Hidden diagnosis", L + "__init__.py",
          "    if c == \"hidden_from_identity\":\n        return access.build(members, missing_privilege, ctx)  # FX-1: one GRANT per persona's asking group\n",
          "    if c == \"hidden_from_identity\":\n        return page.build(members, ctx)\n",
          "-k test_wi_m2_20_levers_hidden_never_gets_a_create_action"),
    Plant("AC-27: a domain plan built from part of the tags (incomplete read accepted)", L + "readers.py",
          "        if result.incomplete is not None:\n", "        if False:\n",
          "-k test_wi_m2_20_domain_lever_with_table_tags_unreadable_keeps_the_page_lever"),
    Plant("AC-27: a names reader's error raising out", L + "readers.py",
          "        try:\n            return _shaped(self.names.domain_names())\n"
          "        except Exception:  # noqa: BLE001 -- refused, Beta off or failed: the tag name names the domain (R-30)\n"
          "            return {}\n",
          "        return _shaped(self.names.domain_names())\n",
          "-k test_wi_m2_20_domain_plan_uses_the_tag_name_when_the_domains_api_refuses"),
    Plant("AC-27: another catalog's tags used", L + "domain.py",
          "        if (_fold(r.get(\"catalog_name\")) != catalog.casefold() or ", "        if (",
          "-k test_wi_m2_20_domain_plan_names_the_tag_key_and_value"),
    Plant("AC-27: a draft domain names a plan", L + "readers.py",
          "            if draft is not False or key is None or name is None:\n",
          "            if key is None or name is None:\n",
          "-k test_wi_m2_20_domain_names_skip_a_domain_not_in_the_listed_shape"),
    Plant("AC-27: pages that stop while a next token is named taken as every page", L + "readers.py",
          "    if token is not None:  # the last page read still points at another\n        return {}\n", "",
          "-k test_wi_m2_20_domain_names_fail_closed_to_tag_names"),
    # FX-1 (ADR-120 step 2): the GRANT text and its securables are the one generator's, levers/grant.py.
    Plant("AC-28: a grant with a different privilege", L + "grant_sql.py",
          '    return f"{verb} {key} ON {securable} {target} {word} {principal_sql};", ids\n',
          '    return f"{verb} ALL PRIVILEGES ON {securable} {target} {word} {principal_sql};", ids\n',
          "-k test_wi_m2_20_levers_access_grants_the_exact_missing_privilege"),
    Plant("AC-28: a grant on the table whatever the privilege's securable", L + "grant_sql.py",
          'SECURABLE = {"USE CATALOG": ("CATALOG", 1), "USE SCHEMA": ("SCHEMA", 2), "SELECT": ("TABLE", 3)}\n',
          'SECURABLE = {"USE CATALOG": ("TABLE", 3), "USE SCHEMA": ("TABLE", 3), "SELECT": ("TABLE", 3)}\n',
          "-k test_wi_m2_20_levers_access_grants_the_exact_missing_privilege"),
    Plant("AC-29: seeds that import Auto-Optimize", L + "auto_optimize_seeds.py",
          "import json\n", "import json\n\nimport genie_space_optimizer  # noqa: F401\n",
          G + "test_wi_m2_20_levers_nothing_under_recommend_runs_writes_or_imports_targets"),
    Plant("AC-29 / 1.11: seeds that carry the question's text", L + "auto_optimize_seeds.py",
          '    return {\n        "pattern_id": question.pattern_id,\n',
          '    return {\n        "question": question.question, "pattern_id": question.pattern_id,\n',
          "-k test_j1_the_shape_is_the_route_and_no_text_or_sql"),
    Plant("an identifier left out of identifiers", L + "domain.py",
          "identifiers=_identifiers(asset, key, value), prerequisites",
          "identifiers=_identifiers(asset, value), prerequisites",
          T + "test_wi_m2_20_levers_every_value_copied_from_metadata_is_in_identifiers"),
    # F-049 review r1 (round 2), R-36: the shipped artifact's invariants.
    Plant("R5: a group's seeds from members[0] only", L + "auto_optimize_seeds.py",
          "    found = [ctx.questions.get(d.question_id) for d in members]\n",
          "    found = [ctx.questions.get(d.question_id) for d in members[:1]]\n",
          T + "test_wi_m2_20_levers_r5_a_group_is_built_from_every_member[seeds]"),
    Plant("R5: a group's Page synonyms from members[0] only", L + "page.py",
          "    for d in members:\n        q = ctx.questions.get(d.question_id)\n",
          "    for d in members[:1]:\n        q = ctx.questions.get(d.question_id)\n",
          T + "test_wi_m2_20_levers_r5_a_group_is_built_from_every_member[page_synonyms]"),
    Plant("R5: a group's consolidation sources from members[0] only", L + "page.py",
          "    for m in members:\n        q = ctx.questions.get(m.question_id)\n",
          "    for m in members[:1]:\n        q = ctx.questions.get(m.question_id)\n",
          T + "test_wi_m2_20_levers_r5_a_group_is_built_from_every_member[consolidation]"),
    Plant("R3: a comment validated without the target check (a draft on another table passes)", L + "comment.py",
          "        if parsed is None or (parsed[0], parsed[1]) != bound:\n",
          "        if parsed is None:\n",
          T + "test_wi_m2_20_levers_r3_a_comment_draft_must_bind_every_statement_to_the_target[other_table]"),
    Plant("R4: the keep-existing-text prerequisite dropped from a column comment", L + "comment.py",
          "    prerequisites = REVIEW if column is None else (*REVIEW, KEEP_EXISTING_TEXT)\n",
          "    prerequisites = REVIEW\n",
          T + "test_wi_m2_20_levers_r4_the_keep_existing_text_warning_survives_a_draft"),
    Plant("R6: the current text's span in its plain form, not the literal's escaped one", L + "comment.py",
          "        spans = ((start, start + len(sql_string(current)) - 2),)\n",
          "        spans = ((start, start + len(current)),)\n",
          T + "test_wi_m2_20_levers_r6_current_spans_hold_the_current_text_as_written[apostrophe]"),
    Plant("R7: comment_diff from the template, not the text that ships", L + "comment.py",
          "    stmts = sqlcheck.statements(final_text)\n",
          "    stmts = sqlcheck.statements(artifact.content)\n",
          T + "test_wi_m2_20_levers_r7_the_comment_diff_is_the_final_texts"),
    Plant("R8: the Page's current text not read", L + "page.py",
          "    current, prereqs = page_text(ctx, name) if on_page else (None, ())\n",
          "    current, prereqs = None, ()\n",
          T + "test_wi_m2_20_levers_r8_the_pages_current_text_is_read[published-stale_context]"),
    Plant("R2: the domain's description listed as an identifier", L + "domain.py",
          "identifiers=_identifiers(asset, key, value), prerequisites",
          'identifiers=tuple(dict.fromkeys(i for i in (asset, key, value, display, description or "") if i)), '
          "prerequisites",
          T + "test_wi_m2_20_levers_r2_a_domain_description_is_content_not_an_identifier"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
