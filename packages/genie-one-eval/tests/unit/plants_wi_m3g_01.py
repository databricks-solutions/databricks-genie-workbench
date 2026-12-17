"""WI-M3G-01 and the store DDL of WI-M3-20: planted faults, run by path (see plantkit). Each plant
breaks one allow-list or one fail-closed row of lanes/contracts/requirements.md R-01, and the named test
must fail on its own assertion."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

DDL = "src/genie_one_eval/store/ddl.py"
SCOPE = "src/genie_one_eval/contracts/scope.py"
BENCH = "src/genie_one_eval/contracts/benchmark.py"
TD = "tests/unit/test_wi_m3g_01_ddl.py::"
TC = "tests/unit/test_wi_m3g_01_contracts.py::"
TR = "tests/unit/test_wi_m3g_01_refusal_codes.py"
CODE_TEST = "test_wi_m3g_01_a_refusal_whose_code_isnt_a_contract_code_fails"

PLANTS = [
    # scope 1.2 and 1.3, benchmark 1.1: the mirrors, code for code
    Plant("scope 1.2: a refusal code dropped from the mirror", SCOPE, ' "brief_call_failed", "semantics_missing",',
          ' "brief_call_failed",', TC + "test_wi_m3g_01_scope_lists_are_the_contract_lists"),
    Plant("scope 1.3: cell_id_invalid dropped from the mirror", SCOPE, '         "cell_id_invalid",',
          "", TC + "test_wi_m3g_01_scope_lists_are_the_contract_lists"),
    Plant("scope 1.9: excluded_by_user dropped from the mirror", SCOPE,
          '         "excluded_by_user",  # 1.9: a resolved asset the definition\'s excludes names\n', "",
          TC + "test_wi_m3g_01_scope_lists_are_the_contract_lists"),
    Plant("scope 1.20: no_visible_tagged_assets dropped from the mirror", SCOPE,
          '"excluded_by_user", "no_visible_tagged_assets", "system_table")', '"excluded_by_user", "system_table")',
          TC + "test_wi_m3g_01_scope_lists_are_the_contract_lists"),
    # the whole-tree scan: the reading certified, never that refusals exist (the store lane's tree has none)
    Plant("round 1: no refusal seen fails the tree (the store lane's tree goes red)", TR,
          '    return {"parsed": parsed, "sites": sites, "findings": found}',
          '    found += [] if sites else ["the scan saw no refusal: the reading is broken"]\n'
          '    return {"parsed": parsed, "sites": sites, "findings": found}',
          f"{TR}::test_wi_m3g_01_a_generate_tree_with_no_refusals_is_clean"),
    Plant("the scan reads only the top folder (nested files unread)", TR, '    for path in sorted(root.rglob("*.py")):',
          '    for path in sorted(root.glob("*.py")):', f"{TR}::test_wi_m3g_01_the_tree_scan_reads_every_file_on_disk"),
    Plant("an unparseable file skipped, not a finding", TR,
          '            found.append(f"{module}: not read ({type(exc).__name__}): every file must be scanned")\n',
          "", f"{TR}::test_wi_m3g_01_a_file_the_scan_cant_read_fails"),
    Plant("the count against the listing dropped", TR, "    if parsed != listed:", "    if False:",
          f"{TR}::test_wi_m3g_01_a_file_the_scan_cant_read_fails"),
    Plant("the tree's findings not judged against the YAML", TR,
          "    found += findings(sites, contract_codes(), dynamic)\n", "",
          f"{TR}::test_wi_m3g_01_the_tree_scan_reads_every_file_on_disk"),
    Plant("benchmark 1.1: undecidable dropped from the mirror", BENCH, '"question_in_context", "undecidable", "no_key"',
          '"question_in_context", "no_key"', TC + "test_wi_m3g_01_benchmark_lists_are_the_contract_lists"),
    # scope 1.2: every refusal generate/ raises is a scope code, read from the source tree (the scanner's rules)
    Plant("a literal code not checked against the contract", TR, '            if s["code"] not in codes:',
          "            if False:", f"{TR}::{CODE_TEST}"),
    Plant("a dynamic code accepted at any site", TR, '        elif (s["module"], s["function"], s["expr"]) not in dynamic:',
          "        elif False:", f"{TR}::test_wi_m3g_01_a_dynamic_code_counts_only_at_its_listed_site"),
    Plant("a code the contract doesn't list accepted (cell_id)", TR,
          '    return frozenset(c["code"] for c in doc["codes"])',
          '    return frozenset(c["code"] for c in doc["codes"]) | {"cell_id"}', f"{TR}::{CODE_TEST}"),
    Plant("a module constant not resolved (read as dynamic)", TR,
          "        elif isinstance(arg, ast.Name) and arg.id in consts:\n            code = consts[arg.id]\n", "",
          f"{TR}::test_wi_m3g_01_a_planner_raising_only_contract_codes_passes"),
    Plant("the helper's alias and bare raises not checked", TR,
          "    return findings(refusal_sites(module, source), contract_codes()) + value_uses(module, source)",
          "    return findings(refusal_sites(module, source), contract_codes())", f"{TR}::{CODE_TEST}"),
    Plant("the helper approval widened to the whole module", TR, '        if (s["module"], s["function"]) in helpers:',
          '        if s["module"] in {m for m, _ in helpers}:', f"{TR}::{CODE_TEST}"),
    # qa's p00 (m3-test-names item 2): survived every wi_m3g_01 and wi_m3_20 test on uc 1.16; now pinned
    Plant("an appended column keeps the contract's NOT NULL (qa's p00)", DDL,
          '        new = ", ".join(_col_sql(c, allow_not_null=False) for c in missing)',
          '        new = ", ".join(_col_sql(c, allow_not_null=True) for c in missing)',
          "tests/unit/test_wi_m3_20_ddl.py::test_wi_m3_20_a_not_null_contract_column_appended_to_an_existing_table_is_added_nullable"),
    # the DDL allow-list: uc 1.16, name for name
    Plant("a contract column missing", DDL,
          '        Col("turns_json", "STRING", True, "A follow_up item\'s turns 2 to n, schema_version 1; null otherwise."),\n',
          "", TD + "test_wi_m3g_01_ddl_tables_and_columns_are_the_uc_contract"),
    # Generate_runs has a plan_json too, so the anchor names the scopes one by its comment.
    Plant("an extra column", DDL, '        Col("plan_json", "STRING", True, "The saved Plan',
          '        Col("extra_json", "STRING", True, "x."),\n        Col("plan_json", "STRING", True, "The saved Plan',
          TD + "test_wi_m3g_01_ddl_tables_and_columns_are_the_uc_contract"),
    Plant("a column retyped", DDL, 'Col("scope_version", "INT", True, "The scopes.version the benchmark',
          'Col("scope_version", "BIGINT", True, "The scopes.version the benchmark',
          TD + "test_wi_m3g_01_ddl_tables_and_columns_are_the_uc_contract"),
    Plant("a table missing", DDL, "SCOPES, BENCHMARK_ITEMS, BENCHMARK_DECISIONS, GENERATE_RUNS,",
          "SCOPES, BENCHMARK_ITEMS, BENCHMARK_DECISIONS,",
          TD + "test_wi_m3g_01_ddl_tables_and_columns_are_the_uc_contract"),
    # additive only
    Plant("a DROP before CREATE", DDL, "        cols = \", \".join(_col_sql(c, allow_not_null=True) for c in t.columns)\n",
          "        cols = \", \".join(_col_sql(c, allow_not_null=True) for c in t.columns)\n"
          "        executor.execute(f\"DROP TABLE IF EXISTS {full}_old\")\n",
          TD + "test_wi_m3g_01_ensure_tables_issues_no_destructive_statement"),
    # Every column 1.16 appends is nullable, so the ALTER itself is planted to say NOT NULL.
    Plant("an appended column NOT NULL", DDL, "new = \", \".join(_col_sql(c, allow_not_null=False) for c in missing)",
          "new = \", \".join(_col_sql(c, allow_not_null=False) + \" NOT NULL\" for c in missing)",
          TD + "test_wi_m3g_01_ensure_tables_issues_no_destructive_statement"),
    Plant("advance after an unconfirmed change", DDL,
          "if any(observed.get(c.name.lower()) != c.type.upper() for c in t.columns):", "if False:",
          "tests/unit/test_additive_upgrade.py::test_upgrade_never_advances_on_an_unconfirmed_change"),
    # fail closed on what DESCRIBE says
    Plant("type mismatch accepted", DDL, "if found is not None and found != c.type.upper():", "if False:",
          TD + "test_wi_m3g_01_existing_column_of_another_type_is_refused_naming_it"),
    Plant("an ALTER before every table is checked", DDL,
          "        if missing:\n            pending.append((t, full, missing))\n",
          "        if missing:\n            executor.execute(f\"ALTER TABLE {full} ADD COLUMNS \"\n"
          "                             f\"({', '.join(_col_sql(c, allow_not_null=False) for c in missing)})\")\n",
          TD + "test_wi_m3g_01_existing_column_of_another_type_is_refused_naming_it"),
    Plant("incomplete describe read as complete", DDL, "    if result.incomplete is not None:\n", "    if False:\n",
          TD + "test_wi_m3g_01_describe_incomplete_is_refused"),
    Plant("empty describe read as all missing", DDL, "    if not columns:\n        raise", "    if False:\n        raise",
          TD + "test_wi_m3g_01_describe_empty_is_refused"),
    Plant("untyped column read as matching", DDL, "        if not data_type:\n", "        if False:\n",
          TD + "test_wi_m3g_01_describe_untyped_or_duplicate_column_is_refused"),
    Plant("duplicate column read once", DDL, "        if name.lower() in columns:\n", "        if False:\n",
          TD + "test_wi_m3g_01_describe_untyped_or_duplicate_column_is_refused"),
    Plant("type compared case-sensitively", DDL, "columns[name.lower()] = data_type.upper()",
          "columns[name.lower()] = data_type", TD + "test_wi_m3g_01_existing_column_type_is_compared_case_insensitively"),
    # scope.yaml: the allow-list and the rules
    Plant("scope: an extra field", SCOPE, "    created_by: NonEmpty\n    created_at: DateTime\n\n    @field_validator",
          "    created_by: NonEmpty\n    created_at: DateTime\n    note: str | None = None\n\n    @field_validator",
          TC + "test_wi_m3g_01_scope_models_are_the_contract_properties"),
    Plant("scope: a required field defaulted", SCOPE, "    asset_cap: Annotated[int, Field(ge=1)]\n",
          "    asset_cap: Annotated[int, Field(ge=1)] = 500\n", TC + "test_wi_m3g_01_scope_models_are_the_contract_properties"),
    Plant("scope: domain_id not nullable", SCOPE, "    domain_id: NonEmpty | None", "    domain_id: NonEmpty",
          TC + "test_wi_m3g_01_scope_models_are_the_contract_properties"),
    Plant("scope: an extra enum value", SCOPE, 'PLAN_FILTER_OPS = ("eq", "in", "range")',
          'PLAN_FILTER_OPS = ("eq", "in", "range", "ne")', TC + "test_wi_m3g_01_scope_models_are_the_contract_properties"),
    Plant("scope: open model", BENCH, 'model_config = ConfigDict(extra="forbid", frozen=True, strict=True)',
          'model_config = ConfigDict(extra="ignore", frozen=True, strict=True)',
          TC + "test_wi_m3g_01_scope_models_are_the_contract_properties"),
    Plant("scope: a shape missing", SCOPE, '"time_filter", "top_n")', '"time_filter")',
          TC + "test_wi_m3g_01_scope_lists_are_the_contract_lists"),
    Plant("scope: scope_empty passes", SCOPE, "if not self.domains and not self.assets:", "if False:",
          TC + "test_wi_m3g_01_scope_with_no_domain_and_no_asset_fails_naming_both"),
    Plant("scope: lax ints", BENCH, 'ConfigDict(extra="forbid", frozen=True, strict=True)',
          'ConfigDict(extra="forbid", frozen=True)',
          TC + "test_wi_m3g_01_scope_definition_rules_fail_naming_the_field"),
    # benchmark.yaml
    Plant("benchmark: a required field defaulted", BENCH, "    sql: str | None\n", "    sql: str | None = None\n",
          TC + "test_wi_m3g_01_benchmark_models_are_the_contract_schemas"),
    Plant("benchmark: an extra filter op", BENCH, 'FILTER_OPS = ("eq", "in", "between", "gte", "lte")',
          'FILTER_OPS = ("eq", "in", "between", "gte", "lte", "ne")',
          TC + "test_wi_m3g_01_benchmark_models_are_the_contract_schemas"),
    Plant("benchmark: a strength missing", BENCH, '"draft", "certified", "defined", "inferred")',
          '"draft", "certified", "defined")',
          TC + "test_wi_m3g_01_benchmark_lists_are_the_contract_lists"),
    Plant("benchmark: route kind rule dropped", BENCH, "            if (value is not None) != (self.kind == kind):",
          "            if False:", TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    # batch 3 review: what the item kind and route fix, localtime, the integer 1
    Plant("item: any expect on any kind", BENCH, '("expect", self.expect in EXPECTS_OF_KIND[kind]),',
          '("expect", True),', TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: turns on any kind", BENCH, '("turns", bool(self.turns) == (kind == "follow_up")),',
          '("turns", True),', TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: personas on any kind", BENCH, '("personas", len(self.personas) == (kind == "persona")),',
          '("personas", True),', TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: a route on any kind", BENCH,
          '("golden_route", (self.golden_route is None) == (kind == "out_of_scope"))):',
          '("golden_route", True)):', TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: any key strength", BENCH, "        if self.key_strength not in strengths_of(kind, self.golden_route):",
          "        if False:", TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    # 1.19 (F-141 step a): the levels
    Plant("item: routing and draft take a level", BENCH,
          "    if strength in NOT_LEVELS or route.kind == \"cross_asset\":  # 1.31: a cross route holds exactly its computed level\n        return (strength,)\n",
          "    if False:\n        return (strength,)\n",
          TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: a level on any keyed kind", BENCH,
          '                  "corroborated_sql": ("inferred",), "table_sql": ("defined",),\n',
          '                  "corroborated_sql": ("inferred", "certified"), "table_sql": ("defined",),\n',
          TC + "test_wi_m3g_01_benchmark_lists_are_the_contract_lists"),
    Plant("level: trusted reads as defined", BENCH,
          'LEVEL_OF_STRENGTH = {"governed": "certified", "trusted": "certified",',
          'LEVEL_OF_STRENGTH = {"governed": "certified", "trusted": "defined",',
          TC + "test_wi_m3g_01_benchmark_lists_are_the_contract_lists"),
    Plant("route: flags on any kind", BENCH,
          '        if self.flags and (self.kind != "corroborated_sql" or len(set(self.flags)) != len(self.flags)):',
          "        if False:", TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("route: flags required", BENCH,
          "    flags: Annotated[list[Literal[ROUTE_FLAGS]], Field(default_factory=list, exclude_if=lambda flags: not flags)]",
          "    flags: list[Literal[ROUTE_FLAGS]]",
          TC + "test_wi_m3g_01_benchmark_models_are_the_contract_schemas"),
    Plant("route: an empty flags list stored", BENCH, ", exclude_if=lambda flags: not flags)]", ")]",
          TC + "test_wi_m3g_01_a_route_stored_before_1_19_reads_with_no_flags_and_its_old_strength_reads_as_its_level"),
    Plant("item: an ambiguous item keeps its route's strength", BENCH,
          '    if route is None or item_kind in ("out_of_scope", "ambiguous"):',
          '    if route is None or item_kind == "out_of_scope":',
          TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: disagreeing models still corroborate", BENCH,
          '    if route.kind == "corroborated_sql" and not route.corroboration.agreed:', "    if False:",
          TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("item: any persona key", BENCH,
          "    personas: dict[Annotated[str, Field(pattern=PERSONA_ID_PATTERN)], PersonaAccess]",
          "    personas: dict[str, PersonaAccess]", TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("zone: localtime read as a zone", BENCH, '    return frozenset(available_timezones()) - {"localtime"}',
          "    return frozenset(available_timezones())",
          TC + "test_wi_m3g_01_localtime_is_no_iana_zone_even_where_the_zone_files_list_it"),
    Plant("schema_version: true and 1.0 read as 1", BENCH, "    if type(value) is not int:", "    if False:",
          TC + "test_wi_m3g_01_benchmark_item_rules_fail_closed"),
    Plant("schema_version: lax on a scope", SCOPE,
          "    schema_version: SchemaVersion\n    scope_id: Annotated[str, Field(pattern=SCOPE_ID_PATTERN)]",
          "    schema_version: Literal[1]\n    scope_id: Annotated[str, Field(pattern=SCOPE_ID_PATTERN)]",
          TC + "test_wi_m3g_01_scope_definition_rules_fail_naming_the_field"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
