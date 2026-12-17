"""S7-04 planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_01.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the criterion of
it breaks.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

R = "backend/routers/genie_one_eval.py"
A = "backend/services/genie_one_eval_access.py"  # the gate and its route class (chat-lead-g)
V = "backend/routers/_validators.py"
M = "backend/models.py"
Q = "backend/services/genie_one_eval_question_sets.py"
ST = "backend/services/genie_one_eval_store.py"
TG = "backend/tests/test_wi_m3g_01_route_stubs.py"
TA = "backend/tests/test_wi_m3_20_route_stubs_and_models.py"
TD = "backend/tests/test_wi_m1_13_runs_ddl_and_upstream.py"
TM = "backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py"
MIRROR = f"{TM}::test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field"
GATE = "backend/tests/test_g1e_access_public.py"  # chat-lead-g: the one public gate, never a copy
CONTROL = (TG, TA, TD, TM, "backend/tests/test_wi_m1_13_genie_one_eval_router.py",
           "backend/tests/test_wi_m1_22_genie_one_eval_rows_match_key.py",
           "backend/tests/test_route_access_table.py", GATE)

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # chat-lead-g: the gate is one public module; a second copy in the router must be caught.
    ("g: a second copy of the gate in the router", R,
     "router = APIRouter(\n",
     "def require_eval_access(request: Request) -> None:\n"
     "    if not is_workspace_admin(request):\n"
     "        raise HTTPException(status_code=403, detail=FORBIDDEN_DETAIL)\n\n\n"
     "router = APIRouter(\n",
     (f"{GATE}::test_the_router_and_the_public_module_are_the_same_objects",
      f"{GATE}::test_the_gate_is_defined_once_in_the_backend",
      f"{GATE}::test_the_router_keeps_no_private_copy_of_the_gate")),
    # Access first, before the body.
    ("AC-03: the route class doesn't check access (the body is read first)", A,
     "                await run_in_threadpool(require_eval_access, request)\n",
     "",
     (f"{TG}::test_wi_m3g_01_access_comes_before_the_body_is_read",)),
    ("AC-03: a stub with no access check at all", A,
     "    if getattr(request.state, \"eval_access_checked\", False):\n        return\n"
     "    settings = load_settings()",
     "    return\n    settings = load_settings()",
     (f"{TG}::test_wi_m3g_01_stub_404_with_the_flag_off",
      f"{TG}::test_wi_m3g_01_stub_403_outside_the_group",
      f"{TA}::test_wi_m3_20_stub_404_with_the_flag_off")),
    ("AC-03: the persona PUT's admin check dropped", A,
     "                if admins_only:\n                    await run_in_threadpool(require_persona_admin, request)\n",
     "",
     (f"{TA}::test_wi_m3_20_persona_upsert_is_admins_only",)),
    ("AC-03: the persona PUT's admin check after the body (a dependency)", R,
     'responses=_M3_RESPONSES, openapi_extra={"x-access": ADMINS_ONLY})',
     "responses=_M3_RESPONSES, dependencies=[Depends(require_persona_admin)])",
     (f"{TA}::test_wi_m3_20_persona_upsert_is_admins_only",
      f"{TA}::test_wi_m3_20_the_persona_put_declares_its_x_access")),
    # 501 and nothing read.
    ("AC-01: a stub that reads before its 501", R,
     '    """A benchmark run\'s accuracy by answer-key level (api 1.61; WI-M3G-15, 30, 34; F-091, F-137, F-149)."""\n    raise _not_built()',
     '    """A benchmark run\'s accuracy by answer-key level (api 1.61; WI-M3G-15, 30, 34; F-091, F-137, F-149)."""\n'
     "    store.execute(load_settings(), \"SELECT 1\")\n    raise _not_built()",
     (f"{TG}::test_wi_m3g_01_stub_answers_501_for_an_admin",)),
    ("AC-01: a stub that answers 200", R,
     '    """A run\'s memory results, reported, never scored (WI-M3-24, F-106)."""\n'
     "    raise _not_built()",
     '    """A run\'s memory results, reported, never scored (WI-M3-24, F-106)."""\n'
     "    return MemoryReport(run_id=run_id, status=\"queued\", ready=False, scored=False, results=[])",
     (f"{TA}::test_wi_m3_20_stub_answers_501_for_an_admin",)),
    ("AC-01: createScope's 201 documented as 200", R,
     "@router.post(\"/scopes\", response_model=ScopeVersionRef, status_code=201,",
     "@router.post(\"/scopes\", response_model=ScopeVersionRef,",
     (f"{TG}::test_wi_m3g_01_stub_declares_the_contract_parameters_responses_and_body",)),
    ("AC-01: the asset picker's limit unbounded", R,
     "    limit: Annotated[int, Query(ge=1, le=500)] = 100,",
     "    limit: Annotated[int, Query(ge=1)] = 100,",
     (f"{TG}::test_wi_m3g_01_stub_validates_before_501",
      f"{TG}::test_wi_m3g_01_stub_declares_the_contract_parameters_responses_and_body")),
    # Validation, the reserved words and the route order.
    ("AC-04: scope_id's not rule dropped", V,
     "    if _SCOPE_ID_NOT.search(value):", "    if False:",
     # The filled create route refuses a suffixed scope_id again in the scope contract's parser.
     (f"{TG}::test_wi_m3g_01_stub_validates_before_501",)),
    ("AC-04: the not rule matched loosely (any __v)", V,
     'SCOPE_ID_NOT_PATTERN = r"[_-]{2}(v[0-9a-f]{8}|b[0-9]+$)"',
     'SCOPE_ID_NOT_PATTERN = r"[_-]{2}(v|b)"',
     (f"{TG}::test_wi_m3g_01_a_suffix_that_isnt_a_version_passes",)),
    ("AC-04: assets not reserved", V,
     "    if value == RESERVED_SCOPE_ID:", "    if False:",
     (f"{TG}::test_wi_m3g_01_reserved_and_suffixed_scope_ids_are_422",)),
    ("AC-04: persona_id base not reserved", V,
     "    if value == RESERVED_PERSONA_ID:", "    if False:",
     (f"{TA}::test_wi_m3_20_stub_validates_before_501",)),
    ("AC-04: a closed body model left open", M,
     '    version, created_by, created_at)."""\n\n    model_config = ConfigDict(extra="forbid")\n',
     '    version, created_by, created_at)."""\n\n',
     (f"{TG}::test_wi_m3g_01_stub_bodies_are_validated",)),
    # A GET /scopes/{scope_id} declared ahead of the picker: GET /scopes/assets then
    # matches it, and the reserved word gives 422 instead of the picker's 501.
    ("AC-05: /scopes/assets declared after /scopes/{scope_id}", R,
     "@router.get(\"/scopes/assets\", response_model=list[ScopeAssetOption], response_model_exclude_none=True,\n"
     "            responses=_M3_RESPONSES)",
     "@router.get(\"/scopes/{scope_id}\", response_model=Scope, responses=_M3_RESPONSES)\n"
     "async def _scope_declared_first(scope_id: ScopeId) -> Scope:\n"
     "    raise _not_built()\n\n\n"
     "@router.get(\"/scopes/assets\", response_model=list[ScopeAssetOption], response_model_exclude_none=True,\n"
     "            responses=_M3_RESPONSES)",
     (f"{TG}::test_wi_m3g_01_scope_assets_is_declared_before_scope_id",)),
    # The models.
    ("AC-06: an M3 field's bound dropped", M,
     "    turn: int | None = Field(default=None, ge=1)",
     "    turn: int | None = None",
     (f"{TA}::test_wi_m3_20_m1_and_m2_bodies_read_the_new_fields_null",)),
    ("AC-07: a persisted column mapped to the wrong field", M,
     "    expect_defaults: dict[str, ExpectOutcome]\n    setup: PersonaSetupStatus | None",
     "    setup: PersonaSetupStatus | None\n    expect_defaults: dict[str, ExpectOutcome]",
     (f"{TA}::test_wi_m3_20_persona_and_memory_models_match_the_persisted_columns",)),
    ("AC-07: a NOT NULL column read as nullable", M,
     "    role_group: str\n    description: str | None\n    domains: list[str]",
     "    role_group: str | None\n    description: str | None\n    domains: list[str]",
     (f"{TA}::test_wi_m3_20_persona_and_memory_models_match_the_persisted_columns",)),
    # Question_set 1.7.
    ("AC-08: a top-level M3 key refused", Q,
     '             "owners", "personas_ref", "user_timezone")',
     '             "owners", "personas_ref")',
     (f"{TA}::test_wi_m3_20_valid_m3_question_set_validates",)),
    # inline objects modelled exactly, and the recursive mirror.
    ("r1 P0-1: PlanCell.filters an open map again (the review's case)", M,
     "    filters: list[PlanCellFilter]\n    time_grain: TimeGrain | None\n    target_count",
     "    filters: list[dict[str, Any]]\n    time_grain: TimeGrain | None\n    target_count",
     (f"{MIRROR}[PlanCell]",)),
    ("r1 P0-1: a map's values an open object again", M,
     "    personas: dict[str, BenchmarkItemPersona]", "    personas: dict[str, dict[str, Any]]",
     (f"{MIRROR}[BenchmarkItem]",)),
    ("r1 P0-1: an inline object left open", M,
     '    """PlanCell.filters[]."""\n\n    model_config = ConfigDict(extra="forbid")\n',
     '    """PlanCell.filters[]."""\n\n',
     (f"{MIRROR}[PlanCell]",
      f"{TA}::test_wi_m3_20_an_inline_object_refuses_what_its_contract_refuses")),
    ("r1 P0-1: an inline enum widened", M,
     '    op: Literal["eq", "in", "range"]', '    op: Literal["eq", "in", "range", "like"]',
     (f"{MIRROR}[PlanCell]",)),
    ("r1 P0-1: an inline bound dropped", M,
     "    use: float = Field(ge=0)\n    centrality: float = Field(ge=0)",
     "    use: float\n    centrality: float = Field(ge=0)",
     (f"{MIRROR}[PlanCell]",
      f"{TA}::test_wi_m3_20_an_inline_object_refuses_what_its_contract_refuses")),
    ("r1 P0-1: an inline required field made optional", M,
     "    provenance: Literal[\"history\", \"agent_benchmark\", \"feedback\"]\n    source_ref: str | None\n",
     "    provenance: Literal[\"history\", \"agent_benchmark\", \"feedback\"]\n"
     "    source_ref: str | None = None\n",
     (f"{MIRROR}[PlanCell]",
      f"{TA}::test_wi_m3_20_an_inline_object_refuses_what_its_contract_refuses")),
    ("r1 P0-1: uniqueItems not enforced", M,
     "    models: Annotated[list[str], AfterValidator(_two_different)] = Field(",
     "    models: list[str] = Field(",
     (f"{TA}::test_wi_m3_20_an_inline_object_refuses_what_its_contract_refuses",)),
    ("r1 P0-1: the comparator doesn't follow a model's reference", TM,
     "    if _ref_name(ours) and follow_ours:  # the contract writes it inline: compare the shape\n"
     "        ours = model_defs[_ref_name(ours)]\n",
     "    if _ref_name(ours) and follow_ours:  # the contract writes it inline: compare the shape\n"
     "        return\n",
     (f"{TM}::test_wi_m2_28_the_mirror_compares_inline_objects_recursively",)),
    ("r1 P0-1: the comparator takes an open map for an object", TM,
     '        return "object" if "properties" in node else "map"', '        return "map"',
     (f"{TM}::test_wi_m2_28_the_mirror_compares_inline_objects_recursively",)),
    ("r1 P0-1: the comparator ignores closedness", TM,
     "        if theirs.get(\"additionalProperties\") is False and ours.get(\"additionalProperties\") is not False:",
     "        if False:",
     (f"{TM}::test_wi_m2_28_the_mirror_compares_inline_objects_recursively",)),
    ("r1 P0-1: the comparator skips nested properties", TM,
     "        for field in t_props:\n            if field in o_props:",
     "        for field in ():\n            if field in o_props:",
     (f"{TM}::test_wi_m2_28_the_mirror_compares_inline_objects_recursively",)),
    ("r1 P0-1: an inline object not mapped to a model", TA,
     '    "LevelScorecard.safety": models.SafetySummary,\n}',
     "}",
     (f"{TA}::test_wi_m3_20_every_inline_object_has_its_model",)),
    # Review r1 P0-2 and P0-3.
    ("r1 P0-2: cost_cap takes an explicit null", M,
     "    cost_cap: Annotated[ScopeCostCap | SkipJsonSchema[None], BeforeValidator(_not_null)] = Field(",
     "    cost_cap: ScopeCostCap | SkipJsonSchema[None] = Field(",
     (f"{TA}::test_wi_m3_20_cost_cap_omitted_is_accepted_and_null_is_refused",
      f"{TA}::test_wi_m3_20_cost_cap_through_the_route")),
    ("r1 P0-3: createScope takes assets", R,
     "    if body.scope_id == RESERVED_SCOPE_ID:", "    if False:",
     (f"{TA}::test_wi_m3_20_create_scope_refuses_assets_with_the_reserved_code",)),
    ("r1 P0-3: the reserved code missing from the 422", R,
     '            detail=f"scope_id: {RESERVED_SCOPE_ID} is reserved", code="scope_id_reserved",',
     '            detail=f"scope_id: {RESERVED_SCOPE_ID} is reserved", code="scope_empty",',
     (f"{TA}::test_wi_m3_20_create_scope_refuses_assets_with_the_reserved_code",)),
    # The runs bootstrap stays v1.
    ("AC-09: a 1.16 column bootstrapped by the router", ST,
     '    ("error", "STRING", True),\n)',
     '    ("error", "STRING", True),\n    ("scope_id", "STRING", True),\n)',
     (f"{TD}::test_wi_m1_13_runs_ddl_columns_equal_the_uc_contract",
      f"{TD}::test_wi_m1_13_runs_ddl_statement_is_exactly_the_contract_columns")),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
