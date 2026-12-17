"""planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3_21.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status),
each target run on its own with JUnit XML, and a target caught only when it fails on an
assertion. Each plant names the criterion or failure-modes row of
it breaks, or the review r1 finding
(round 2) it would reopen.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

P = "backend/services/genie_one_eval_personas.py"
S = "backend/services/genie_one_eval_scopes.py"  # api 1.74: the Domains list's reader
D = "backend/services/genie_one_eval_diagnostics.py"
V = "backend/routers/_validators.py"
R = "backend/routers/genie_one_eval.py"
A = "backend/services/genie_one_eval_access.py"  # the gate and its route class (chat-lead-g)
T = "backend/tests/test_wi_m3_21_personas.py"
X = "backend/tests/test_wi_m3_21_personas_transport.py"
M23 = "backend/tests/test_lane_m23_persona_group_kind.py"  # The walk's W22, W23
CONTROL = (T, X, "backend/tests/test_wi_m3_20_route_stubs_and_models.py")
LEAK = f"{X}::test_wi_m3_21_nothing_leaks_through_any_logger_or_stream"
ENTRY = f"{X}::test_wi_m3_21_each_entry_point_is_contained_on_its_own"
DEPLOYED = f"{X}::test_wi_m3_21_the_access_check_leaks_nothing_in_deployed_mode"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # Unreadable is unknown, never ok.
    ("AC-04: an unreadable group read as ok", P,
     '        return PersonaSetupStep(step="group", status="unknown", sql=None), "unknown"\n'
     "    if not found:",
     '        return PersonaSetupStep(step="group", status="ok", sql=None), "none"\n'
     "    if not found:",
     (f"{T}::test_wi_m3_21_unreadable_group_is_unknown",)),
    ("AC-04: Assume read as ok (Q-01 assumed away)", P,
     '    unknown = PersonaSetupStep(step="assume", status="unknown", sql=None)\n',
     '    unknown = PersonaSetupStep(step="assume", status="ok", sql=None)\n',
     (f"{T}::test_wi_m3_21_assume_unknown_without_a_record",
      f"{T}::test_wi_m3_21_one_readable_asset_is_enough")),
    ("AC-04: members ignored", P,
     '                  else "shared" if members else "none")',
     '                  else "none")',
     (f"{T}::test_wi_m3_21_members_make_a_shared_role",)),
    ("AC-04: a grant to another principal counted", P,
     "            if holder != principal:\n                continue",
     "            if False:\n                continue",
     (f"{T}::test_wi_m3_21_other_principals_grants_ignored",)),
    ("AC-04: an unreadable grant probe read as missing", P,
     '            logger.warning("Genie One Eval personas: grant probe undecided (%s)", type(exc).__name__)\n'
     "            undecided = True\n",
     '            logger.warning("Genie One Eval personas: grant probe undecided (%s)", type(exc).__name__)\n',
     (f"{T}::test_wi_m3_21_unreadable_grants_is_unknown",
      f"{T}::test_wi_m3_21_missing_needs_every_asset_read")),
    ("AC-04: the grant probe's cap read as missing", P,
     "    undecided = not assets or len(assets) > GRANT_PROBE_ASSETS",
     "    undecided = not assets",
     (f"{T}::test_wi_m3_21_grant_probe_cap",)),
    ("AC-04: the group matched by SCIM's case-blind eq", P,
     '        found = [g for g in _scim_groups(ws, role_group) if g["displayName"] == role_group]',
     '        found = [g for g in _scim_groups(ws, role_group)\n'
     '                 if str(g["displayName"]).lower() == role_group.lower()]',
     (f"{T}::test_wi_m3_21_group_matched_exactly",)),
    ("AC-04: no resolution read as missing", P,
     "    undecided = not assets or len(assets) > GRANT_PROBE_ASSETS",
     "    undecided = len(assets) > GRANT_PROBE_ASSETS",
     (f"{T}::test_wi_m3_21_no_resolution_leaves_data_grant_unknown",)),
    ("AC-04: ALL_PRIVILEGES not counted", P,
     '    return needed in privileges or "ALL_PRIVILEGES" in privileges',
     "    return needed in privileges",
     (f"{T}::test_wi_m3_21_all_privileges_counts",)),
    # Printed SQL only, never run; names quoted from allow-lists.
    ("AC-03: a create or grant statement in the module", P,
     "    stored = _rows(settings, scope_id, persona_id)\n",
     "    store.execute(settings, f\"CREATE GROUP `{body.role_group}`\")\n"
     "    stored = _rows(settings, scope_id, persona_id)\n",
     (f"{T}::test_wi_m3_21_the_app_issues_no_create_or_grant",)),
    ("AC-03: a printed catalog name not checked", P,
     "    if not (IDENTIFIER.fullmatch(catalog) and IDENTIFIER.fullmatch(schema)):",
     "    if False:",
     (f"{T}::test_wi_m3_21_unprintable_names_print_no_sql",
      f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql")),
    ("AC-03: an unchecked name put into a request path", P,
     "        if not all(IDENTIFIER.fullmatch(part) for part in (catalog, schema, table)):",
     "        if False:",
     (f"{T}::test_wi_m3_21_unprintable_names_print_no_sql",)),
    ("AC-03: the guard takes any statement", T,
     '                found.append(f"execute() runs {words[0] if words else \'nothing\'}")',
     "                pass",
     (f"{T}::test_wi_m3_21_the_guard_refuses_each_form",)),
    ("AC-03: the guard takes two statements in one", T,
     '            elif ";" in sql:\n                found.append("execute() with more than one statement")\n',
     "",
     (f"{T}::test_wi_m3_21_the_guard_refuses_each_form",)),
    ("AC-03: the guard takes a write to any table", T,
     "                if _write_target(node.args[1]) != \"settings.table('personas')\":",
     "                if False:",
     (f"{T}::test_wi_m3_21_the_guard_refuses_each_form",)),
    ("AC-03: the guard takes any HTTP method", T,
     '            if not (isinstance(method, ast.Constant) and method.value == "GET") or any(',
     "            if False and any(",
     (f"{T}::test_wi_m3_21_the_guard_refuses_each_form",)),
    # The registry.
    ("AC-05: the domain check dropped", P,
     "    check_domains(definition, body)\n", "",
     (f"{T}::test_wi_m3_21_domain_outside_the_scope_is_422",)),
    ("AC-05 (api 1.200): a request's expect_defaults stored again", P,
     '        "expect_defaults_json": json.dumps({}),  # uc 1.77 / api 1.200: retired, written as {} whatever the request sent',
     '        "expect_defaults_json": json.dumps(body.expect_defaults),  # uc 1.77 / api 1.200: retired',
     (f"{T}::test_wi_m3_21_expect_defaults_is_retired_and_a_request_value_is_ignored",)),
    ("AC-05: a write before the admin check (no x-access)", R,
     'responses=_M3_RESPONSES, openapi_extra={"x-access": ADMINS_ONLY})',
     "responses=_M3_RESPONSES)",
     (f"{T}::test_wi_m3_21_a_non_admin_gets_403_and_nothing_is_written",)),
    ("AC-05: the creator overwritten on update", P,
     '        "t.setup_status_json = s.setup_status_json, t.updated_at = s.updated_at "',
     '        "t.setup_status_json = s.setup_status_json, t.updated_at = s.updated_at, "\n'
     '        "t.created_by = s.created_by "',
     (f"{T}::test_wi_m3_21_write_row_is_one_parameterised_merge",)),
    ("AC-07: a row of another scope read", P,
     '    sql = (f"SELECT {_PERSONA_COLUMNS} FROM {settings.table(\'personas\')} "\n'
     '           "WHERE scope_id = :scope_id")',
     '    sql = (f"SELECT {_PERSONA_COLUMNS} FROM {settings.table(\'personas\')} "\n'
     '           "WHERE scope_id = :scope_id OR 1 = 1")',
     (f"{T}::test_wi_m3_21_rows_are_keyed_by_scope",)),
    ("AC-07: a bad stored row shown", P,
     "        except (ValueError, TypeError, KeyError):\n            bad += 1\n            continue",
     "        except (ValueError, TypeError, KeyError):\n            raise",
     (f"{T}::test_wi_m3_21_a_bad_row_is_left_out",)),
    # Suggestions (api 1.74: from the Domains list, restated 2026-11-24).
    ("AC-02: the Domains list unreadable answered 502", P,
     "    except Exception as exc:  # noqa: BLE001 - AC-WI-M3-21.2: a 200, never a 502",
     "    except ZeroDivisionError as exc:  # noqa: BLE001 - AC-WI-M3-21.2: a 200, never a 502",
     (f"{T}::test_wi_m3_21_domains_unreadable",
      f"{T}::test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable",
      f"{X}::test_wi_m3_21_nothing_leaks_through_any_logger_or_stream[probe-errors]")),
    ("AC-02: a Domains entry off its shape read as listed", P,
     "        if not isinstance(key, str) or not key or not isinstance(name, str) or not name:\n"
     '            raise TypeError("a Domains entry off the listed shape")',
     "        if False:\n"
     '            raise TypeError("a Domains entry off the listed shape")',
     (f"{T}::test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable[an-entry-without-its-tag-key]",
      f"{T}::test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable[an-entry-without-its-name]")),
    ("AC-02: a partial Domains list read as complete (the scopes service's reader)", S,
     '            raise TypeError("a Domains page token off the shape or seen twice")',
     "            return out",
     (f"{T}::test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable[a-token-not-text]",
      f"{T}::test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable[a-token-seen-twice]")),
    ("AC-01: only the first Domains page read (the scopes service's reader)", S,
     '        token = page.get("next_page_token")\n        if token is None or token == "":\n'
     "            return out",
     '        token = page.get("next_page_token")\n        if True:\n'
     "            return out",
     (f"{T}::test_wi_m3_21_every_domains_page_is_read",)),
    ("AC-01: a domain guessed from tags alone (the Domains list not consulted)", P,
     "    keys = [k for k in domain_keys(definition) if k in listed and k in carried][:SUGGESTED_DOMAINS]",
     "    keys = [k for k in domain_keys(definition) if k in carried][:SUGGESTED_DOMAINS]",
     (f"{T}::test_wi_m3_21_a_tag_alone_is_never_a_domain",
      f"{T}::test_wi_m3_21_no_listed_domain_is_no_domains")),
    ("AC-01: a listed domain the scope's assets don't carry suggested", P,
     "    keys = [k for k in domain_keys(definition) if k in listed and k in carried][:SUGGESTED_DOMAINS]",
     "    keys = [k for k in domain_keys(definition) if k in listed][:SUGGESTED_DOMAINS]",
     (f"{T}::test_wi_m3_21_a_listed_domain_the_assets_dont_carry_is_not_suggested",
      f"{T}::test_wi_m3_21_assets_carrying_no_listed_domain_are_no_domains")),
    ("AC-01: a listed, carried key outside the definition suggested", P,
     "    keys = [k for k in domain_keys(definition) if k in listed and k in carried][:SUGGESTED_DOMAINS]",
     "    keys = [k for k in [*domain_keys(definition), *sorted(carried)] if k in listed and k in carried]"
     "[:SUGGESTED_DOMAINS]",
     (f"{T}::test_wi_m3_21_a_carried_listed_key_outside_the_definition_is_not_suggested",)),
    ("AC-01: a key carried by any inclusion, not the domain resolver's", P,
     '    return {r.ref for a in resolution.assets for r in a.included_because if r.via == "domain"}',
     "    return {r.ref for a in resolution.assets for r in a.included_because}",
     (f"{T}::test_wi_m3_21_assets_carrying_no_listed_domain_are_no_domains[assets-carry-no-listed-key]",)),
    ("AC-02: no domain answered with a lone outsider, not no_domains", P,
     "    if not domains:\n"
     '        return PersonaSuggestions(scope_id=scope_id, suggestions=[], reason="no_domains")\n',
     "",
     (f"{T}::test_wi_m3_21_no_listed_domain_is_no_domains",
      f"{T}::test_wi_m3_21_no_suggestible_domain_is_no_domains")),
    ("AC-01: the definition's name taken over the Domains list's", P,
     "name=_label(listed[key], names.get(key)) or slug,",
     "name=_label(names.get(key), listed[key]) or slug,",
     (f"{T}::test_wi_m3_21_a_suggestion_takes_the_domains_lists_name",)),
    ("AC-01: a suggestion from raw domain text", P,
     '        if not TAG_KEY.fullmatch(key) or slug is None or slug in ("exec", "outsider"):',
     '        if slug is None or slug in ("exec", "outsider"):',
     (f"{T}::test_wi_m3_21_suggestions_are_allow_listed",)),
    ("AC-01: no exec persona", P,
     '    out.append(PersonaSuggestion(persona_id="exec", kind="exec", name="Executive",',
     '    if False: out.append(PersonaSuggestion(persona_id="exec", kind="exec", name="Executive",',
     (f"{T}::test_wi_m3_21_three_domains_give_three_an_exec_and_an_outsider",)),
    ("AC-01: no cap on suggested domains", P,
     "    keys = [k for k in domain_keys(definition) if k in listed and k in carried][:SUGGESTED_DOMAINS]",
     "    keys = [k for k in domain_keys(definition) if k in listed and k in carried]",
     (f"{T}::test_wi_m3_21_suggestion_cap",)),
    ("AC-01: a tag table read back in the module", P,
     "def _carried_keys(",
     "_TAGS = 'SELECT tag_name FROM system.information_schema.table_tags'\n\n\ndef _carried_keys(",
     (f"{T}::test_wi_m3_21_suggestions_read_no_tags",)),
    # Allow-lists, and nothing logged.
    ("AC-06: a role group outside the allow-list stored", V,
     "    if not _ROLE_GROUP.fullmatch(value):", "    if False:",
     (f"{T}::test_wi_m3_21_persona_text_outside_the_allow_list_is_422",)),
    ("AC-06: control characters in a name", V,
     "    if not value or len(value) > PERSONA_NAME_LENGTH or _unprintable(value):",
     "    if not value or len(value) > PERSONA_NAME_LENGTH:",
     (f"{T}::test_wi_m3_21_persona_text_outside_the_allow_list_is_422",
      f"{T}::test_wi_m3_21_unicode_category_c_is_422")),
    ("AC-06: an upstream message in the 502", R,
     '    upstream messages never reach the response or the log (F-098, AC-06)."""\n'
     '    logger.warning("Genie One Eval: %s failed (%s)", what, type(exc).__name__)\n'
     '    return HTTPException(status_code=502, detail=f"{what} failed: {type(exc).__name__}")',
     '    upstream messages never reach the response or the log (F-098, AC-06)."""\n'
     '    logger.warning("Genie One Eval: %s failed (%s)", what, type(exc).__name__)\n'
     '    return HTTPException(status_code=502, detail=f"{what} failed: {exc}")',
     (f"{T}::test_wi_m3_21_registry_read_failure_is_502",)),
    ("AC-06: a failure's message logged", P,
     '        logger.warning("Genie One Eval personas: group lookup undecided (%s)", type(exc).__name__)',
     '        logger.warning("Genie One Eval personas: group lookup undecided (%s)", exc)',
     (f"{T}::test_wi_m3_21_no_body_name_tag_or_upstream_message_is_logged",)),
    ("AC-06: a body logged", P,
     "    definition, resolution = scope(settings, scope_id)\n    check_domains(definition, body)",
     "    logger.info(\"saving %s\", body.model_dump())\n"
     "    definition, resolution = scope(settings, scope_id)\n    check_domains(definition, body)",
     (f"{T}::test_wi_m3_21_no_body_name_tag_or_upstream_message_is_logged",)),
    # one boundary before every upstream call, read below the transport.
    # Through the routes the route's boundary covers these; each service entry point keeps
    # its own for any other caller, read by calling it directly.
    ("P1-1: the service boundary not entered", P,
     "        with contained():\n            return fn(*args, **kwargs)",
     "        return fn(*args, **kwargs)",
     (f"{ENTRY}[suggestions]", f"{ENTRY}[upsert_persona]", f"{ENTRY}[list_personas]")),
    ("P1-1: suggestions outside the boundary", P,
     "@_contained\ndef suggestions(", "def suggestions(",
     (f"{ENTRY}[suggestions]",)),
    ("P1-1: the upsert outside the boundary", P,
     "@_contained\ndef upsert_persona(", "def upsert_persona(",
     (f"{ENTRY}[upsert_persona]",)),
    ("P1-1: the registry read outside the boundary", P,
     "@_contained\ndef list_personas(", "def list_personas(",
     (f"{ENTRY}[list_personas]",)),
    # the route's boundary from before the access check to the end.
    ("P1-1 r2: containment entered after authorization", A,
     "            with contained():\n"
     "                await run_in_threadpool(require_eval_access, request)\n"
     "                if admins_only:\n"
     "                    await run_in_threadpool(require_persona_admin, request)\n"
     "                request.state.eval_access_checked = True\n"
     "                return await handler(request)",
     "            await run_in_threadpool(require_eval_access, request)\n"
     "            if admins_only:\n"
     "                await run_in_threadpool(require_persona_admin, request)\n"
     "            request.state.eval_access_checked = True\n"
     "            with contained():\n"
     "                return await handler(request)",
     tuple(f"{DEPLOYED}[{case}]" for case in (
         "obo-admin", "directory-fallback-admin", "obo-non-admin-refused",
         "directory-non-admin-refused", "both-unreadable-refused"))),
    ("P1-1 r2: a persona route left out of the boundary", A,
     "            with contained():\n"
     "                await run_in_threadpool(require_eval_access, request)\n",
     "            with (__import__('contextlib').nullcontext() if self.path.endswith('/persona-suggestions')\n"
     "                  else contained()):\n"
     "                await run_in_threadpool(require_eval_access, request)\n",
     (f"{DEPLOYED}[obo-admin]",)),
    ("P1-1 r2: the access check left out of the boundary", A,
     "            with contained():\n"
     "                await run_in_threadpool(require_eval_access, request)\n",
     "            await run_in_threadpool(require_eval_access, request)\n"
     "            with contained():\n",
     (f"{DEPLOYED}[directory-fallback-admin]", f"{DEPLOYED}[both-unreadable-refused]")),
    ("P1-1: urllib3 left out of the trees", D,
     'TREES = ("databricks", "requests", "urllib3", "httpx", "httpcore")',
     'TREES = ("databricks", "requests", "httpx", "httpcore")',
     (f"{LEAK}[upstream-answers]",)),
    ("P1-1: http.client's print not shadowed", D,
     "            http.client.print = self._print\n", "",
     (f"{LEAK}[upstream-answers]",
      f"{X}::test_wi_m3_21_transport_records_are_there_withheld_and_only_during_the_call")),
    ("Cycle: a block wraps a chain that already reaches it", D,
     "            if not self._factory_reaches_us():\n", "            if True:\n",
     (f"{X}::test_wi_m3_21_the_engine_installing_inside_a_block_makes_no_cycle",)),
    ("Cycle fix fails open: the chain read as reaching the block when it doesn't", D,
     "        return self._probe.reached\n", "        return True\n",
     (f"{X}::test_wi_m3_21_the_engine_installing_inside_a_block_makes_no_cycle",)),
    # completeness by allow-list.
    ("P1-2: totalResults not required", P,
     "        if total is None or (expected is not None and total != expected):\n"
     '            raise Incomplete("totalResults")',
     "        total = 0 if total is None else total",
     (f"{T}::test_wi_m3_21_an_incomplete_scim_answer_is_unknown",)),
    ("P1-2: only the first SCIM page read", P,
     "        if len(found) == total:\n            return found",
     "        if True:\n            return found",
     (f"{T}::test_wi_m3_21_every_scim_page_is_read",
      f"{T}::test_wi_m3_21_an_incomplete_scim_answer_is_unknown")),
    # identity fields readable, pagination typed and consistent.
    ("P1-2 r2: a displayName not required to be a string", P,
     'isinstance(r, dict) and isinstance(r.get("displayName"), str) for r in resources):',
     'isinstance(r, dict) and r.get("displayName") is not None for r in resources):',
     (f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[int-display-name]",)),
    ("P1-2 r2: a boolean totalResults read as a count", P,
     "    return value if type(value) is int and value >= 0 else None",
     "    return value if isinstance(value, int) and value >= 0 else None",
     (f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[false-total]",
      f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[true-total]")),
    ("P1-2 r2: totalResults allowed to change between pages", P,
     "        if total is None or (expected is not None and total != expected):",
     "        if total is None:",
     (f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[total-changes]",)),
    ("P1-2 r2: more resources than totalResults read as complete", P,
     "        if len(found) > total:\n"
     '            raise Incomplete("more resources than totalResults")\n'
     "        if len(found) == total:\n",
     "        if len(found) >= total:\n",
     (f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[zero-with-a-match]",
      f"{T}::test_wi_m3_21_an_inconsistent_scim_answer_is_unknown[one-with-two]")),
    ("P1-2 r2: member entries not checked", P,
     "                  or not all(isinstance(m, dict) for m in members)\n", "",
     (f"{T}::test_wi_m3_21_members_not_read_as_a_list_are_unknown",)),
    ("P1-2 r2: an assignment without its principal skipped", P,
     '            if not isinstance(holder, str):\n                raise Incomplete("principal")\n',
     "",
     (f"{T}::test_wi_m3_21_an_unreadable_grant_field_is_unknown[no-principal]",
      f"{T}::test_wi_m3_21_an_unreadable_grant_field_is_unknown[null-principal]")),
    ("P1-2 r2: a falsy next_page_token read as the last page", P,
     '        if token is None or token == "":\n            return out',
     "        if not token:\n            return out",
     (f"{T}::test_wi_m3_21_an_unreadable_grant_field_is_unknown[zero-token]",
      f"{T}::test_wi_m3_21_an_unreadable_grant_field_is_unknown[false-token]")),
    ("P1-2: the SCIM page cap read as complete", P,
     '        start += len(resources)\n    raise Incomplete("the page cap")',
     "        start += len(resources)\n    return found",
     (f"{T}::test_wi_m3_21_the_scim_page_cap_is_unknown",)),
    ("P1-2: omitted members read as none", P,
     '    membership = ("unknown" if not isinstance(members, list)',
     '    members = [] if members is None else members\n'
     '    membership = ("unknown" if not isinstance(members, list)',
     (f"{T}::test_wi_m3_21_members_not_read_as_a_list_are_unknown",)),
    ("P1-2: absent assignments read as none", P,
     '        if not isinstance(assignments, list):\n            raise Incomplete("privilege_assignments")',
     "        assignments = assignments if isinstance(assignments, list) else []",
     (f"{T}::test_wi_m3_21_an_incomplete_grant_answer_is_unknown",)),
    ("P1-2: absent privileges read as none", P,
     '            if not isinstance(privileges, list):\n                raise Incomplete("privileges")',
     "            privileges = privileges if isinstance(privileges, list) else []",
     (f"{T}::test_wi_m3_21_an_incomplete_grant_answer_is_unknown",)),
    ("P1-2: next_page_token not followed", P,
     '        token = page.get("next_page_token")\n        if token is None or token == "":',
     '        token = page.get("next_page_token")\n        if True:',
     (f"{T}::test_wi_m3_21_every_grant_page_is_read",)),
    ("P1-2: the grant page cap read as complete", P,
     '            raise Incomplete("next_page_token")\n    raise Incomplete("the page cap")',
     '            raise Incomplete("next_page_token")\n    return out',
     (f"{T}::test_wi_m3_21_an_unread_grant_page_is_unknown",)),
    # one precedence.
    ("P1-3: unknown before missing", P,
     'PRECEDENCE = ("shared_role", "missing", "unknown", "ok")',
     'PRECEDENCE = ("shared_role", "unknown", "missing", "ok")',
     (f"{T}::test_wi_m3_21_the_aggregate_follows_the_table",
      f"{T}::test_wi_m3_21_missing_group_names_no_sql")),
    ("P1-3: missing before shared_role", P,
     'PRECEDENCE = ("shared_role", "missing", "unknown", "ok")',
     'PRECEDENCE = ("missing", "shared_role", "unknown", "ok")',
     (f"{T}::test_wi_m3_21_the_aggregate_follows_the_table",)),
    ("P1-3: unknown membership read as ok", P,
     '    seen.add({"shared": "shared_role", "unknown": "unknown", "none": "ok"}[membership])',
     '    seen.add({"shared": "shared_role", "unknown": "ok", "none": "ok"}[membership])',
     (f"{T}::test_wi_m3_21_the_aggregate_follows_the_table",
      f"{T}::test_wi_m3_21_ok_only_when_everything_is_ok")),
    # every missing step with a safe target carries its SQL.
    ("P1-4: no grant SQL when the group is missing", P,
     '        data = PersonaSetupStep(step="data_grant", status="missing",\n'
     "                                sql=_grant_target_sql(role_group, resolution))",
     '        data = PersonaSetupStep(step="data_grant", status="missing",\n'
     "                                sql=None)",
     (f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql",)),
    ("P1-4: no grant SQL when the group exists", P,
     '        return PersonaSetupStep(step="data_grant", status="missing",\n'
     "                                sql=_grant_sql_of(role_group, missing_ref))",
     '        return PersonaSetupStep(step="data_grant", status="missing",\n'
     "                                sql=None)",
     (f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql",
      f"{T}::test_wi_m3_21_no_readable_asset_is_missing")),
    ("P1-4: only the first asset tried as the target", P,
     "        if sql:\n            return sql\n    return None",
     "        return sql\n    return None",
     (f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql",)),
    # api 1.79: the group step never names SQL, and a
    # workspace-local group (SCIM meta.resourceType WorkspaceGroup) is never ok.
    ("1.79: CREATE GROUP SQL returned again for a missing group", P,
     '        return PersonaSetupStep(step="group", status="missing", sql=None), "none"',
     '        return PersonaSetupStep(step="group", status="missing",\n'
     '                                sql=f"CREATE GROUP `{role_group}`;"), "none"',
     (f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql",
      f"{T}::test_wi_m3_21_missing_group_names_no_sql")),
    ("1.79: CREATE GROUP SQL returned for a workspace-local group", P,
     '        return PersonaSetupStep(step="group", status="missing", sql=None,\n'
     '                                reason="workspace_local"), "none"',
     '        return PersonaSetupStep(step="group", status="missing", sql=f"CREATE GROUP `{role_group}`;",\n'
     '                                reason="workspace_local"), "none"',
     (f"{T}::test_wi_m3_21_the_group_kind_decides_the_group_step[workspace-local]",
      f"{T}::test_wi_m3_21_a_workspace_local_group_is_missing_never_ok",
      f"{X}::test_wi_m3_21_a_workspace_local_group_through_the_transport")),
    ("1.79: a workspace-local group read as ok", P,
     "    if kind == WORKSPACE_LOCAL_GROUP:\n"
     '        return PersonaSetupStep(step="group", status="missing", sql=None,\n'
     '                                reason="workspace_local"), "none"\n'
     "    if kind != ACCOUNT_GROUP:",
     "    if kind not in (ACCOUNT_GROUP, WORKSPACE_LOCAL_GROUP):",
     (f"{T}::test_wi_m3_21_the_group_kind_decides_the_group_step[workspace-local]",
      f"{T}::test_wi_m3_21_a_workspace_local_group_is_missing_never_ok",
      f"{X}::test_wi_m3_21_a_workspace_local_group_through_the_transport")),
    ("1.79: a group of no stated kind read as an account group", P,
     '    return (kind, None) if kind else (None, "kind_unread")',
     "    return (kind or ACCOUNT_GROUP, None)",
     (f"{T}::test_wi_m3_21_the_group_kind_decides_the_group_step[no-meta]",
      f"{T}::test_wi_m3_21_a_meta_off_its_shape_is_unknown",
      f"{M23}::test_m23_a_kind_neither_read_states_is_kind_unread_never_not_an_account_group")),
    ("lane M23 (W22): a kind the lookup omits never read again by id", P,
     "        kind, why = _kind_by_id(ws, found[0])",
     '        kind, why = None, "kind_unread"',
     (f"{M23}::test_m23_an_account_group_the_lookup_states_no_kind_for_reads_as_an_account_group",
      f"{M23}::test_m23_a_workspace_local_group_the_lookup_states_no_kind_for_reads_as_not_an_account_group")),
    ("lane M23 (W23): too_many_assets ahead of a failed probe", P,
     '    reason = "no_assets" if not assets else None',
     '    reason = "no_assets" if not assets else "too_many_assets" if len(assets) > GRANT_PROBE_ASSETS else None',
     (f"{M23}::test_m23_a_failed_probe_names_its_own_reason_before_too_many_assets",)),
    ("1.79: the group's meta not asked for", P,
     'SCIM_ATTRIBUTES = "id,displayName,members,meta"',
     'SCIM_ATTRIBUTES = "id,displayName,members"',
     (f"{T}::test_wi_m3_21_the_group_read_asks_for_meta",
      f"{X}::test_wi_m3_21_a_workspace_local_group_through_the_transport")),
    ("P1-4: the role group printed unquoted", P,
     '            f"GRANT USE SCHEMA, SELECT ON SCHEMA `{catalog}`.`{schema}` TO `{role_group}`;")',
     '            f"GRANT USE SCHEMA, SELECT ON SCHEMA `{catalog}`.`{schema}` TO {role_group};")',
     (f"{T}::test_wi_m3_21_each_missing_step_carries_its_sql",)),
    # write, then probe, then return what was observed after the write.
    ("P1-5: probed before the write", P,
     "    _write_row(settings, {\n"
     '        "scope_id": scope_id, "persona_id": persona_id, "name": body.name,\n'
     '        "role_group": body.role_group, "description": body.description,\n'
     '        "domains_json": json.dumps(body.domains),\n'
     '        "expect_defaults_json": json.dumps({}),  # uc 1.77 / api 1.200: retired, written as {} whatever the request sent\n'
     '        "setup_status_json": None, "created_by": caller, "updated_at": datetime.now(UTC)})\n'
     "    setup = probe_setup(client(), body.role_group, resolution, settings=settings,\n"
     "                        scope_id=scope_id, persona_id=persona_id)\n",
     "    setup = probe_setup(client(), body.role_group, resolution, settings=settings,\n"
     "                        scope_id=scope_id, persona_id=persona_id)\n"
     "    _write_row(settings, {\n"
     '        "scope_id": scope_id, "persona_id": persona_id, "name": body.name,\n'
     '        "role_group": body.role_group, "description": body.description,\n'
     '        "domains_json": json.dumps(body.domains),\n'
     '        "expect_defaults_json": json.dumps({}),  # uc 1.77 / api 1.200: retired, written as {} whatever the request sent\n'
     '        "setup_status_json": None, "created_by": caller, "updated_at": datetime.now(UTC)})\n',
     (f"{T}::test_wi_m3_21_upsert_writes_then_probes_then_records",
      f"{T}::test_wi_m3_21_a_failed_write_probes_nothing")),
    ("P1-5: the observation never recorded", P,
     "    _record_setup(settings, scope_id, persona_id, setup.model_dump_json())\n", "",
     (f"{T}::test_wi_m3_21_upsert_writes_then_probes_then_records",)),
    ("P1-5: the read-back not compared", P,
     "    if persona.setup != setup:", "    if False:",
     (f"{T}::test_wi_m3_21_an_observation_not_read_back_is_502",)),
    ("P1-5: the update keyed loosely", P,
     '        "WHERE scope_id = :scope_id AND persona_id = :persona_id",\n'
     '        {"setup_status_json": setup_json,',
     '        "WHERE scope_id = :scope_id",\n'
     '        {"setup_status_json": setup_json,',
     (f"{T}::test_wi_m3_21_record_setup_is_one_parameterised_update",)),
    # the printable policy across Unicode.
    ("P2: ASCII controls only", V,
     '    return any(unicodedata.category(ch).startswith("C") and ch not in allowed for ch in value)',
     "    return any((ord(ch) < 32 or ord(ch) == 127) and ch not in allowed for ch in value)",
     (f"{T}::test_wi_m3_21_unicode_category_c_is_422",
      f"{T}::test_wi_m3_21_the_validators_refuse_category_c")),
    ("P2: Cc only, format characters let through", V,
     '    return any(unicodedata.category(ch).startswith("C") and ch not in allowed for ch in value)',
     '    return any(unicodedata.category(ch) == "Cc" and ch not in allowed for ch in value)',
     (f"{T}::test_wi_m3_21_unicode_category_c_is_422",)),
    ("P2: carriage return allowed in a description", V,
     'DESCRIPTION_ALLOWED = frozenset("\\t\\n")', 'DESCRIPTION_ALLOWED = frozenset("\\t\\n\\r")',
     (f"{T}::test_wi_m3_21_unicode_category_c_is_422",
      f"{T}::test_wi_m3_21_only_tab_and_newline_are_allowed_and_only_in_a_description")),
    ("P2: tab and newline allowed in a name", V,
     "    if not value or len(value) > PERSONA_NAME_LENGTH or _unprintable(value):",
     "    if not value or len(value) > PERSONA_NAME_LENGTH or _unprintable(value, DESCRIPTION_ALLOWED):",
     (f"{T}::test_wi_m3_21_only_tab_and_newline_are_allowed_and_only_in_a_description",
      f"{T}::test_wi_m3_21_persona_text_outside_the_allow_list_is_422")),
    # restated (Q-01, uc 1.37): the evaluation job's Assume check.
    ("21.4: a row for an old role_group read as checked", P,
     'row.get("role_group") != role_group or ', "",
     (f"{T}::test_wi_m3_21_a_row_for_another_role_group_is_unknown",)),
    ("21.4: a stored reason outside the contract's shapes shown", P,
     "isinstance(reason, str) and _ASSUME_REASON.fullmatch(reason) is not None)",
     "isinstance(reason, str))",
     (f"{T}::test_wi_m3_21_an_odd_check_row_never_reads_ok_or_shows_text",)),
    ("21.4: the job's check ignored, assume always unknown", P,
     "    assume = _assume_step(settings, scope_id, persona_id, role_group)\n",
     '    assume = PersonaSetupStep(step="assume", status="unknown", sql=None)\n',
     (f"{T}::test_wi_m3_21_assume_ok_from_the_jobs_check",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
