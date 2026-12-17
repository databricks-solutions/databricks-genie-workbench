"""planted faults, one at a time, in a throwaway copy: AC-.3 (the dashboard candidates are the
evaluation identity's snapshot, never the caller's token listing) and (a refused Domains read is named
as unlisted, never shown as no domains).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_22_entities.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after, each target run on its own with JUnit XML, and a target
caught only when it fails on an assertion.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_scopes.py"
E = "backend/tests/test_wi_m3g_22_entities.py"
R = "backend/tests/test_wi_m3g_22_refused_domains.py"
L = "backend/tests/test_wi_m3g_22_domain_lens.py"
CONTROL = (E, R, L,"backend/tests/test_wi_m3g_22_domain_list.py", "backend/tests/test_wi_m3g_22_domains_readable.py")

PLANTS = [
    ("a dashboard listed with the caller's token", S,
     '    out["dashboard"] = [o.ref for o in _snapshot_dashboards(settings, None, 10 ** 6)]',
     '    out["dashboard"] = [o.ref for o in _user_assets(bounded_read_client(_user_client()), "dashboard", None, 10 ** 6)]',
     (f"{E}::test_wi_m3g_22_3_the_caller_token_list_is_not_a_dashboard_candidate",)),
    ("a refused Domains read named as no domains", S,
     "    except Exception as exc:  # noqa: BLE001 - one kind's failure never fails the list\n"
     "        logger.warning(\"Genie One Eval scopes: %s not listed (%s)\", \", \".join(group_kinds),\n"
     "                       error_class(exc))\n"
     "        return [], list(group_kinds)",
     "    except Exception as exc:  # noqa: BLE001 - one kind's failure never fails the list\n"
     "        logger.warning(\"Genie One Eval scopes: %s not listed (%s)\", \", \".join(group_kinds),\n"
     "                       error_class(exc))\n"
     "        return [], []",
     (f"{R}::test_wi_m3g_22_5_a_refused_domains_read_names_domain_as_unlisted_never_no_domains",)),
    # api 1.69, the By domain lens.
    ("an agent in a domain not marked a route", S,
     'o.model_copy(update={"route_only": True})', "o",
     (f"{L}::test_wi_m3g_22_7_under_a_domain_lists_its_sub_domains_members_routes_and_pages",)),
    ("a sub-domain's parent not named", S,
     "parent_ref=key_of.get(parent) if parent else None", "parent_ref=None",
     (f"{L}::test_wi_m3g_22_7_the_top_level_names_each_domains_source_and_parent",)),
    ("a failed agent tag read read as untagged", S,
     '    return any(r["tag_key"] == key for r in _entity_tag_rows(sp.workspace_entity_tag_assignments,\n'
     '                                                              entity_type, entity_id))',
     '    try:\n        rows = _entity_tag_rows(sp.workspace_entity_tag_assignments, entity_type, entity_id)\n'
     '    except Exception:\n        return False\n    return any(r["tag_key"] == key for r in rows)',
     (f"{L}::test_wi_m3g_22_3_a_failed_agent_tag_read_names_agents_unlisted_never_untagged",)),
    ("a dashboard the caller can't open listed", S,
     "        except Exception as exc:  # noqa: BLE001 - the caller can't open it: not shown to them\n"
     '            logger.info("Genie One Eval scopes: a tagged dashboard not opened (%s)", error_class(exc))\n'
     "            continue\n",
     "        except Exception:  # noqa: BLE001\n            pass\n",
     (f"{L}::test_wi_m3g_22_3_a_dashboard_is_listed_only_tagged_and_opened_with_the_callers_token",)),
    ("a catalog's tag not inherited", S,
     '        " OR EXISTS (SELECT 1 FROM system.information_schema.catalog_tags g WHERE g.tag_name = :tag"\n'
     '        " AND g.catalog_name = t.table_catalog))"',
     '        ")"',
     (f"{L}::test_wi_m3g_22_2_the_member_read_inherits_catalog_and_schema_tags_by_the_key",)),
    ("Pages from every scope's runs", S,
     '        if any(isinstance(d, dict) and d.get("tag_key") == key for d in domains):',
     "        if True:",
     (f"{L}::test_wi_m3g_22_4_pages_come_from_observations_of_the_domains_scopes_only",)),
    ("a Page not marked seen in runs", S,
     'ScopeAssetOption(kind="page", ref=ref, name=name, seen_in_runs=True)',
     'ScopeAssetOption(kind="page", ref=ref, name=name)',
     (f"{L}::test_wi_m3g_22_7_under_a_domain_lists_its_sub_domains_members_routes_and_pages",)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
