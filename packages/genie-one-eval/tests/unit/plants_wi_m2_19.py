"""WI-M2-19 owner lookup: planted faults, run by path (see plantkit)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_19_owners.py::"
O = "src/genie_one_eval/recommend/owners.py"
G = "src/genie_one_eval/tracing/gateway_join.py"
P = "src/genie_one_eval/pipeline.py"
W = "tests/unit/test_s004_wiring.py::"
J = "tests/unit/test_wi_m2_01_gateway_join.py::"

PLANTS = [
    Plant("a lookup error escapes and fails the run", O,
          "        except Exception:  # noqa: BLE001 -- no lookup error fails the run (AC-WI-M2-19.4)\n"
          '            log.warning("owner of a %s: %s", kind, LOOKUP_ERROR)\n'
          "            return fallback(LOOKUP_ERROR)\n", "",
          "-k test_wi_m2_19_any_lookup_error_is_the_platform_admin_and_never_raises"),
    Plant("a blank or non-text owner taken as an owner", O,
          "    return value.strip() if isinstance(value, str) and value.strip() else None\n",
          "    return value if value is not None else None\n",
          "-k test_wi_m2_19_a_table_with_no_owner_shown_falls_back"),
    Plant("a column looked up by its own name", O,
          '            return self._table(".".join(parts[:3]))\n', "            return self._table(ref)\n",
          "-k test_wi_m2_19_a_table_or_metric_view_is_owned_by_its_unity_catalog_owner"),
    Plant("an inherited CAN_MANAGE counted as an owner", O,
          "            if p.inherited is True:\n                continue\n", "",
          T + "test_wi_m2_19_an_agent_is_owned_by_its_direct_manage_holders"),
    Plant("an ACL entry with its inheritance unstated read as direct", O,
          "            if p.inherited is not False or not isinstance(principal, str) or not principal.strip():\n",
          "            if not isinstance(principal, str) or not principal.strip():\n",
          "-k test_wi_m2_19_an_acl_entry_not_in_the_listed_shape_makes_the_permissions_unreadable"),
    Plant("owners in the order the reader gave", O,
          '    return SEPARATOR.join(sorted(set(principals)))\n', '    return SEPARATOR.join(dict.fromkeys(principals))\n',
          "-k test_wi_m2_19_a_page_with_no_event_is_owned_by_its_domains_curators"),
    Plant("an unreadable audit recorded as a lookup error", O,
          "            except PermissionError:\n                unread = NO_AUDIT_ACCESS\n",
          "            except PermissionError:\n                unread = LOOKUP_ERROR\n",
          "-k test_wi_m2_19_a_page_with_no_author_and_no_domain_records_why"),
    Plant("unreadable agent permissions recorded as no owner", O,
          "            raise _NoOwner(AGENT_PERMISSIONS_UNREADABLE) from None\n",
          "            raise _NoOwner(NO_OWNER_VISIBLE) from None\n",
          "-k test_wi_m2_19_an_agent_whose_permissions_cant_be_read_falls_back"),
    Plant("the admin's recommendations looked up", O,
          "        if d.owner_role in NOT_LOOKED_UP:\n            return fallback(NO_OWNER_VISIBLE)\n", "",
          "-k test_wi_m2_19_the_admins_and_the_question_set_authors_recommendations_are_not_looked_up"),
    Plant("createPage left out of the author's events", G,
          'PAGE_AUTHOR_ACTIONS = ("createPage", "updatePage")\n', 'PAGE_AUTHOR_ACTIONS = ("updatePage",)\n',
          T + "test_wi_m2_19_page_author_reads_the_latest_create_or_update_with_the_response_page_id"),
    Plant("createPage's response page ID not matched", G,
          '    "get_json_object(response.result, \'$.page_id\'))) "\n', '    ")) "\n',
          T + "test_wi_m2_19_page_author_reads_the_latest_create_or_update_with_the_response_page_id"),
    Plant("a tie between two users taken as the first", G,
          "    if len(authors) != 1 or not isinstance(authors[0], str) or not authors[0].strip():\n",
          "    if not authors or not isinstance(authors[0], str) or not authors[0].strip():\n",
          "-k test_wi_m2_19_page_author_is_none_unless_one_user_is_on_the_latest_event"),
    Plant("grade doesn't pass the owners to recommend", P,
          "owner=owner, corpus=corpus, lever_context=levers,",
          "corpus=corpus, lever_context=levers,",
          "-k test_wi_m2_19_grade_stores_each_recommendations_owner"),
    Plant("the services never build the owners", P,
          "    services.owners = Owners(tables=SdkTableOwners(workspace_client), pages=services.system_tables,\n"
          "                             agents=SdkAgentManagers(workspace_client))\n", "",
          T + "test_wi_m2_19_services_read_owners_as_the_app_service_principal"),
    # pilot finding 3's leftovers: the prefetch is a speed-up only, and its failure is logged by count
    Plant("grade lets a prefetch error escape", P,
          "        try:\n            s.system_tables.prefetch_pages(page_ids)\n"
          "        except Exception:  # noqa: BLE001 -- a speed-up only: each Page lookup then reads its own\n"
          '            log.warning("grade: the Pages prefetch failed for %d Pages; each is read on its own", len(set(page_ids)))\n',
          "        s.system_tables.prefetch_pages(page_ids)\n",
          W + "test_wi_m2_08_a_prefetch_that_raises_anything_leaves_grade_to_per_page_lookups",
          expect=r"RuntimeError: secret detail"),
    Plant("grade's prefetch warning names the Pages", P,
          '"grade: the Pages prefetch failed for %d Pages; each is read on its own", len(set(page_ids)))',
          '"grade: the Pages prefetch failed for %d Pages (%s); each is read on its own", len(set(page_ids)), page_ids)',
          W + "test_wi_m2_08_a_prefetch_that_raises_anything_leaves_grade_to_per_page_lookups"),
    Plant("grade's prefetch warning carries the error", P,
          "each is read on its own\", len(set(page_ids)))",
          "each is read on its own\", len(set(page_ids)), exc_info=True)",
          W + "test_wi_m2_08_a_prefetch_that_raises_anything_leaves_grade_to_per_page_lookups"),
    Plant("a failed batched read falls back silently", G,
          '            log.warning("pages prefetch: the batched read failed for %d Pages; each lookup reads its own", len(ids))\n',
          "",
          J + "test_wi_m2_01_a_failed_prefetch_is_logged_with_the_page_count_only"),
    Plant("the batched read's warning names the Pages", G,
          '"pages prefetch: the batched read failed for %d Pages; each lookup reads its own", len(ids))',
          '"pages prefetch: the batched read failed for %d Pages (%s); each lookup reads its own", len(ids), ids)',
          J + "test_wi_m2_01_a_failed_prefetch_is_logged_with_the_page_count_only"),
    Plant("a fallback reason outside the contract", O,
          "    if reason not in FALLBACK_REASONS:\n        reason = LOOKUP_ERROR\n", "",
          T + "test_wi_m2_19_the_fallback_reasons_are_the_contracts"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
