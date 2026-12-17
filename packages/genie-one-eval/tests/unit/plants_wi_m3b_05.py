"""WI-M3b-05's planted faults in the run map: run by path (see plantkit).

Each fails open: a domain guessed from tags (an unlisted tag key, or a definition saved while the Domains API was
unread), size counting repeats rather than questions, a question's path order lost, or the map step failing grade.
api 1.78: held_out from the record rather than the stored item, a certification mark guessed from unreadable tags or
read a second time, or a missing definition dropped.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

G = "tests/unit/test_wi_m3b_05_run_graph.py::"
GM = "tests/unit/test_wi_m3b_05_grade_map.py::"
MK = "tests/unit/test_wi_m3b_05_map_marks.py::"
GR = "src/genie_one_eval/map/graph.py"
PL = "src/genie_one_eval/pipeline.py"
SRC = "src/genie_one_eval/scorers/sources.py"
TS = "tests/unit/test_wi_m3g_12_tag_scope.py::"

PLANTS = [
    Plant("a domain guessed from a tag key the Domains API doesn't list", GR,
          "        return key if key in (listed or {}) else None\n",
          "        if key and listed is not None and key not in listed:\n"
          "            listed[key] = {\"name\": key, \"parent\": None}\n"
          "        return key if key in (listed or {}) else None\n",
          G + "test_wi_m3b_05_a_tag_key_the_domains_api_doesnt_list_is_never_a_domain"),
    Plant("a domain with no tag key is placed from a definition that can't name it", GR,
          "        if any(_text(d.get(\"tag_key\")) is None for d in listed):\n            return None\n",
          "",
          G + "test_wi_m3b_05_a_scope_whose_domains_cant_be_read_is_unreadable"),
    Plant("unreadable domains still group the assets", GR,
          "    members = domains.members if (listed is not None and domains is not None) else {}\n",
          "    listed = listed if listed is not None else {d['tag_key']: {'name': d['tag_key'], 'parent': None}"
          " for d in (domains.domains if domains else ()) if isinstance(d, dict) and d.get('tag_key')}\n"
          "    members = domains.members if (listed is not None and domains is not None) else {}\n",
          G + "test_wi_m3b_05_a_listing_off_its_shape_is_unreadable_never_partly_grouped"),
    Plant("size counts repeats rather than questions", GR,
          "        touched.setdefault(node_id, set()).add(qid)\n",
          "        touched.setdefault(node_id, set()).add(f\"{qid}#{len(touched.get(node_id, ()))}\")\n",
          G + "test_wi_m3b_05_size_is_the_number_of_questions_that_touched_the_node"),
    Plant("path order lost: the ids sorted", GR,
          "        entry = {\"question_id\": question.id, \"path_ids\": _first_each(path_ids),\n",
          "        entry = {\"question_id\": question.id, \"path_ids\": sorted(_first_each(path_ids)),\n",
          G + "test_wi_m3b_05_each_questions_path_and_missing_ids_are_in_time_order"),
    Plant("path order lost: events read in list order, not by seq", GR,
          "            for event in sorted(o.path or [], key=lambda e: e.seq):\n",
          "            for event in o.path or []:\n",
          G + "test_wi_m3b_05_a_later_repeat_follows_the_first_in_the_path_and_the_seq_not_the_list_order_decides"),
    Plant("path order lost: repeats read in stored order", GR,
          "    return sorted(observations, key=lambda o: (o.turn or 0, o.repeat))\n",
          "    return list(observations)\n",
          G + "test_wi_m3b_05_a_later_repeat_follows_the_first_in_the_path_and_the_seq_not_the_list_order_decides"),
    Plant("a failing map step fails grade", PL,
          "    except Exception as exc:  # noqa: BLE001 -- the map never fails grade\n",
          "    except ImportError as exc:  # noqa: BLE001 -- the map never fails grade\n",
          GM + "test_wi_m3b_05_a_failing_map_step_never_fails_grade_and_is_recorded", expect=r"RuntimeError"),
    Plant("a failing map step recorded with its message", PL,
          "        _record_mlflow_errors(run_id, [f\"grade.map: {type(exc).__name__}\"], s)\n",
          "        _record_mlflow_errors(run_id, [f\"grade.map: {type(exc).__name__}: {exc}\"], s)\n",
          GM + "test_wi_m3b_05_a_failing_map_step_never_fails_grade_and_is_recorded"),
    # api 1.78: held_out, the certification marks and the missing-definition nodes.
    Plant("held_out taken from the record rather than the stored item", PL,
          "    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s, ctx.tags)\n",
          "    _map_the_run(run_id, [_question_from_row(r) for r in s.store.questions(run_id)] + [q for q in all_questions if q.turns], s, ctx.tags)\n",
          MK + "test_wi_m3b_05_grade_maps_held_out_from_the_questions_stored_item"),
    Plant("a mark guessed when the tags are unreadable", GR,
          "    status = asset_status(node_id.split(\":\", 1)[1], tags)\n",
          "    status = asset_status(node_id.split(\":\", 1)[1], tags).replace(\"unknown\", \"certified\")\n",
          MK + "test_wi_m3b_05_tags_that_cant_be_read_give_no_mark_never_a_guess"),
    Plant("a missing definition dropped", GR,
          "                if m.reason == MISSING_DEFINITION:\n",
          "                if False:\n",
          MK + "test_wi_m3b_05_a_missing_definition_is_a_node_under_its_asset_or_domain_in_its_questions_missing_ids"),
    Plant("the map's marks from a second tag read", PL,
          "    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s, ctx.tags)\n",
          "    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s,\n"
          "                 s.tags(certification_assets(run_observations)) if s.tags is not None else None)\n",
          MK + "test_wi_m3b_05_grade_marks_the_map_from_the_runs_one_certification_tag_read"),
    # The run's one tag read covers every asset on the map, cited and expected; the checks judge cited only.
    Plant("r2: the map's read back to cited assets only", PL,
          "    tags = s.tags(certification_assets(run_observations, map_names)) if s.tags is not None else None\n",
          "    tags = s.tags(certification_assets(run_observations)) if s.tags is not None else None\n",
          GM + "test_wi_r2_grade_reads_every_asset_the_map_shows_in_one_read_and_marks_an_expected_uncited_one"),
    Plant("r2: a path-only asset left unread", GR,
          "        refs += [e.ref for e in (o.path or []) if e.kind in PATH_ASSET_EVENTS and e.ref]\n",
          "        refs += []\n",
          MK + "test_wi_r2_a_path_only_asset_is_read_and_marked_and_the_read_set_is_the_maps_own"),
    Plant("r2: deprecated_cited judges an expected asset", SRC,
          "    return [deprecated_cited(o, ctx.tags, ctx.metadata) for o in sorted(observations, key=lambda o: o.repeat)]\n",
          "    from genie_one_eval.contracts.observation import Citation\n"
          "    expected = [s.ref for s in question.expected_sources if s.kind == UC_CITED]\n"
          "    return [deprecated_cited(o.model_copy(update={\"citations\": [*o.citations, *(Citation(\n"
          "        kind=UC_CITED, ref=r, label=r, url=\"\") for r in expected)]}), ctx.tags, ctx.metadata)\n"
          "        for o in sorted(observations, key=lambda o: o.repeat)]\n",
          TS + "test_wi_r2_an_expected_only_asset_is_read_in_the_same_one_read_and_never_judged"),
    Plant("r2: a second tag read for the map", PL,
          "    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s, ctx.tags)\n",
          "    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s,\n"
          "                 s.tags(certification_assets(run_observations, map_graph.data_asset_names([q for q, _ in graded], run_observations))) if s.tags is not None else None)\n",
          MK + "test_wi_m3b_05_grade_marks_the_map_from_the_runs_one_certification_tag_read"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
