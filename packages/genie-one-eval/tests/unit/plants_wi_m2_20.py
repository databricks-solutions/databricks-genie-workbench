"""WI-M2-20 integration, W-11: planted faults, run by path (see plantkit). qa's (a), (c)
and (d) are among the tests these break; (b) is plants_wi_m2_20_draft.py's."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_20_recommend.py::"
R = "src/genie_one_eval/recommend/__init__.py"
P = "src/genie_one_eval/pipeline.py"
DRAFT_GATE = ("        gate_reason = firewall.gate(text, corpus, lever=artifact.lever, owner_role=d.owner_role,\n"
              "                                    identifiers=identifiers, current_text=artifact.current_text)\n")

N1 = "tests/unit/test_wi_m2_20_recommend_n1.py::"
PAGE = "src/genie_one_eval/recommend/levers/page.py"
INV = "src/genie_one_eval/recommend/levers/invariants.py"

PLANTS = [
    # A Page or domain draft keeps the template's structure
    Plant("N1: the draft replaces the whole artifact (round 2's behaviour)", R,
          "    return (final if status == DRAFTED else artifact.content), DraftOutcome(",
          "    return (text if status == DRAFTED else artifact.content), DraftOutcome(",
          "-k test_wi_m2_20_n1_every_path_keeps_the_actions_structure"),
    Plant("N1: any non-empty text is a valid Page or domain draft (round 2's check)", PAGE,
          "    return valid_prose(text)\n", "    return isinstance(text, str) and bool(text.strip())\n",
          "-k test_wi_m2_20_n1_reviewer_probe_ships_the_template"),
    Plant("N1: the final text's invariants not checked", R,
          "        if final is None or levers.shortfall(artifact, final, members, ctx) is not None:\n",
          "        if final is None:\n",
          "-k test_wi_m2_20_n1_a_filled_artifact_short_of_its_invariants_ships_the_template"),
    Plant("N1: synonyms checked from the first member only", INV,
          "    for d in members:\n        q = ctx.questions.get(d.question_id)\n        for t in",
          "    for d in members[:1]:\n        q = ctx.questions.get(d.question_id)\n        for t in",
          "-k test_wi_m2_20_n1_shortfall_names_each_missing_part"),
    Plant("N1: expected sources not checked", INV,
          "        return None if _expected_sources(members, ctx) <= cells else \"expected_source\"\n",
          "        return None\n", "-k test_wi_m2_20_n1_shortfall_names_each_missing_part"),
    Plant("N1: the tag value not checked", INV,
          "        row = [name, selected[\"tag_key\"], selected[\"tag_value\"] or NO_VALUE]\n        if row not in _rows(lines):\n",
          "        row = [name, selected[\"tag_key\"], selected[\"tag_value\"] or NO_VALUE]\n        if row[:2] not in [r[:2] for r in _rows(lines)]:\n",
          N1 + "test_wi_m2_20_n1_a_changed_part_is_a_shortfall[tag_value]"),
    Plant("N1: an unknown action passes", INV, '    return "unknown_action"\n', "    return None\n",
          "-k test_wi_m2_20_n1_an_action_with_no_invariants_is_a_shortfall"),

    Plant("a draft shipped without the gate (qa's c)", R, DRAFT_GATE, "        gate_reason = None\n",
          "-k test_wi_m2_20_qa_plant_c_a_corpus_value_drafted_ships_the_template"),
    Plant("a draft shipped without validating it for its lever (a DROP TABLE draft ships)", R,
          "    if reason == DRAFTED and not levers.validate(artifact.lever, text, current_text=artifact.current_text, target=target):\n",
          "    if False:\n", "-k test_wi_m2_20_a_draft_that_isnt_valid_for_its_lever_ships_the_template"),
    Plant("the template not gated first (the floor skipped)", R,
          "    reason = firewall.gate(artifact.content, corpus, lever=artifact.lever, owner_role=role,\n"
          "                           identifiers=artifact.identifiers, current_text=artifact.current_text,\n"
          "                           current_spans=artifact.current_spans)\n",
          "    reason = None\n",
          T + "test_wi_m2_20_a_template_the_gate_refuses_drops_the_recommendation_and_drafts_nothing"),
    Plant("R1: no routing check before building (misrouted benchmark content is built)", R,
          "    if benchmark_lever is not None and \\\n", "    if False and \\\n",
          "-k test_wi_m2_20_r1_misrouted_benchmark_content_is_refused_before_it_is_built"),
    Plant("R1 layer 2: evidence not gated for a non-benchmark owner (the reference SQL ships)", R,
          "    if not firewall.benchmark_owner_passes(artifact.lever, role):\n", "    if False:\n",
          T + "test_wi_m2_20_r1_the_reference_sql_gates_evidence_too"),
    Plant("R9: the diagnosis's owner role emitted, not the lever's", R,
          "    role = LEVER_OWNER_ROLE.get(artifact.lever, first.owner_role)\n", "    role = first.owner_role\n",
          "-k test_wi_m2_20_r9_the_selected_lever_decides_the_owner_role"),
    Plant("R7: the comment diff not built from the final text", R,
          "    items += [EvidenceItem(kind=kind, ref=ref, detail=detail)\n              for kind, ref, detail in levers.final_items(artifact, content, target=target)]\n",
          "", T + "test_wi_m2_20_r7_the_comment_diff_is_the_final_texts"),
    # Not planted here, by design: recommend's own `except Exception` around draft_text and its
    # DRAFTED_LEVERS check are second layers. scorers.ai.draft_text already turns any drafter
    # exception into drafter_error, and build_draft_brief refuses benchmark-owner levers and question
    # refs (NotDrafted); both are planted in plants_wi_m2_20_draft.py, so removing recommend's copy
    # alone fails nothing.
    Plant("no endpoint labelled as a lever that isn't drafted", R,
          '        return artifact.content, DraftOutcome(status=TEMPLATE, reason="no_llm_endpoint", prompt=None)\n',
          '        return artifact.content, DraftOutcome(status=TEMPLATE, reason="not_drafted_lever", prompt=None)\n',
          T + "test_wi_m2_20_no_llm_endpoint_ships_the_template_with_no_attempt"),
    Plant("a corpus that can't be built: a narrower one rebuilt instead", R,
          "    if isinstance(corpus, CorpusUnavailable):  # fail closed: no text of the run is shown clean (AC-30)\n",
          "    if isinstance(corpus, CorpusUnavailable):\n        corpus = build_corpus(questions, observations, references)\n"
          "    if False:\n",
          "-k test_wi_m2_20_a_corpus_that_cant_be_built_refuses_every_text"),
    Plant("a tracing failure changes the record (escapes)", R,
          "        except Exception:  # noqa: BLE001 -- a tracing failure never changes the recommendation (AC-35)\n"
          "            pass\n", "        except ZeroDivisionError:\n            pass\n",
          T + "test_wi_m2_20_a_tracing_failure_never_changes_the_recommendation"),
    Plant("a passing draft not used (the template always ships)", R,
          "    return (final if status == DRAFTED else artifact.content), DraftOutcome(",
          "    return artifact.content, DraftOutcome(",
          T + "test_wi_m2_20_a_passing_draft_ships_drafted_with_its_prompt"),
    Plant("grade doesn't hand recommend the drafter", P, "drafter=s.drafter,", "drafter=None,",
          T + "test_wi_m2_20_grade_hands_recommend_the_levers_drafter_and_trace"),
    Plant("the drafter built with no llm_endpoint", P, "    if with_ai:\n        from genie_one_eval.scorers.ai import LlmDrafter\n",
          "    if True:\n        from genie_one_eval.scorers.ai import LlmDrafter\n",
          T + "test_wi_m2_20_services_build_the_drafter_only_with_an_llm_endpoint_and_the_domain_reader_always"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
