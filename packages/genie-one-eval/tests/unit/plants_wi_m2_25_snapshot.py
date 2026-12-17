"""F-054 snapshot lookup (2026-11-04-qa-ai-engineer-f054-snapshot-order-by.md): planted
faults, run by path (see plantkit). The first plant is the code as it was."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "tests/unit/test_wi_m2_25_context_snapshot.py::"
S = "src/genie_one_eval/versions/snapshot.py"
CALL = "        filter_string=filter_string,\n        output_format=\"list\",\n"
SORT = "    return _latest(mine)\n"

PLANTS = [
    Plant("the old order_by (creation_timestamp), on both searches", S, CALL,
          "        filter_string=filter_string,\n"
          "        order_by=[{\"field_name\": \"creation_timestamp\", \"ascending\": False}],\n"
          "        output_format=\"list\",\n",
          "-k test_wi_m2_25_the_lookup_sends_no_order_by_and_finds_the_scopes_model"),
    Plant("an order_by dev accepts (creation_time): the lookup leans on the server again", S, CALL,
          "        filter_string=filter_string,\n"
          "        order_by=[{\"field_name\": \"creation_time\", \"ascending\": False}],\n"
          "        output_format=\"list\",\n",
          "-k test_wi_m2_25_the_lookup_sends_no_order_by_and_finds_the_scopes_model"),
    Plant("the old order_by on the fallback only", S,
          "        found = _search(experiment_id, None)\n",
          "        found = list(mlflow.search_logged_models(experiment_ids=[experiment_id], output_format=\"list\",\n"
          "                     order_by=[{\"field_name\": \"creation_timestamp\", \"ascending\": False}]) or [])\n",
          "-k test_wi_m2_25_the_lookup_sends_no_order_by_and_finds_the_scopes_model"),
    Plant("a result cap (max_results): MLflow's loop stops before the newest model's page", S, CALL,
          "        filter_string=filter_string,\n        max_results=5,\n        output_format=\"list\",\n",
          "-k test_wi_m2_25_the_real_pagination_loop_finds_the_newest_on_a_later_page"),
    Plant("the server's order trusted (first model is the latest)", S, SORT,
          "    return mine[0] if mine else None\n",
          "-k test_wi_m2_25_the_latest_is_chosen_in_code_whatever_order_the_server_gives"),
    Plant("a tie read as the first of the two", S,
          "    return top[0] if len(top) == 1 else None\n", "    return top[0]\n",
          "-k test_wi_m2_25_an_unclear_latest_makes_a_new_snapshot"),
    Plant("a missing timestamp read as the oldest (the old `or 0`)", S,
          "    stamps = [m.creation_timestamp for m in models]\n"
          "    if any(not isinstance(t, int) or isinstance(t, bool) for t in stamps):\n        return None\n",
          "    stamps = [m.creation_timestamp or 0 for m in models]\n"
          "    for m in models:\n        m.creation_timestamp = m.creation_timestamp or 0\n",
          "-k test_wi_m2_25_an_unclear_latest_makes_a_new_snapshot"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
