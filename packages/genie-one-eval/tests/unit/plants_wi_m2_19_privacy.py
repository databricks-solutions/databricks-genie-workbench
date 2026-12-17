"""F-048 review r1 P1 (owner reads through the real SDK transport): planted faults, run by path (see
plantkit). The lead's three: the old tree list fails the certifying test; a handler added late gets
nothing; an unrelated library's record still shows."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

T = "-k test_wi_m2_19_owner_reads_leak_nothing_through_any_logger_or_stream"
DIAG = "src/genie_one_eval/diagnostics.py"
TREES = 'TREES = ("mlflow", "databricks", "requests", "urllib3", "openai", "httpx", "httpcore")'

PLANTS = [
    Plant("the old tree list (no transport): urllib3's request line reaches the handlers", DIAG, TREES,
          'TREES = ("mlflow", "databricks")', T),
    Plant("urllib3 alone left out (requests kept)", DIAG, TREES, 'TREES = ("mlflow", "databricks", "requests", "openai", "httpx", "httpcore")', T),
    Plant("http.client's print path left open: its send: line reaches stdout", DIAG,
          "        http.client.print = http_client_print\n", "", T),
    Plant("withheld at the root's handlers, not the source: a handler added late gets the raw record", DIAG,
          "        for lg in _tree_loggers():\n            if FILTER not in lg.filters:\n                lg.addFilter(FILTER)\n"
          "        if _installed[\"factory\"] is not None:\n            return\n"
          "        previous = logging.getLogRecordFactory()\n",
          "        for h in logging.getLogger().handlers:\n            h.addFilter(FILTER)\n"
          "        if _installed[\"factory\"] is not None:\n            return\n"
          "        previous = logging.getLogRecordFactory()\n        _installed[\"factory\"] = previous\n"
          "        return\n", T),
    Plant("an unrelated library's record withheld too (every name in the trees)", DIAG,
          'return isinstance(name, str) and any(name == tree or name.startswith(tree + ".") for tree in TREES)',
          "return isinstance(name, str)", T),
    Plant("the withheld record keeps its args", DIAG, "    record.args = ()\n", "", T),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
