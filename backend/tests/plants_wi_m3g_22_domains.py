""" (api 1.51) planted faults in the Domains probe's count, one at a time, in a throwaway copy.

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m3g_22_domains.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status), each target run on its own
with JUnit XML, and a target caught only when it fails on an assertion.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

G = "backend/services/genie_one_eval_grants.py"
M = "backend/models.py"
T = "backend/tests/test_wi_m3g_22_domains_readable.py"
CONTROL = (T, "backend/tests/test_wi_m2_35_grants.py", "backend/tests/test_wi_m2_28_genie_one_eval_m2_contracts.py")

PLANTS = [
    ("a refusal counted as granted", G,
     "            return Recorded(MISSING)\n        domains = page.get",
     "            return Recorded(OK, domains=0)\n        domains = page.get",
     (f"{T}::test_wi_m3g_22_a_refusal_is_missing_with_no_count",)),
    ("a POST, not a GET", G, 'do("GET", "/api/2.0/domains"', 'do("POST", "/api/2.0/domains"',
     (f"{T}::test_wi_m3g_22_the_probe_counts_every_page_with_get_only",)),
    ("only the first page counted", G,
     '        token = page.get("next_page_token")\n        if token is None or token == "":',
     '        token = None\n        if token is None or token == "":',
     (f"{T}::test_wi_m3g_22_the_probe_counts_every_page_with_get_only",)),
    ("an empty token read as a next page", G, 'if token is None or token == "":', "if token is None:",
     (f"{T}::test_wi_m3g_22_a_200_listing_none_is_granted_with_no_domain_readable",)),
    ("domains that aren't a list counted", G,
     "if not isinstance(domains, list) or not all", "if False or not all",
     (f"{T}::test_wi_m3g_22_a_page_off_the_shape_or_a_repeated_token_is_not_checked[not_a_list]",)),
    ("an entry that isn't a domain counted", G,
     " or not all(isinstance(d, dict) for d in domains):", ":",
     (f"{T}::test_wi_m3g_22_a_page_off_the_shape_or_a_repeated_token_is_not_checked[not_a_domain]",)),
    ("a token that isn't text followed", G,
     "if not isinstance(token, str) or token in seen:", "if token in seen:",
     (f"{T}::test_wi_m3g_22_a_page_off_the_shape_or_a_repeated_token_is_not_checked[token_not_text]",)),
    ("a repeated token followed to the cap", G,
     "if not isinstance(token, str) or token in seen:", "if not isinstance(token, str):",
     (f"{T}::test_wi_m3g_22_a_page_off_the_shape_or_a_repeated_token_is_not_checked[token_repeated]",)),
    ("the cap moved", G, "DOMAIN_PAGES_MAX = 20", "DOMAIN_PAGES_MAX = 21",
     (f"{T}::test_wi_m3g_22_more_pages_than_the_cap_is_not_checked",)),
    ("past the cap counted as granted", G,
     '    raise Undecided(f"more than {DOMAIN_PAGES_MAX} Domains pages")',
     "    return Recorded(OK, domains=count)",
     (f"{T}::test_wi_m3g_22_more_pages_than_the_cap_is_not_checked",)),
    ("the count never reaches the row", G,
     "            domains_readable=result.domains if result.status == OK else None,\n", "",
     (f"{T}::test_wi_m3g_22_the_probe_counts_every_page_with_get_only",
      f"{T}::test_wi_m3g_22_a_200_listing_none_is_granted_with_no_domain_readable")),
    ("every probe's record carries a count", G, "    domains: int | None = None", "    domains: int | None = 0",
     (f"{T}::test_wi_m3g_22_no_other_row_carries_a_count_and_none_names_a_domain",)),
    ("the model drops the count", M,
     "domains_readable: int | None = Field(default=None, ge=0)",
     "domains_readable: int | None = Field(default=None, ge=0, exclude=True)",
     (f"{T}::test_wi_m3g_22_the_probe_counts_every_page_with_get_only",)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
