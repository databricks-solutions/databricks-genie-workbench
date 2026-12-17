"""genie_one_eval.rules: planted faults, run by path (see plantkit). One plant per way `Known`/`Unknown` or the
allow-list helper could let an unknown or an unforeseen state through."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run

K = "src/genie_one_eval/rules/known.py"
C = "src/genie_one_eval/rules/certify.py"
TK = "tests/unit/test_rules_known.py::test_rules_known_"
TC = "tests/unit/test_rules_certify.py::test_rules_certify_"

PLANTS = [
    Plant("a count tests true", K, "    def __bool__(self) -> bool:\n        return _refuse()\n",
          "    def __bool__(self) -> bool:\n        return True\n",
          TK + "neither_adds_compares_formats_nor_tests_true"),
    Plant("a count formats as its repr", K, "    def __format__(self, spec: str) -> str:\n        return _refuse()\n",
          "    def __format__(self, spec: str) -> str:\n        return repr(self)\n",
          TK + "neither_adds_compares_formats_nor_tests_true"),
    Plant("a count is unequal to a number", K, "        if not isinstance(other, _Count):\n            _refuse()\n",
          "        if not isinstance(other, _Count):\n            return False\n",
          TK + "neither_adds_compares_formats_nor_tests_true"),
    Plant("count_of reads a bool or a whole float", K, "    if type(value) is int and 0 <= value <= SAFE_INTEGER:",
          "    if isinstance(value, (int, float)) and 0 <= value <= SAFE_INTEGER:",
          TK + "count_of_reads_only_a_non_negative_safe_integer"),
    Plant("count_of past the safe integer", K, "    if type(value) is int and 0 <= value <= SAFE_INTEGER:",
          "    if type(value) is int and 0 <= value:", TK + "count_of_reads_only_a_non_negative_safe_integer"),
    Plant("total sums the known parts", K,
          "    return unknown if unknown is not None else Known(sum(p.value for p in parts))",
          "    return Known(sum(p.value for p in parts if isinstance(p, Known)))",
          TK + "total_is_unknown_when_any_part_is"),
    Plant("an empty total is 0", K, '        raise ValueError("total of no parts: say whether that is Known(0) or Unknown")',
          "        return Known(0)", TK + "total_is_unknown_when_any_part_is"),
    Plant("an Unknown shown as 0", K, "        case Unknown():\n            return unknown\n",
          '        case Unknown():\n            return "0"\n', TK + "the_frontend_fixture_is_the_rules_output"),
    Plant("every passes nothing checked", C, "        return PASS if seen else not_evaluable(NOTHING_CHECKED)",
          "        return PASS", TC + "every_needs_one_state_and_every_state_accepted"),
    Plant("a state matched by value across types", C, "    if type(a) is not type(b):\n",
          "    if type(a) is not type(b) and a != b:\n",
          TC + "compares_by_type_as_well_as_value"),
    Plant("an allow-list of no states", C,
          "        if not isinstance(self.states, tuple) or not self.states:\n",
          "        if not isinstance(self.states, tuple):\n", TC + "has_no_default_and_no_way_to_widen"),
    Plant("a verdict tests true", C,
          '    def __bool__(self) -> bool:\n        raise TypeError("a Verdict is read by .passed or .outcome, not by its truth")\n',
          "    def __bool__(self) -> bool:\n        return self.passed\n",
          TC + "a_verdict_is_read_by_its_outcome_not_its_truth"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("frontend/src/lib",)))
