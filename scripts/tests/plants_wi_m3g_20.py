"""Planted faults in the generated-benchmark guard, run by path with the package's plantkit:

    PYTHONDONTWRITEBYTECODE=1 uv run --frozen --extra dev python scripts/tests/plants_wi_m3g_20.py [--scratch DIR]

Each plant reopens one hole the batch 3 review, its P1 re-review r1 or the M3-G
ledger/guard review r1 (P2-1 to P2-3) closed, and the named
input case must fail on its own assertion. Paths are relative to the copy's packages/genie-one-eval, as plantkit's are."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "packages" / "genie-one-eval" / "tests" / "unit"))

from plantkit import Plant, run

G = "../../scripts/guards/no_generated_benchmarks.py"
T = "../../scripts/tests/test_wi_m3g_20_no_generated_benchmarks.py::"
CASE = T + "test_wi_m3g_20_each_plant_fails_naming_its_file"

PLANTS = [
    # An item inside a CSV cell, or under its uc column name
    Plant("a uc JSON column isn't an item key", G, 'ITEM_COLUMNS = ITEM_KEYS | {f"{k}json" for k in ITEM_KEYS}',
          "ITEM_COLUMNS = ITEM_KEYS", CASE + "[csv-json-column]"),
    Plant("a string's document unread", G, "        inner = _embedded(node)\n", "        inner = None\n",
          CASE + "[csv-dict-cell-json]"),
    Plant("a dict cell's repr unread", G, "        return ast.literal_eval(text.strip())", "        return None",
          CASE + "[csv-dict-cell-repr]"),
    Plant("a json column allowed unchecked", G,
          "    out += [f\"item key {k!r} is not in package/benchmark.yaml\" for n, k in keys.items()\n"
          "            if _is_item_key(n) and n not in ITEM_KEYS]\n", "", CASE + "[json-column-allowed]"),
    # Data the guard can't read
    Plant("a spreadsheet read as nothing", G, '".xlsx", ".xlsm", ".xls", ".xlsb", ".ods",', "", CASE + "[xlsx]"),
    Plant("a pickle read as nothing", G, ' ".pkl", ".pickle",', "", CASE + "[pickle]"),
    # Orient="split", a BOM, a notebook. Retired (review B item 4, E1 AC-20.1): the split table and the BOM
    # are the item-table rule's shapes now, so their mutants change no verdict. A split table (names and rows apart)
    # is refused by _tabled, the item-table rule (AC-20.1), on and off the allowed roots: test_wi_m3g_20_mr_ben_03
    # (the "split" dump shape) and test_wi_m3g_20_ac_20_1_seeded_adversarial_table_layouts_are_refused
    # (columns-apart, on the warehouse root). A BOM is a format character that _norm_key drops before the match,
    # so the header still reads as its item key: the seeded zero-width spelling and the zero-width-column plant.
    Plant("a notebook unread", G, '".ipynb": "json", ', "", CASE + "[notebook-output]"),
    # P1 re-review r1: P2-A, P2-B, P3-B, P3-C (its crash fixes fail loud without the fix, so they have no plant)
    Plant("an unparseable cell's item key unread", G,
          "    found = ITEM_KEY_TEXT.search(text)\n    return {found.group(2) or found.group(4): UNREAD} if found else None",
          "    return None", CASE + "[csv-dict-cell-unreadable]"),
    Plant("an unread item allowed unchecked", G, "    if any(v is UNREAD for v in item.values()):\n"
          "        return [\"an item key's value can't be read, so it can't be checked and it's refused\"]\n",
          "", CASE + "[unreadable-allowed]"),
    Plant("a notebook's line list unread", G, "        if len(node) > 1 and all(isinstance(v, str) for v in node):",
          "        if False:", CASE + "[notebook-lines]"),
    Plant("a JSON string of JSON unread", G,
          "        if isinstance(inner, (dict, list)) or (isinstance(inner, str) and inner != node):",
          "        if isinstance(inner, (dict, list)):", CASE + "[json-string-of-json]"),
    Plant("a table-qualified header isn't an item key", G,
          '    return _norm_key(str(key).rsplit(".", 1)[-1]) in ITEM_COLUMNS', "    return _norm_key(key) in ITEM_COLUMNS",
          CASE + "[csv-qualified-header]"),
    Plant("a joblib dump read as nothing", G, ' ".joblib", ".h5", ".hdf5", ".npy", ".npz"})', "})", CASE + "[joblib]"),
    # the lead's scope decision: a benchmark run's traces
    Plant("an assessment named after an item key isn't an item", G,
          "    if isinstance(name, str) and _is_item_key(name):\n        return {name: _assessment_value(node)}",
          "    if False:\n        return {name: _assessment_value(node)}", CASE + "[traces-json]"),
    Plant("an assessment's serialized value unread", G,
          "                try:\n                    return json.loads(serialized[\"value\"])",
          "                try:\n                    return {}", CASE + "[traces-allowed-not-demo]"),
    Plant("an assessment's object repr unread", G, r"""|\bname\s*=\s*(['"])({_ITEM_KEY})\3""", "",
          CASE + "[traces-csv-repr]"),
    # the ledger/guard review r1, P1-1: "columns plus rows" (G-BEN-05). Retired (review B item 4, E1 AC-20.1):
    # the item-table rule (_tabled, AC-20.1) refuses these shapes whether or not the named readers see them, so
    # "columns plus rows", a top-mapping-only read and a display schema's names change no verdict. Covered by
    # test_wi_m3g_20_mr_ben_03 (the "columns-rows" and "statement-reply" dump shapes),
    # test_wi_m3g_20_ac_20_1_seeded_adversarial_table_layouts_are_refused (every GRID_LAYOUTS layout, on both
    # roots), and the statement-reply and display-output cases of the guard's test table.
    # the ledger/guard review r1: P2-1 (CSV), P2-2 (suffixes, markup, non-text), P3-2
    Plant("only the suffix's delimiter read", G, "    for candidate in dict.fromkeys((delimiter, *CSV_DELIMITERS)):",
          "    for candidate in (delimiter,):", CASE + "[csv-semicolon]"),
    Plant("a title line hides the header", G,
          '            for row in csv.reader(io.StringIO(body, newline=""), delimiter=candidate):',
          '            for row in list(csv.reader(io.StringIO(body, newline=""), delimiter=candidate))[:1]:',
          CASE + "[csv-title-line]"),
    Plant("Excel's sep= line read as a row", G, '    if hint := re.fullmatch(r"sep=(.)\\r?", first):',
          "    if hint := None:", CASE + "[csv-sep-line]"),
    Plant("a row's extra cells dropped", G, "        raise RaggedRow\n", "        pass\n", CASE + "[csv-extra-cells]"),
    Plant("a backup copy read by its backup suffix", G,
          '    while read and (read[-1] in BACKUP_SUFFIXES or read[-1] in ("", ".")):\n        read.pop()\n', "",
          CASE + "[backup-bak]"),
    Plant("an editor's ~ copy read by its suffix", G, '    read = [s.rstrip("~") for s in suffixes]',
          "    read = list(suffixes)", CASE + "[backup-tilde]"),
    Plant("markup unread", G, "        found = MARKUP_ITEM_KEY.search(text)\n", "        found = None\n", CASE + "[xml]"),
    Plant("a markup header cell isn't an item key", G, r"|<t[hd]\b[^>]*>\s*({_COLUMN_KEY})\s*</t[hd]>", "",
          CASE + "[html]"),
    Plant("an lz4 archive read as nothing", G, '".7z", ".rar", ".lz4", ', "", CASE + "[lz4]"),
    Plant("data that isn't text read as nothing", G,
          '    not_text = (kind is None and data is not None and (suffixes or [""])[-1] not in BINARY_OK\n'
          "                and not _is_text(data))", "    not_text = False", CASE + "[not-text]"),
    Plant("the export folder matched by case", G, "    if EXPORT_FOLDER in (p.lower() for p in parts[:-1]):",
          "    if EXPORT_FOLDER in parts[:-1]:", CASE + "[generated-case]"),
    Plant("the working tree read, not the staged blob", G, "        yield path, out[end + 1:end + 1 + size]",
          "        yield path, (root / path).read_bytes()",
          T + "test_wi_m3g_20_the_staged_blob_is_read_not_the_working_tree"),
    # the ledger/guard review r1, P2-3: the base rules
    Plant("a root matched as a prefix", G, "else part == declared", "else part.startswith(declared)",
          CASE + "[prefix-spoof]"),
    Plant("a root matched anywhere in the path", G,
          "    return any(len(parts) > len(root) and all(_component_matches(p, d) for p, d in zip(parts, root))\n"
          "               for root in ALLOWED_ROOTS)",
          "    return any(len(parts) > len(root) + i and all(_component_matches(p, d) for p, d in zip(parts[i:], root))\n"
          "               for root in ALLOWED_ROOTS for i in range(len(parts)))", CASE + "[nested-root]"),
    Plant("any catalog's ref allowed", G, "    return len(name) == 3 and name[:2] == DEMO", "    return len(name) == 3",
          CASE + "[non-demo-ref]"),
    Plant("a route's SQL may read any schema", G, "            if name[:2] != DEMO:", "            if False:",
          CASE + "[sql-other-schema]"),
    Plant("the export folder allowed", G,
          '        problems.append(f"{path}: generated-folder: under the generate job\'s export folder {EXPORT_FOLDER}/")',
          "        pass", CASE + "[generated]"),
    Plant("a dataset's path allowed", G,
          '    if any(DATASET_NAME.fullmatch(p.lower()) for part in parts for p in part.split(".")):',
          "    if False:", CASE + "[dataset-dir]"),
    Plant("a dataset's name in a string allowed", G, "for name in dotted_names(n) if _is_dataset(name)})",
          "for name in dotted_names(n) if False})", CASE + "[dataset-string]"),
    Plant("a CSV header isn't an item", G, "        items.insert(0, dict.fromkeys(header))", "        pass",
          CASE + "[csv-header]"),
    Plant("an unparseable file passes", G, '            problems.append(f"{path}: unparseable: {type(exc).__name__}")',
          "            pass", CASE + "[bad-json]"),
    Plant("a stale exception unreported", G,
          '        problems.append(f"{path}: stale-exception: listed in UNPARSEABLE_OK but it parses")', "        pass",
          CASE + "[stale-exception]"),
    # F-096 AC-20.1 (ledger/guard review r1, P1-1 again): a table's columns and rows in any layout
    Plant("a table's rows and names unrelated", G, "    tabled = kind not in (\"csv\", \"tsv\") and _tabled(nodes, documents)",
          "    tabled = False", CASE + "[header-first-rows]"),
    Plant("a header row's item column unread", G,
          "        if any(isinstance(v, str) and _is_item_key(v) for v in n):",
          "        if False:", CASE + "[sheets-values]"),
    Plant("a descriptor's name unread", G,
          "        if all(isinstance(d, dict) for d in n) and any(\n                isinstance(v, str) and _is_item_key(v) for d in n for v in d.values()):",
          "        if False:", CASE + "[descriptor-label]"),
    Plant("a table's widths not compared", G, "    if not (isinstance(n, list) and n and len(n) in widths):",
          "    if not (isinstance(n, list) and n):", CASE + "[example-rows-of-another-width]"),
    Plant("JSON Lines rows not read", G, "    if len(documents) > 1:\n", "    if False:\n",
          CASE + "[jsonl-header-then-rows]"),
    Plant("a zero-width character not dropped", G, 'if unicodedata.category(ch) != "Cf")', "if True)",
          CASE + "[zero-width-column]"),
    Plant("a full-width column not folded", G, 'unicodedata.normalize("NFKC", str(key))', "str(key)",
          CASE + "[full-width-column]"),
    Plant("a table on an allowed root not refused", G,
          '    if tabled:\n        reasons.append("a table of item columns can\'t be checked, so it\'s refused")',
          "    if False:\n        pass", CASE + "[header-first-allowed]"),
    Plant("a table off the roots counted as nothing", G,
          "            count = len(items) + (1 if tabled and not items else 0)",
          "            count = len(items)", CASE + "[sheets-values]"),
    Plant("the seeded table layouts read by name only", G,
          "    tabled = kind not in (\"csv\", \"tsv\") and _tabled(nodes, documents)",
          "    tabled = kind not in (\"csv\", \"tsv\") and False",
          T + "test_wi_m3g_20_ac_20_1_seeded_adversarial_table_layouts_are_refused"),
    # The CI run can't drop the guard's own test
    Plant("test.sh deselects the guard", "../../scripts/test.sh", '    tests/contract/g1e scripts/tests --durations=30 "$@"',
          '    tests/contract/g1e scripts/tests --deselect scripts/tests --durations=30 "$@"',
          T + "test_wi_m3g_20_the_guard_runs_in_the_fixture_hygiene_lints_ci_job"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS, extra=("scripts", ".github"), root_on_path=True))
