"""The runbook page, checked against what it describes (qa).

One section per topic, and each instruction agrees with its source on the trunk:
the secret keys with `package/job_params.yaml`, the job and its phases with the root bundle, the
question-set path with the engine's own validator, the flag with the backend, the run statuses
and the 409 with `api/openapi.yaml`, the estimate and refresh with the view's constants.
Every setup-checklist grant (`info.x-grant-ids`, plus the Genie One API preview
row) links to its own row anchor in Permissions, every relative link and anchor resolves, and no
privilege SQL is copied. AC-WI-M2-16.3: no host, workspace ID, address or listed name.

Docusaurus throws on a broken link but only warns on a broken anchor, so the anchors are checked
here. `cd docs && npm run build` is run beside this test, not from it.
"""

from __future__ import annotations

import importlib.util
import os
import re
from pathlib import Path

import pytest
import yaml

from ._contracts import REPO_ROOT, load_contract, openapi_doc

DOCS = REPO_ROOT / "docs" / "docs" / "platform" / "genie-one-eval"
RUNBOOK = DOCS / "runbook.md"
PERMISSIONS = DOCS / "permissions.md"
INDEX = DOCS / "index.md"
HYGIENE = REPO_ROOT / "packages" / "genie-one-eval" / "tests" / "hygiene" / "test_fixture_hygiene.py"

# Not in info.x-grant-ids on api 1.7: the Genie One API preview row is a setup step,
# recorded by prepare in slice 005. Architect's slice-004 AC-02 names it with the rest.
EXTRA_GRANT_IDS = ("eval_identity.genie_one_api.preview",)

# The deploy settings and installer lines. Their source is F-044 revision 5.1, the human-gated
# change set (`.harness/requests/human/2026-10-30-platform-human-wi-m2-15.md` on slice-003/platform
# 003ec6da), which isn't on the trunk until a person applies it. qa checked each string against
# that file on 2026-10-31 (`.harness/sprints/004/qa/evidence/F-045.md`). Re-check on apply.
# The install settings a person sets (restated under ADR-118: the secret scope is retired). The runbook's setup
# section links the guide's reference, which holds the settings table.
REFERENCE = DOCS / "guide" / "reference.md"
F044_SETUP_STRINGS = (
    "GENIE_G1E_EXPERIMENT_FOLDER",
    "g1e_experiment_folder",
    "G1E_LLM_ENDPOINT",
)
RETIRED_SETUP_STRINGS = ("GENIE_G1E_EVAL_SECRET_SCOPE", "g1e_eval_secret_scope")

# AC-WI-M2-16.1's six topics, each with the heading that holds it (the first is the setup check, not the
# evaluation identity, which is removed).
TOPICS = {
    "checking the setup": r"check the setup",
    "placing a question set": r"place a question set",
    "starting a run": r"start a run",
    "reading the results and the fixes": r"read the results and the fixes",
    "re-running a failed task": r"re-run a failed task",
    "turning the feature off": r"turn the feature off",
}

_LINK = re.compile(r"\]\((\./[^)#\s]+\.md)(?:#([^)\s]+))?\)")
_HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*$", re.M)
_CUSTOM_ID = re.compile(r"\s*\{#([^}]+)\}\s*$")
_LINK_ID = re.compile(r"<Link\s+id=\"([^\"]+)\"")
_FENCE = re.compile(r"^```([A-Za-z]*)\s*$", re.M)
_PRIVILEGE_SQL = re.compile(r"\b(?:GRANT|REVOKE)\b[^\n`]*\bON\b[^\n`]*\b(?:TO|FROM)\b", re.I)


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _sections(text: str) -> dict[str, str]:
    """`## ` heading text (number stripped, lowercased) -> the body up to the next `## `."""
    out: dict[str, str] = {}
    parts = re.split(r"^## +(.+)$", text, flags=re.M)
    for heading, body in zip(parts[1::2], parts[2::2]):
        out[re.sub(r"^\d+\.\s*", "", heading).strip().lower()] = body
    return out


def _section(text: str, topic: str) -> str:
    pattern = TOPICS[topic]
    found = [body for heading, body in _sections(text).items() if re.fullmatch(pattern, heading)]
    assert len(found) == 1, f"runbook: expected one `## ` section for {topic!r} ({pattern}), found {len(found)}"
    return found[0]


def _slug(heading: str) -> str:
    """Docusaurus' default heading id (github-slugger): lowercase, punctuation dropped, spaces to -."""
    heading = re.sub(r"<[^>]+>", "", heading).replace("`", "")
    heading = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def anchors(text: str) -> set[str]:
    """Every anchor a page offers: heading slugs, `{#id}` heading ids, and `<Link id>` targets."""
    found = set(_LINK_ID.findall(text))
    in_fence = False
    for line in text.splitlines():
        if _FENCE.match(line):
            in_fence = not in_fence
            continue
        m = None if in_fence else _HEADING.match(line)
        if m:
            heading = m.group(2)
            custom = _CUSTOM_ID.search(heading)
            found.add(custom.group(1) if custom else _slug(heading))
    return found


def broken_links(text: str, here: Path) -> list[str]:
    problems = []
    for target, anchor in _LINK.findall(text):
        page = (here.parent / target).resolve()
        if not page.is_file():
            problems.append(f"{target}: no such page")
        elif anchor and anchor not in anchors(_text(page)):
            problems.append(f"{target}#{anchor}: no such anchor")
    return problems


def privilege_sql(text: str) -> list[str]:
    """Lines that state privilege SQL, and any `sql` code fence."""
    hits = [line.strip() for line in text.splitlines() if _PRIVILEGE_SQL.search(line)]
    hits += [f"```{lang} fence" for lang in _FENCE.findall(text) if lang.lower() == "sql"]
    return hits


def grant_ids() -> list[str]:
    return [row["id"] for row in openapi_doc()["info"]["x-grant-ids"]] + list(EXTRA_GRANT_IDS)


def _hygiene():
    spec = importlib.util.spec_from_file_location("g1e_fixture_hygiene", HYGIENE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --- AC-WI-M2-16.1: the topics, and each instruction against its source ------------------------

@pytest.mark.parametrize("topic", list(TOPICS))
def test_wi_m2_16_each_topic_has_its_own_section(topic):
    body = _section(_text(RUNBOOK), topic)
    assert len(body.split()) >= 40, f"runbook: the {topic!r} section has {len(body.split())} words"


def test_wi_m2_16_setup_names_no_secret_key_once_the_contract_retires_them():
    # job_params 1.7: eval_secret_keys is retired with generate's secret scope; no secret is set
    # up, so there is no key name for the runbook's setup to name. The runbook text itself is the lead's to update.
    assert "eval_secret_keys" not in load_contract("package/job_params.yaml")


def _settings() -> str:
    text = _text(REFERENCE)
    return text[text.index("## Settings"):text.index("## Jobs")]


def test_wi_m2_16_setup_links_the_settings_reference():
    body = _section(_text(RUNBOOK), "checking the setup") + _text(RUNBOOK).split("## 1.")[0]
    assert "./guide/reference.md#settings" in body, "runbook: the setup doesn't link the settings reference"


def test_wi_m2_16_setup_experiment_folder_follows_the_contract_pattern():
    body = _settings()
    pattern = load_contract("package/job_params.yaml")["schema"]["properties"]["experiment_folder"]["pattern"]
    row = next((line for line in body.splitlines() if "`GENIE_G1E_EXPERIMENT_FOLDER`" in line), None)
    assert row, "reference: no experiment folder row in the settings table"
    defaults = [d.replace("<app-sp-application-id>", "00000000-0000-0000-0000-000000000000")
                for d in re.findall(r"`(/[^`]+)`", row) if not d.startswith("/Shared")]
    assert defaults, f"reference: the experiment folder row states no default path: {row}"
    assert not re.match(pattern, "/Shared/genie-one-eval"), "job_params pattern no longer refuses /Shared"
    for path in defaults:
        assert re.match(pattern, path), f"reference default {path} fails job_params experiment_folder {pattern}"
    assert "never under `/shared`" in row.lower(), "reference doesn't say the folder is never under /Shared"


@pytest.mark.parametrize("name", F044_SETUP_STRINGS)
def test_wi_m2_16_setup_uses_the_f044_settings(name):
    assert name in _settings(), f"reference settings: {name!r} (F-044) not stated"


@pytest.mark.parametrize("name", RETIRED_SETUP_STRINGS)
def test_wi_m2_16_the_retired_secret_scope_is_only_listed_as_retired(name):
    body = _settings()
    retired = body[body.index("### Retired"):]
    assert name not in body[:body.index("### Retired")], f"reference: {name!r} is retired (ADR-118) but set"
    assert name in retired or name.lower() not in body.lower()


def test_wi_m2_16_job_and_phases_match_the_bundle():
    text = _text(RUNBOOK)
    job_name = load_contract("package/job_params.yaml")["job_name"]
    bundle = yaml.safe_load(_text(REPO_ROOT / "databricks.yml"))
    jobs = [job for job in bundle["resources"]["jobs"].values() if job.get("name") == job_name]
    assert len(jobs) == 1, f"databricks.yml: expected one job named {job_name}"
    phases = [task["task_key"] for task in jobs[0]["tasks"]]
    assert phases == ["prepare", "ask", "grade", "publish"], f"the bundle's task order changed: {phases}"
    assert " → ".join(f"`{p}`" for p in phases) in _section(text, "starting a run"), "runbook phases differ from the job's tasks"
    assert f"`{job_name}`" in _section(text, "turning the feature off"), f"runbook doesn't name the job `{job_name}`"
    repair = _section(text, "re-running a failed task")
    for phase in phases:
        assert f"`{phase}`" in repair, f"runbook repair section doesn't say what a repair of `{phase}` does"


def test_wi_m2_16_question_set_path_is_one_the_engine_accepts():
    from genie_one_eval.contracts.run import validate_question_set_ref
    from genie_one_eval.store.ddl import VOLUMES

    body = _section(_text(RUNBOOK), "placing a question set")
    paths = re.findall(r"`(/Volumes/[^`]+\.yaml)`", body)
    assert paths, "runbook: no question-set volume path given"
    for path in paths:
        concrete = path.replace("<catalog>", "main").replace("<name>", "finance-core")
        assert validate_question_set_ref(concrete, "main", "genie_one_eval") == concrete, f"the engine refuses {path}"
    assert "question_sets" in dict(VOLUMES), "the engine's DDL has no question_sets volume"


def test_wi_m2_16_question_set_rules_match_the_contract():
    body = _section(_text(RUNBOOK), "placing a question set")
    kinds = load_contract("package/question_set.yaml")["schema"]["properties"]["kind"]["enum"]
    for kind in kinds:
        assert f"`{kind}`" in body, f"runbook question sets: kind `{kind}` not named"
    example = re.search(r"`(questions\[\d+\]\.\w+: required)`", body)
    assert example, "runbook question sets: no field error example"
    assert "questions[0].id: required" in _text(REPO_ROOT / "contracts" / "package" / "question_set.yaml")


def test_wi_m2_16_flag_matches_the_backend():
    main = _text(REPO_ROOT / "backend" / "main.py")
    assert 'os.environ.get("GENIE_ONE_EVAL_ENABLED", "").strip().lower() != "true"' in main, "the backend's flag test changed"
    off = _section(_text(RUNBOOK), "turning the feature off")
    assert '`GENIE_ONE_EVAL_ENABLED: "false"`' in off and "404" in off, "runbook: the off switch or its 404 isn't stated"


def test_wi_m2_16_run_statuses_and_start_conflict_match_the_api():
    doc = openapi_doc()
    statuses = doc["components"]["schemas"]["RunSummary"]["properties"]["status"]["enum"]
    finished = [s for s in statuses if s not in ("queued", "running")]
    reading = _section(_text(RUNBOOK), "reading the results and the fixes")
    for status in finished:
        assert f"`{status}`" in reading, f"runbook: finished status `{status}` (RunSummary) not listed"
    assert "409" in doc["paths"]["/api/genie-one-eval/runs"]["post"]["responses"]
    assert "A `409` names the required grants" in _section(_text(RUNBOOK), "starting a run")


def test_wi_m2_16_estimate_and_refresh_match_the_view():
    lib = _text(REPO_ROOT / "frontend" / "src" / "lib" / "genie-one-eval.ts")
    rate = re.search(r"export const CALLS_PER_MINUTE = ([\d.]+)", lib).group(1)
    poll_ms = int(re.search(r"export const POLL_INTERVAL_MS = ([\d_]+)", lib).group(1).replace("_", ""))
    start = _section(_text(RUNBOOK), "starting a run")
    assert f"calls ÷ {rate} minutes" in start, f"runbook estimate differs from the view's CALLS_PER_MINUTE = {rate}"
    assert f"every {poll_ms // 1000} seconds" in start, f"runbook refresh differs from POLL_INTERVAL_MS = {poll_ms}"


# --- AC-WI-M2-16.2: grants link to their own Permissions row, never copied ---------------------

@pytest.mark.parametrize("grant_id", grant_ids())
def test_wi_m2_16_each_checklist_grant_links_to_its_permissions_row(grant_id):
    assert f"](./permissions.md#{grant_id})" in _text(RUNBOOK), f"runbook: no link to permissions.md#{grant_id}"
    rows = [line for line in _text(PERMISSIONS).splitlines() if f'<Link id="{grant_id}"' in line]
    assert len(rows) == 1 and rows[0].startswith("|"), f"permissions.md: {grant_id} needs exactly one table-row anchor, has {len(rows)}"


def test_wi_m2_16_every_relative_link_and_anchor_resolves():
    assert broken_links(_text(RUNBOOK), RUNBOOK) == []


def test_wi_m2_16_copies_no_privilege_sql():
    assert privilege_sql(_text(RUNBOOK)) == []


def test_wi_m2_16_index_links_the_runbook():
    assert "](./runbook.md)" in _text(INDEX), "index.md: no link to ./runbook.md"


# --- AC-WI-M2-16.3: nothing that identifies a workspace or a person ---------------------------

def test_wi_m2_16_names_no_host_address_or_workspace_id():
    problems = [p for p in _hygiene().lint(_text(RUNBOOK)) if not p.startswith("name:")]
    assert problems == []


def test_wi_m2_16_names_no_listed_person():
    hygiene = _hygiene()
    path = os.environ.get(hygiene.NAMES_ENV)
    if not path:
        pytest.skip(f"name check skipped: {hygiene.NAMES_ENV} is not set (the names file lives outside the repo)")
    names = hygiene._names_from(path)
    assert [p for p in hygiene.lint(_text(RUNBOOK), names) if p.startswith("name:")] == []


# --- the checkers themselves -----------------------------------------------------------------

def test_wi_m2_16_checkers_catch_their_own_plants():
    assert _slug("2. Who can do what") == "2-who-can-do-what"
    assert _slug("ADR-037: Clear the evaluation identity's Genie One history before each run") == (
        "adr-037-clear-the-evaluation-identitys-genie-one-history-before-each-run"
    )
    page = '## A heading {#custom}\n| x | <Link id="a.b.c" />y |\n```bash\n## not a heading\n```\n'
    assert anchors(page) == {"custom", "a.b.c"}
    assert privilege_sql("Each grant has its own row there, with who grants it.") == []
    assert privilege_sql("GRANT SELECT ON TABLE main.x.y TO `sp`;") != []
    assert privilege_sql("Run `GRANT BROWSE ON CATALOG c TO sp` once.") != []
    assert privilege_sql("```sql\nSELECT 1\n```\n") == ["```sql fence"]
    assert broken_links("[x](./permissions.md#no-such-row)", RUNBOOK) == ["./permissions.md#no-such-row: no such anchor"]
    assert broken_links("[x](./no-such-page.md)", RUNBOOK) == ["./no-such-page.md: no such page"]
