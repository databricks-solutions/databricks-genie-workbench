# Slice 004 browser rows: E-02, E-03, E-04 (Report tab), E-10, E-11

These are runnable checks with the Playwright CLI for test-plan.md, "E2E on the dev app". They don't use
Playwright Test: the project has no `@playwright/test`. Every browser command goes through
`HARNESS_PROJECT=genie-one-eval <harness>/bin/pw.sh qa ...`, which runs headless in session `qa` from
`scratch/qa/`. Nothing in this folder holds a host, a token or a run id. These come from the environment
at run time.

Moved here from slice 004's scratch at slice end (qa-04 step 7). Every script takes the harness workspace
as `HARNESS` (the folder with `bin/pw.sh`) and writes only under
`<harness>/work/genie-one-eval/scratch/qa/e2e-browser/`, never into the repo. The E-01, SQL and E-12 checkers
are one folder up (`../e2e_sql.py`, `../test_dev_api_contract.py`, `../dryrun_e01.sh`, `../selftest_e12.py`,
`../check_source.py`). They can use `proxy.py` as their `G1E_DEV_BASE_URL`.

**Self-test before any live run:** `HARNESS=<harness> perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/selftest.sh`.

## Files

| File | What it does |
|---|---|
| `browser_run.sh <row>` | The runner, one row or `all`. It checks its inputs, starts `proxy.py` (live mode), drives the browser, takes snapshots and probes, runs `browser_check.py`, then in live mode runs `scan.py --real` and `redact.py` |
| `browser_check.py <row> <folder>` | Prints PASS, FAIL or BLOCKED per condition, from the snapshots (`<row>-<step>.yml`), the probes (`probe-*.json`: focus, `disabled`, `title`, tag names, clipboard) and its own API reads (`api-*.json`). Exit 1 on any FAIL |
| `proxy.py` | A 127.0.0.1 reverse proxy. It reads the token itself from `databricks auth token --profile <dev-profile>`, holds it in memory and adds `Authorization` on the way out. It logs `METHOD PATH STATUS` only. It keeps connections alive and retries once on a closed one. It refuses to start if `APP_URL` is unset or a token variable is set |
| `scan.py --real <folders>` | Searches every file (zip entries included) for the token: raw, base64 (standard and URL-safe, at all three alignments) and URL-encoded. It prints paths only. Exit 1 on a hit |
| `redact.py` | Live mode only. Writes `*/redacted/` copies with `{app_url}`, `{R1}`..`{R3}`, `{email}`, `{workspace_host}`, `{workspace_id}` and `{proxy}` substituted, and lists anything host-like that is left, for qa to read by hand before committing evidence |
| `mock_api.py`, `browser_dryrun.sh` | The dry run: the trunk's built frontend plus `/api/genie-one-eval/*` from the openapi 1.7 examples, with three runs (R2 is the same set and version as R1, R3 is a `must_never_break` set). `--report text\|null\|501` and `--recs empty\|example\|501` |
| `selftest.sh`, `fake_upstream.py`, `plant_token.py` | Plumbing self-test with a fake token (see "Dry run") |

## Live run (when platform's `deploy.md` exists and the lead dispatches qa-03)

First, qa runs the plan's "Before any check" step itself: `databricks apps get {app_name} --profile <dev-profile>`
must show `RUNNING`, and `../check_source.py` must find the deployed files equal to `{deployed_sha}`. The
runner doesn't do this. Then, from the qa worktree:

```
export HARNESS='<harness>' APP_URL='{app_url}' R1='{R1}' R2='{R2}' R3='{R3}'   # deploy.md and qa's runs; G1E_R1.. also accepted
perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh E-02
perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh E-03
perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh E-04
perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh E-10
perl -e 'alarm 600; exec @ARGV' bash tests/e2e/g1e/browser/browser_run.sh E-11
```

Run each command alone, in the foreground. `all` runs the five rows in one call, in about 4 minutes on
the mock. Optional inputs:
- `PROXY_PORT` (default 4190);
- `REPEATS` (default 2);
- `E02_QUESTION_ID`, the drawer's question. The default is the first row whose outcome is `fail`.

Order: run E-10 and E-11 after R1's `grade` repair has finished. R1 must be `succeeded` or `partial`,
otherwise Compare has no previous run. Run E-04 after R3 has finished.

Each call writes `scratch/qa/e2e-browser/browser-out/<stamp>/`. It contains `requests.log` (the proxy's lines; the
oracle's own reads are marked `oracle`), `scan.txt` and, per row, the snapshots, probes, `api-*.json`,
`cli.log`, `result.txt` and `redacted/`. The run passes only when no condition fails **and** the scan is
clean. A scan hit marks the run failed: treat its files as secret. The proxy also stops itself after 900 s.

## Rows: inputs and pass conditions

Copy is compared character for character with the plan's copy sources. On trunk a3fb77ab the frontend
and ux-spec are unchanged from the qa worktree.

| Row | Inputs | Steps | Conditions (ids as `browser_check.py` prints them) |
|---|---|---|---|
| E-02 | R1 | Opens R1 on Questions, then opens the drawer from the row's own button. Takes snapshots `E-02-questions`, `E-02-drawer` (also saved under the plan's name `F-051-drawer.yml`), `E-02-repeat2` and `E-02-closed`. Presses Tab (number of focusable elements + 2) times, then Shift+Tab from the first element, then Escape | `diagnosis`: the drawer text holds "Diagnosis:", the API's `category_label` and the layer · sublayer. `reason`: the API's `diagnosis.reason`, verbatim. `path-title`: `heading "Path, as observed"`. `toggles`: `group "Repeat"` has REPEATS buttons, which must also equal the API's repeats. `repeat-2`: the second toggle shows repeat 2's timeline. `focus-open`, `tab-trap` (every press stays inside `role=dialog`), `tab-wrap`, `shift-tab` (wraps to the last element). `escape`: the drawer is gone. `focus-return`: the active element is that row's `g1e-questions-open`. `banned-words`: no "reasoning" or "thought process", case-insensitive, in any snapshot or the page's `innerText` |
| E-03 | R1 | Opens the Recommendations tab. Snapshot `E-03-recs` | `empty-state`: "No recommendations. Every miss is either explained or not evaluable." exactly. "Recommendations aren't in this version yet." (501) is recorded and fails, because the recommendations route is built on the trunk. Cards are a FAIL, since dev has none until F-039 |
| E-04 (browser) | R3 | Opens R3's Report tab and waits for the previous-run lookup to settle. Snapshot `E-04-report` | `oracle`: from `GET /runs?limit=100&question_set_ref=<R3's set>`, qa's own J7 rule finds no earlier run. `compare-disabled`, and `compare-tooltip`: `title` is exactly "No earlier run of this question set". If the tab shows no report, `report-text` checks its text verbatim and the compare conditions are BLOCKED (see below) |
| E-10 | R1, R2 | Opens R2's Report tab. Snapshots `E-10-report` and `E-10-compare`. Clicks Copy, reads the clipboard, then clicks Download .md and saves the file. Then clicks Compare (Download is a menu since F-119: Download, then Markdown) | `rendered`: rendered Markdown, not a `<pre>`, with no element raw HTML would add. `report-heading`: the heading is the API report's, and no Markdown marker shows. `lead`: the lead's title comes first. `download-copy`: the downloaded bytes equal the clipboard bytes. `download-is-report`: both are the lead, then the API's report. `download-name`: `report-<R2[:8]>.md`. `oracle`: J7 picks R1. `compare-enabled`. `calls`: the request log shows `GET /runs?limit=100&question_set_ref=<R2's set>`, then `/runs/{R2}/compare?with={R1}`. `moved-only`, `delta-text`, `flipped-to_pass`, `flipped-to_fail`: these are checked against the API's own `/compare` answer. If there is no report text: `report-text` verbatim, and the rest BLOCKED |
| E-11 | R1 | Opens the run's Summary, then clicks the Questions tab, then opens the setup checklist on Setup and access (`?setup=1`). Snapshots `E-11-overview`, `E-11-questions` and `E-11-setup`. The probe reads text without the glossary ⓘ and its explanation | `summary`: FAIL when the run, scorecard or recommendations read fails. `headline`: the percentage and count are the run's headline; nothing evaluable shows no percentage. `headline-partial`, `headline-not-evaluable` and `headline-evaluable` (the scorecard's answer accuracy coverage). `measure-text`: source quality and fix confidence read as the scorecard, from qa's reading of the measure copy. `consistency`: the headline's. `ai-checks`: "uncalibrated". `not-measured`: the not-run measures, then from certified sources, judge agreement and safety. `cause-rows`: qa's rebuild from the recommendations (distinct questions per category, empty causes out, most first). `cause-counts` (never 0), `causes-wrong` (no "0 wrong"), `causes-unplaced` and `causes-wrong-count` (the answers it opens). The tiles and "Misses by layer" were replaced by these in WI-UX2-04. A checklist that doesn't render FAILs `copy-blocks`. `questions`: the rows are the API's question ids in order. `copy-blocks` (since F-119 the probe opens every group, then every Show SQL or Request access): for an admin, each missing grant (not `source: run`) has a `CopyableCodeBlock` behind Show SQL whose code equals `grant_sql` and whose button reads "Copy SQL for <privilege> on <object>"; for anyone else, no Show SQL, and Request access holds those grants' statements, one per line. `copy-block-copy`: the clipboard equals the code. With no missing grant, `copy-blocks` is BLOCKED |

## Dry run (2026-10-31, trunk a3fb77ab)

The frontend was built (`npm run build`) in the archive copy `s004v/e2`. It was made with
`extract.sh a3fb77ab e2` and the integration `node_modules` cloned with `cp -c -R`; nothing was installed.
The dry run used the real headless Chromium through `pw.sh qa`, with no proxy.

| Run | Command | Result |
|---|---|---|
| Clean, final | `browser_dryrun.sh <e2 dist> <openapi> text empty all` -> `browser-out/20261031T192518` | **All 37 conditions PASS**: E-02 13, E-03 2, E-04 3, E-10 12, E-11 7 |
| Dev-like data | `... null 501 all` -> `browser-out/20261031T190707` | E-03 `empty-state` FAIL on the 501 text (as designed). E-04 and E-10 `report-text` PASS on "The report is written when the run finishes". E-04 `compare-disabled` and E-10 `pre`, `download-copy`, `compare-enabled` and `compare-deltas` BLOCKED. E-02 and E-11 PASS |
| Planted build | Copy `s004v/e2p`, built with `vite build`. Plants: drawer title "Reasoning path"; Tab trap removed; tooltip "No earlier run of this set"; Copy writes `text.trim()`; Compare keeps zero deltas; 5 tiles -> `browser-out/20261031T191221` | Each plant fails its condition. E-02: `path-title`, `tab-trap`, `tab-wrap`, `shift-tab`, `banned-words`. E-04: `compare-tooltip`. E-10: `download-copy` (188 vs 184 bytes), `moved-only`, `delta-text`. E-11: `tiles` |
| Planted: no focus return | -> `browser-out/20261031T191657` | `focus-return` FAIL, `escape` PASS |
| Planted: Escape doesn't close | -> `browser-out/20261031T191854` | `escape` FAIL, `focus-return` FAIL |
| Plumbing | `selftest.sh` -> `selftest/20261031T193051` | 16 of 16 PASS. Runner, checker, proxy and scan each exit 2 with a clear message when APP_URL, R1 or a folder is missing, or a token variable is set. With a fake token, the fake upstream gives 401 without it. Through the proxy, the page, its fetch and a `page.request` all load (5 requests authorized), with tracing on, and the scan finds 0 hits in 184 files (the trace included). The fake token planted raw, inside a base64 blob at an odd offset, URL-encoded and in a zip: 4 hits in 4 files, exit 1 |
| Live start-up | `APP_URL=https://app.invalid ... browser_run.sh E-03` | The proxy read the real token and started. The preflight got 502 and the runner stopped with exit 2, leaving no proxy behind. `scan.py --real` over all output folders and `.playwright-cli`: 0 hits in 549 files |

What the mocks can't prove: that the dev app accepts the CLI's bearer token through the proxy (the
preflight checks this first), and the dev data itself: a miss with a diagnosis, missing grants and the
report state.

## What can't be checked on dev as written

1. **E-04 (browser) and most of E-10.** `ReportTab.tsx` renders the Download .md, Copy and Compare buttons
   only when `report` is a string. On dev, publish writes no `report.md` until F-041 (slice 006). So
   `/report` gives `report: null` for a finished run (`run_report` with `read_volume_text` returning
   None), and the tab shows "The report is written when the run finishes", with no Compare button.
   Proposal: on dev, record the verbatim text (`report-text`) and BLOCKED. Take AC-26.1-26.3 from the
   jsdom tests plus this real-browser dry run on the trunk build. Ask app-frontend and architect whether
   that is right. ux-spec's Report "Empty" state ("Compare disabled: No earlier run...") suggests that
   Compare should show without a report. The text "The report is written when the run finishes" is the
   Running state's, and here it shows on a finished run.
2. **E-03's 501 branch** can't pass: the recommendations route is built on the trunk, so a 501 on dev
   fails F-051. That is the plan's own rule.
3. **The plan's "Evidence" line** says E-02 to E-04 and E-10 "become `tests/e2e/g1e/` scripts (Playwright Test,
   ...)". The project has no `@playwright/test`, and the brief rules out adding it. Proposal: qa amends
   the line, and these CLI runners become the scripts to rerun (copied under `tests/e2e/g1e/browser/`
   if qa wants them in the repo).
4. **Run-dependent inputs.** E-02 needs a miss with a diagnosis in R1; if there is none, set
   `E02_QUESTION_ID`, or the row is BLOCKED. E-11's copy blocks need at least one missing grant, which is
   likely while F-044 isn't applied; if there is none, the row is BLOCKED. E-10's Compare needs R1
   `succeeded` or `partial` before it runs.
