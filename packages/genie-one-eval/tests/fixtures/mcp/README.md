# Recorded Genie One MCP exchanges (SPK-06)

Twenty calls recorded through Unity Gateway against demo data, scrubbed, linted,
and reviewed by a person before commit (ADR-019). One JSON file per call:

- `question`, `status`, `polls`, `secs`, and `exchanges`: every JSON-RPC call in
  order (`initialize`, `notifications/initialized`, `genie_ask`, each
  `genie_poll_response`, and `genie_get_query_result` per query item), with
  `at` (seconds from the start of the call), `http_status`, `content_type`,
  `ms`, and the parsed `response`.
- `fail-bogus-poll.json` polls a response that doesn't exist, and also holds a
  `tools/list` exchange. Its shape differs from the others:
  `fail-bogus-poll.json` has no `polls` key and carries `is_error: true`, its
  `status` is `bogus_poll`, its `question` is empty, and it has no `genie_ask`
  exchange (it polls made-up IDs directly). Code that reads the fixtures counts
  polls from `exchanges` and never assumes `polls` is present.

Placeholders: hosts are `https://workspace.example.com`, the workspace ID is
`1234567890123456`, 32-hex and UUID identifiers are stable fakes, users are
`eval-sp`, and personal or workspace-specific catalog and schema names are
replaced (for example `demo_catalog`).

Coverage: tables, metric views, Pages, Genie Agents, hand-offs whose MCP result
carries no SQL (q02, q03, q06, q12), answers with two queries (q13, q15, q22),
and an error. Re-record only on demo data; the recorder used is in the
design-phase spike tools.

## Scrubbing and the lint

Scrub every new or re-recorded fixture with the product scrubber,
`packages/genie-one-eval/tests/fixtures/scrub.py`, before a person reviews it:

```bash
uv run --frozen python packages/genie-one-eval/tests/fixtures/scrub.py \
  packages/genie-one-eval/tests/fixtures/mcp/*.json
```

It replaces hosts, workspace IDs, 32-hex and UUID identifiers, emails and user
names with the placeholders above; scrubbing a scrubbed file changes nothing
(`--check` reports without writing). Personal and workspace-specific names come
from a names file kept outside the repo, named by `--names` or the
`G1E_FIXTURE_NAMES_FILE` environment variable: one name per line, optionally
`name=replacement`. No name list is committed.

`packages/genie-one-eval/tests/hygiene/test_fixture_hygiene.py` then fails on
any other host, an email address, a 16-digit number other than the placeholder,
an identifier that isn't a fake, or a listed name. With
`G1E_FIXTURE_NAMES_FILE` unset, the name check is reported as skipped and the
other checks still run.
