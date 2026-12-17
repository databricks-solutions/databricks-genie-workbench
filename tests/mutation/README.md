# Planted faults (mutation checks)

A passing test only proves something if it can fail. The plant modules check that: each plant is one deliberate text
change to one source file, made in a throwaway copy of the tree, and it names the test that must then fail **on an
assertion**. A crash, an import error or a collection error doesn't count, because it would fail whatever the code
did. The unmodified copy runs the same tests before and after the plants, as the control, and the control must pass.

Plants never touch the working tree, and pytest and vitest don't collect them, so `scripts/check.sh` doesn't run them.
Run them when you change a check that a plant covers, or before a release.

## Run them

```bash
# Every plant module, each in its own folder under the out folder (which must be new, outside the repository).
uv run --frozen --extra dev python -I scripts/run_plants.py /tmp/plants-run

# Only the modules whose path contains a substring.
uv run --frozen --extra dev python -I scripts/run_plants.py /tmp/plants-run plants_chat_runtime plants-wi-m3-20
```

Each module writes its table to `<out>/<family>-<module>.log`. The summary lists any module that exited non-zero: a plant
its test didn't catch, a plant whose text is no longer in its file (retarget it), or a failed control. The frontend
family needs `frontend/node_modules` (`cd frontend && npm ci`).

## The families

| Family | Modules | Runner | One module by hand |
|---|---|---|---|
| Backend | `backend/tests/plants_*.py` | `backend/tests/plants_wi_m2_35.py` (`main(plants, control_targets)`) | `python -I backend/tests/plants_x.py <new-dir> [<python>]` |
| Genie One Eval package | `packages/genie-one-eval/tests/unit/plants_*.py` | `packages/genie-one-eval/tests/unit/plantkit.py` (`Plant`, `run`) | `python -I packages/genie-one-eval/tests/unit/plants_x.py [--scratch DIR] [--only NAME] [--part K/N]` |
| Scripts | `scripts/tests/plants_*.py` | the module's own | `python -I scripts/tests/plants_x.py [--scratch DIR]` |
| Pilot checkers | `tests/e2e/g1e/pilot/plants_*.py` | the module's own | `python -I tests/e2e/g1e/pilot/plants_x.py <new-dir>` |
| Frontend | `frontend/test-support/plants-*.mjs` | the module's own (vitest with a JSON report) | `node frontend/test-support/plants-x.mjs <empty-dir>` |

`tests/mutation/run_g1.py` is a separate runner for the engine's whole-tree guards (the MLflow allowlist, the route
guard and the layering rule). It plants each refused form in each module of an archive copy; its docstring gives the
three folders it needs.

`plantkit` itself is tested by `packages/genie-one-eval/tests/unit/test_s006_plantkit.py`.

## Add a plant

1. Pick the family of the code under test and add an entry to the closest module (or a new `plants_<area>.py`):
   a name that says what the plant breaks, the file, the exact text (it must occur once), the replacement, and the
   test or tests that must fail.
2. Run that module alone and check its row reads caught.
3. When a later change moves the planted text, the module reports it as not found. Retarget the plant to the new
   text; don't delete it unless the behaviour it guards was removed.
