"""scripts/run_plants.py finds every plant module and never writes inside the repository. No plant runs here."""

from pathlib import Path

from scripts import run_plants

REPO = Path(__file__).resolve().parents[2]


def test_every_plant_module_in_the_tree_is_found_and_the_shared_runner_is_not():
    found = {path.relative_to(REPO).as_posix() for _, path, _ in run_plants.modules([])}
    tracked = {p.relative_to(REPO).as_posix() for pattern in (f[1] for f in run_plants.FAMILIES)
               for p in REPO.glob(pattern)}
    assert found == tracked - {"backend/tests/plants_wi_m2_35.py"}
    assert {family for family, _, _ in run_plants.modules([])} == {f[0] for f in run_plants.FAMILIES}


def test_a_filter_keeps_only_the_matching_modules():
    chosen = run_plants.modules(["plants_chat_runtime"])
    assert chosen and all("plants_chat_runtime" in path.name for _, path, _ in chosen)


def test_the_out_folder_must_be_new_and_outside_the_repository(tmp_path):
    assert run_plants.main([str(REPO / "scratch-plants")]) == 2
    assert not (REPO / "scratch-plants").exists()
    assert run_plants.main([str(tmp_path / "out"), "no-module-has-this-name"]) == 2
