"""Every planted fault still applies: its old text is in its file exactly once, and its test still exists. The
runner reports a stale anchor as NOT APPLIED only when someone runs that plants file, so an edit to an anchored
line could leave a rule unguarded for weeks; this reads the anchors without running a plant."""

import importlib.util
import re
from pathlib import Path

import pytest

UNIT = Path(__file__).resolve().parent
PKG = UNIT.parents[1]
FILES = sorted(UNIT.glob("plants_*.py"))


def _plants(path: Path) -> list:
    spec = importlib.util.spec_from_file_location(f"_anchored_{path.stem}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    plant = module.Plant
    return [p for value in vars(module).values() if isinstance(value, list) for p in value if isinstance(p, plant)]


def test_plants_files_are_found():
    assert len(FILES) >= 40


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_every_plant_anchor_is_present_once(path):
    plants = _plants(path)
    assert plants, f"{path.name} defines no plants"
    stale = [(p.name, (PKG / p.path).read_text().count(p.old)) for p in plants if (PKG / p.path).read_text().count(p.old) != 1]
    assert stale == [], f"{path.name}: (plant, times its old text is found)"


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_every_plant_names_a_test_that_exists(path):
    missing = []
    for p in _plants(path):
        if p.test.startswith("-k "):
            continue
        file, _, node = p.test.partition("::")
        name = re.sub(r"\[.*\]$", "", node.split("::")[-1])
        source = PKG / file
        if not source.exists() or (name and not re.search(rf"^\s*def {re.escape(name)}\b", source.read_text(), re.M)):
            missing.append((p.name, p.test))
    assert missing == []
