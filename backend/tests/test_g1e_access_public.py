"""Chat request g (2026-12-02-chat-lead-g-eval-gate-public): the eval access gate is one public
module, ``backend.services.genie_one_eval_access``, and the Genie One Eval router uses it by
identity, so there is one gate and never a copy (Chat's router runs the same objects)."""

from __future__ import annotations

from pathlib import Path

from backend.routers import genie_one_eval as eval_router
from backend.services import genie_one_eval_access as access
from backend.services import genie_one_eval_diagnostics as diagnostics

BACKEND = Path(__file__).resolve().parents[1]


def test_the_router_and_the_public_module_are_the_same_objects():
    assert eval_router.require_eval_access is access.require_eval_access
    assert eval_router.AccessBeforeBodyRoute is access.AccessBeforeBodyRoute
    assert eval_router.contained is access.contained
    assert eval_router.require_persona_admin is access.require_persona_admin
    assert eval_router.router.route_class is access.AccessBeforeBodyRoute
    # The router's second dependency is the list cache's write fence, which only bumps a caller's generation.
    assert [d.dependency for d in eval_router.router.dependencies] == [access.require_eval_access,
                                                                       eval_router._write_fence]


def test_contained_is_the_diagnostics_definition_not_a_copy():
    assert access.contained is diagnostics.contained


def test_the_gate_is_defined_once_in_the_backend():
    definitions = set()
    for path in BACKEND.rglob("*.py"):
        if "tests" in path.parts:
            continue
        text = path.read_text()
        if "def require_eval_access(" in text or "class AccessBeforeBodyRoute(" in text:
            definitions.add(path.relative_to(BACKEND.parent).as_posix())
    assert definitions == {"backend/services/genie_one_eval_access.py"}


def test_the_router_keeps_no_private_copy_of_the_gate():
    text = (BACKEND / "routers" / "genie_one_eval.py").read_text()
    for name in ("_AccessBeforeBodyRoute", "def _is_admin", "def _caller_groups", "def require_eval_access",
                 "def require_persona_admin"):
        assert name not in text, name
