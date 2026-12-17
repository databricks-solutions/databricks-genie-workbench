"""Task 6A.2: Unit tests for canonical managed-volume knowledge bundle & whole-volume validator."""

from __future__ import annotations

from pathlib import Path

from genie_one_eval.advisor.knowledge import (
    APPROVED_GUIDE_SECTIONS,
    MANIFEST_FILENAME,
    build_knowledge_bundle,
    resolve_compatible_guidance,
    validate_knowledge_volume,
)
from genie_one_eval.rules.published_results import POLICY_VERSION

REPO_ROOT = Path(__file__).resolve().parents[4]
GUIDE_DIR = REPO_ROOT / "docs" / "docs" / "platform" / "genie-one-eval" / "guide"


def test_builds_deterministic_bundle_from_canonical_guide_with_zero_site_markup() -> None:
    files1, manifest1 = build_knowledge_bundle(GUIDE_DIR, source_revision="rev-2026-12-14", bundle_revision="guide-v1")
    files2, manifest2 = build_knowledge_bundle(GUIDE_DIR, source_revision="rev-2026-12-14", bundle_revision="guide-v1")

    assert files1 == files2
    assert manifest1 == manifest2
    assert len(manifest1["sections"]) == len(APPROVED_GUIDE_SECTIONS)
    assert manifest1["supported_policy_versions"] == [POLICY_VERSION]
    assert all(s["supported_policy_versions"] == [POLICY_VERSION] for s in manifest1["sections"])

    ok, errors = validate_knowledge_volume(files1, manifest1)
    assert ok is True, errors

    for fname, raw in files1.items():
        if fname == MANIFEST_FILENAME:
            continue
        text = raw.decode("utf-8")
        assert ":::" not in text
        assert "{#" not in text
        assert "---\nsidebar_" not in text


def test_whole_volume_validator_rejects_extra_reports_traces_heldout_and_tampered_files() -> None:
    files, manifest = build_knowledge_bundle(GUIDE_DIR, source_revision="rev-1", bundle_revision="guide-v1")

    # Stray run report
    with_report = dict(files, **{"report.md": b"# Run report\n"})
    ok, errors = validate_knowledge_volume(with_report, manifest)
    assert ok is False
    assert any("forbidden_file:report.md" in e or "undeclared_volume_file:report.md" in e for e in errors)

    # Benchmark YAML upload
    with_upload = dict(files, **{"benchmark_upload.yaml": b"questions: []\n"})
    ok, errors = validate_knowledge_volume(with_upload, manifest)
    assert ok is False
    assert any("benchmark_upload.yaml" in e for e in errors)

    # Held-out answers or trace dump
    with_holdout = dict(files, **{"holdout_answers.txt": b"secret\n"})
    ok, errors = validate_knowledge_volume(with_holdout, manifest)
    assert ok is False
    assert any("holdout_answers.txt" in e for e in errors)

    # Nested subfolder file
    with_nested = dict(files, **{"subdir/private.md": b"note\n"})
    ok, errors = validate_knowledge_volume(with_nested, manifest)
    assert ok is False
    assert any("nested_path_forbidden" in e for e in errors)

    # Tampered section content -> SHA-256 mismatch
    tampered = dict(files)
    tampered["01-principles.md"] = tampered["01-principles.md"] + b"\nExtra leaked email: user@example.com\n"
    ok, errors = validate_knowledge_volume(tampered, manifest)
    assert ok is False
    assert "section_hash_mismatch:01-principles.md" in errors
    assert "leak_detected:01-principles.md:email" in errors

    # Missing file -> rejected
    missing = dict(files)
    del missing["02-interpreting-checks.md"]
    ok, errors = validate_knowledge_volume(missing, manifest)
    assert ok is False
    assert "missing_section_file:02-interpreting-checks.md" in errors


def test_resolve_compatible_guidance_refuses_stale_policy_and_denied_volume() -> None:
    _, manifest = build_knowledge_bundle(GUIDE_DIR, source_revision="rev-1", bundle_revision="guide-v1")

    # Compatible policy + volume access -> available
    ok_res = resolve_compatible_guidance(manifest, run_policy_version=POLICY_VERSION, viewer_has_volume_access=True)
    assert ok_res["available"] is True
    assert set(ok_res["sections"]) == {s.section_id for s in APPROVED_GUIDE_SECTIONS}
    assert ok_res["sections"]["verdict-rules"]["bundle_revision"] == "guide-v1"

    # Policy versions are exact strings, not semver aliases.
    for version in ("0.9.0", "1.0.0"):
        old_res = resolve_compatible_guidance(manifest, run_policy_version=version, viewer_has_volume_access=True)
        assert old_res["available"] is False
        assert old_res["reason"] == "policy_version_incompatible"
        assert old_res["sections"] == {}

    # Denied volume -> unavailable
    denied = resolve_compatible_guidance(manifest, run_policy_version=POLICY_VERSION, viewer_has_volume_access=False)
    assert denied["available"] is False
    assert denied["reason"] == "volume_access_denied"
    assert denied["sections"] == {}
