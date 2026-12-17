"""Task 6A.2: Deterministic managed-volume knowledge bundle builder & whole-volume validator.

Extracts approved canonical sections directly from `docs/docs/platform/genie-one-eval/guide/`
(zero second hand-maintained copy!), strips Docusaurus/MDX site markup, produces a versioned
Markdown collection plus `manifest.json`, and validates the **WHOLE** volume before attachment:
- Rejects any unexpected file, benchmark upload, run report (`report.md`), raw answer, private
  note, trace file, or held-out test.
- Rejects emails, workspace URLs/hosts, and tokens (A-37 leak scan).
- Enforces policy-version compatibility so the latest guide NEVER revises an old run's decision.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from genie_one_eval.rules.publication_proofs import unique_fields
from genie_one_eval.rules.published_results import POLICY_VERSION

MANIFEST_FILENAME = "manifest.json"
BUNDLE_SCHEMA_VERSION = 1

_FRONTMATTER_RE = re.compile(r"^---\n.*?\n---\n+", re.DOTALL)
_HEADING_ANCHOR_RE = re.compile(r"\s*\{#[A-Za-z0-9_-]+\}\s*$")
_ADMONITION_RE = re.compile(r"^:::[a-zA-Z0-9_-]*(?:\s+.*)?$", re.MULTILINE)
_MDX_IMPORT_RE = re.compile(r"^(?:import|export)\s+.*$", re.MULTILINE)
_RELATIVE_DOC_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")

# Reuse A-37 leak rules + forbidden content markers for whole-volume validation
_LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("email", re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")),
    ("url", re.compile(r"(?i)\b(?:https?|wss?)://")),
    ("host", re.compile(r"(?i)\b[\w-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricks\.com)\b")),
    ("token", re.compile(r"\b(?:dapi|dkea|dose|doa)[0-9a-f]{16,}\b|\beyJ[\w-]{10,}\.[\w-]{10,}")),
)

_FORBIDDEN_FILE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)report\.md$"),
    re.compile(r"(?i)\.(?:ya?ml|csv|parquet|jsonl?)$"),  # except manifest.json handled explicitly
    re.compile(r"(?i)(?:trace|raw|holdout|held_out|benchmark_upload|private|notes|answer_dump)"),
)


@dataclass(frozen=True)
class GuideSectionSpec:
    section_id: str
    topic: str
    source_doc: str
    heading: str
    filename: str
    citation_label: str
    supported_policy_versions: tuple[str, ...] = (POLICY_VERSION,)


APPROVED_GUIDE_SECTIONS: tuple[GuideSectionSpec, ...] = (
    GuideSectionSpec(
        section_id="overview-principles",
        topic="principles",
        source_doc="overview.md",
        heading="## Principles",
        filename="01-principles.md",
        citation_label="Guide: Core principles",
    ),
    GuideSectionSpec(
        section_id="checks-overview",
        topic="interpreting_checks",
        source_doc="how-figures-are-judged.md",
        heading="## The checks",
        filename="02-interpreting-checks.md",
        citation_label="Guide: How checks work",
    ),
    GuideSectionSpec(
        section_id="verdict-rules",
        topic="verdicts_and_citations",
        source_doc="how-figures-are-judged.md",
        heading="## How a question's verdict is decided",
        filename="03-verdicts-and-citations.md",
        citation_label="Guide: How verdicts and citations are decided",
    ),
    GuideSectionSpec(
        section_id="ground-truth-corrections",
        topic="ground_truth_review",
        source_doc="how-figures-are-judged.md",
        heading="### What a correction changes",
        filename="04-reviewing-ground-truth.md",
        citation_label="Guide: Reviewing and editing ground truth",
    ),
    GuideSectionSpec(
        section_id="cause-to-fix",
        topic="supported_remedies",
        source_doc="how-figures-are-judged.md",
        heading="## From a cause to a fix",
        filename="05-supported-remedies.md",
        citation_label="Guide: Supported remedies",
    ),
    GuideSectionSpec(
        section_id="retest-verdicts",
        topic="retests",
        source_doc="how-figures-are-judged.md",
        heading="## How a fix's verdict is decided",
        filename="06-understanding-retests.md",
        citation_label="Guide: Understanding retests",
    ),
    GuideSectionSpec(
        section_id="journeys-read-results",
        topic="reading_results",
        source_doc="journeys.md",
        heading="## 5. Read the results",
        filename="07-reading-results.md",
        citation_label="Guide: Reading run results",
    ),
)


def _strip_site_markup(text: str) -> str:
    """Remove Docusaurus/MDX frontmatter, admonitions, anchor attrs, and relative site URLs."""
    cleaned = _FRONTMATTER_RE.sub("", text)
    cleaned = _MDX_IMPORT_RE.sub("", cleaned)
    cleaned = _ADMONITION_RE.sub("", cleaned)
    lines = [_HEADING_ANCHOR_RE.sub("", line) for line in cleaned.splitlines()]
    cleaned = "\n".join(lines)
    # Replace markdown links with plain visible labels so no raw URLs or relative .md paths leak
    cleaned = _RELATIVE_DOC_LINK_RE.sub(r"\1", cleaned)
    # Normalize trailing whitespace and collapse 3+ blank lines
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip() + "\n"
    return cleaned


def _extract_section(markdown_text: str, heading: str) -> str:
    """Extract a canonical heading section up to the next heading of equal or higher level."""
    text = _FRONTMATTER_RE.sub("", markdown_text)
    target_level = len(heading) - len(heading.lstrip("#"))
    target_title = _HEADING_ANCHOR_RE.sub("", heading[target_level:].strip()).strip()

    lines = text.splitlines()
    start: int | None = None
    end: int = len(lines)

    for idx, raw in enumerate(lines):
        m = re.match(r"^(#{1,6})\s+(.*)$", raw)
        if not m:
            continue
        lvl = len(m.group(1))
        title = _HEADING_ANCHOR_RE.sub("", m.group(2)).strip()
        if start is None:
            if lvl == target_level and title == target_title:
                start = idx
        else:
            if lvl <= target_level:
                end = idx
                break

    if start is None:
        raise ValueError(f"canonical_section_missing:{heading}")

    return _strip_site_markup("\n".join(lines[start:end]))


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_knowledge_bundle(
    guide_dir: Path,
    *,
    source_revision: str,
    bundle_revision: str = "guide-v1",
) -> tuple[dict[str, bytes], dict[str, Any]]:
    """Build deterministic versioned Markdown files + `manifest.json` from canonical guide docs."""
    if not source_revision or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", source_revision):
        raise ValueError("invalid_source_revision")
    if not bundle_revision or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", bundle_revision):
        raise ValueError("invalid_bundle_revision")

    doc_cache: dict[str, str] = {}
    files: dict[str, bytes] = {}
    manifest_sections: list[dict[str, Any]] = []
    all_policies: set[str] = set()

    for spec in APPROVED_GUIDE_SECTIONS:
        if spec.source_doc not in doc_cache:
            path = guide_dir / spec.source_doc
            if not path.is_file():
                raise FileNotFoundError(f"canonical_guide_missing:{spec.source_doc}")
            doc_cache[spec.source_doc] = path.read_text(encoding="utf-8")

        body = _extract_section(doc_cache[spec.source_doc], spec.heading)
        header = (
            f"<!-- section_id: {spec.section_id} | bundle_revision: {bundle_revision} | "
            f"citation: {spec.citation_label} -->\n\n"
        )
        content_bytes = (header + body).encode("utf-8")
        digest = _sha256_bytes(content_bytes)
        files[spec.filename] = content_bytes
        all_policies.update(spec.supported_policy_versions)
        manifest_sections.append({
            "section_id": spec.section_id,
            "topic": spec.topic,
            "filename": spec.filename,
            "source_doc": spec.source_doc,
            "citation_label": spec.citation_label,
            "sha256": digest,
            "supported_policy_versions": list(spec.supported_policy_versions),
        })

    manifest_body = {
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "bundle_revision": bundle_revision,
        "source_revision": source_revision,
        "supported_policy_versions": sorted(all_policies),
        "sections": manifest_sections,
    }
    manifest_sha = _sha256_bytes(json.dumps(manifest_body, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    manifest = {**manifest_body, "manifest_sha256": manifest_sha}
    files[MANIFEST_FILENAME] = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")

    ok, errors = validate_knowledge_volume(files, manifest)
    if not ok:
        raise ValueError(f"knowledge_bundle_invalid:{','.join(errors)}")

    return files, manifest


def validate_knowledge_volume(
    volume_files: Mapping[str, bytes],
    expected_manifest: Mapping[str, Any] | None = None,
) -> tuple[bool, list[str]]:
    """Validate the **WHOLE** managed volume before attachment (never just a subfolder).

    Checks:
    - Exact set of files matches manifest (no stray uploads, reports, traces, raw answers, held-out files).
    - No subdirectory traversal or forbidden file types/names.
    - Manifest hash integrity and every section SHA-256 matches exact file bytes.
    - Every file passes A-37 leak scan (no emails, URLs, workspace hosts, tokens) and site-markup removal.
    """
    errors: list[str] = []
    if MANIFEST_FILENAME not in volume_files:
        return False, ["missing_manifest"]

    try:
        manifest = json.loads(volume_files[MANIFEST_FILENAME].decode("utf-8"), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        return False, ["corrupt_manifest"]

    if not isinstance(manifest, Mapping) or manifest.get("schema_version") != BUNDLE_SCHEMA_VERSION:
        return False, ["unsupported_manifest_schema"]

    recorded_hash = manifest.get("manifest_sha256")
    body_without_hash = {k: v for k, v in manifest.items() if k != "manifest_sha256"}
    computed_hash = _sha256_bytes(json.dumps(body_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    if recorded_hash != computed_hash:
        errors.append("manifest_hash_mismatch")

    if expected_manifest is not None and manifest.get("manifest_sha256") != expected_manifest.get("manifest_sha256"):
        errors.append("manifest_revision_mismatch")

    sections = manifest.get("sections")
    if not isinstance(sections, list) or not sections:
        return False, errors + ["empty_manifest_sections"]

    declared_filenames: set[str] = {MANIFEST_FILENAME}
    seen_section_ids: set[str] = set()
    for sec in sections:
        if not isinstance(sec, Mapping):
            errors.append("malformed_section_entry")
            continue
        fname = sec.get("filename")
        sid = sec.get("section_id")
        sha = sec.get("sha256")
        if not isinstance(fname, str) or not fname.endswith(".md") or "/" in fname or "\\" in fname:
            errors.append(f"invalid_section_filename:{fname}")
            continue
        if not isinstance(sid, str) or sid in seen_section_ids:
            errors.append(f"invalid_or_duplicate_section_id:{sid}")
            continue
        seen_section_ids.add(sid)
        declared_filenames.add(fname)
        if fname not in volume_files:
            errors.append(f"missing_section_file:{fname}")
            continue
        actual_bytes = volume_files[fname]
        if _sha256_bytes(actual_bytes) != sha:
            errors.append(f"section_hash_mismatch:{fname}")
        try:
            text = actual_bytes.decode("utf-8")
        except UnicodeDecodeError:
            errors.append(f"non_utf8_file:{fname}")
            continue
        for kind, pat in _LEAK_PATTERNS:
            if pat.search(text):
                errors.append(f"leak_detected:{fname}:{kind}")
        if ":::" in text or "{#" in text:
            errors.append(f"unstripped_site_markup:{fname}")

    # Whole-volume check: reject ANY undeclared file anywhere in the volume
    for path in sorted(volume_files.keys()):
        if "/" in path or "\\" in path:
            errors.append(f"nested_path_forbidden:{path}")
            continue
        if path != MANIFEST_FILENAME:
            for pat in _FORBIDDEN_FILE_PATTERNS:
                if pat.search(path):
                    errors.append(f"forbidden_file:{path}")
                    break
        if path not in declared_filenames:
            errors.append(f"undeclared_volume_file:{path}")

    return len(errors) == 0, errors


def resolve_compatible_guidance(
    manifest: Mapping[str, Any] | None,
    *,
    run_policy_version: str,
    viewer_has_volume_access: bool,
) -> dict[str, Any]:
    """Resolve guidance sections compatible with a historical run's policy version.

    The latest guide NEVER revises an old decision: if the manifest does not declare
    support for `run_policy_version` or the viewer lacks volume access, guidance is
    explicitly reported as unavailable.
    """
    if not viewer_has_volume_access:
        return {"available": False, "reason": "volume_access_denied", "sections": {}}
    if not isinstance(manifest, Mapping) or not isinstance(manifest.get("sections"), list):
        return {"available": False, "reason": "manifest_invalid", "sections": {}}

    supported = set(manifest.get("supported_policy_versions") or ())
    if run_policy_version not in supported:
        return {"available": False, "reason": "policy_version_incompatible", "sections": {}}

    sections_by_id: dict[str, dict[str, Any]] = {}
    for sec in manifest["sections"]:
        if not isinstance(sec, Mapping):
            continue
        sec_policies = set(sec.get("supported_policy_versions") or ())
        if run_policy_version in sec_policies:
            sections_by_id[str(sec["section_id"])] = {
                "section_id": str(sec["section_id"]),
                "topic": str(sec["topic"]),
                "citation_label": str(sec["citation_label"]),
                "filename": str(sec["filename"]),
                "bundle_revision": str(manifest.get("bundle_revision") or ""),
            }

    if not sections_by_id:
        return {"available": False, "reason": "policy_version_incompatible", "sections": {}}

    return {
        "available": True,
        "reason": None,
        "bundle_revision": str(manifest.get("bundle_revision") or ""),
        "manifest_sha256": str(manifest.get("manifest_sha256") or ""),
        "sections": sections_by_id,
    }
