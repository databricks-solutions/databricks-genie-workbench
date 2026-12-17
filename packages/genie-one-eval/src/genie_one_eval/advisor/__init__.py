"""Task 6A.2: Portable Genie One Eval Advisor definition & managed-volume knowledge bundle."""

from genie_one_eval.advisor.definition import (
    ADVISOR_DEFINITION_VERSION,
    build_advisor_definition,
    definition_hash,
    detect_definition_drift,
    validate_advisor_definition,
)
from genie_one_eval.advisor.knowledge import (
    APPROVED_GUIDE_SECTIONS,
    build_knowledge_bundle,
    resolve_compatible_guidance,
    validate_knowledge_volume,
)
