"""UC logical SELECTs. Advisor inlines these; the contract freezes their SQL.

The measures view is the commit gate (even an empty run has overall measures).
The other views depend on it, not on the mere presence of a run pointer.
No DDL execution, table creation, or runtime dependency on the harness.
"""

from typing import get_args

from genie_one_eval.contracts.diagnosis import Category, OwnerRole
from genie_one_eval.contracts.recommendation import LEVERS
from genie_one_eval.rules.publication_proofs import CONTENT_FIELDS
from genie_one_eval.rules.published_results import POLICY_VERSION
from genie_one_eval.rules.review import IMPROVE_CODES, INVESTIGATE_CODES
from genie_one_eval.store.ddl import QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS

_HEX = "'^[0-9a-f]{64}$'"
_PROPOSAL = "recommendation_id:STRING,proposal_hash:STRING,content_hash:STRING,confidence:STRING,eligible:BOOLEAN"
_VERIFICATION = (
    "recommendation_id:STRING,proposal_hash:STRING,applied_at:STRING,before_run_id:STRING,"
    "before_publication_id:STRING,retest_run_id:STRING,retest_publication_id:STRING,verified_at:STRING,"
    "result:STRING,improved:INT,regressed:INT,changed:INT,p_value:DOUBLE,breaks_hash:STRING,detail_hash:STRING"
)
_HEADER = (
    "schema_version:INT,policy_version:STRING,publication_status:STRING,published_at:STRING,"
    "expected_question_rows:INT,expected_measure_rows:INT,input_digest:STRING,integrity_digest:STRING"
)
_FINDING = "direction:STRING,code:STRING,check_id:STRING,repeat:INT,turn:INT,answer_passed:BOOLEAN"


def _choices(items):
    return ", ".join(f"'{item}'" for item in sorted(items))


def disputed(alias):
    return (
        f"(COALESCE({alias}.no_proposal_reason, '') = 'disputed_reference' OR "
        f"SIZE(FILTER(FROM_JSON({alias}.findings_json, 'ARRAY<STRUCT<code:STRING>>'), "
        "x -> x.code IN ('review_expectation', 'clarify_question'))) > 0)"
    )


def _raw_pin(array, pos):
    # A permissive typed decode can turn an invalid p-value into a NULL.
    # Keep the keys and raw nullness alongside the typed struct.
    return f"GET(FROM_JSON({array}, 'ARRAY<MAP<STRING,STRING>>'), {pos})"


def _canonical_rows(alias, sort_fields, fields):
    """Mirror published_results' compact, sorted-key JSON including explicit nulls.

    SQL must sort *after* collection (shuffle order isn't stable). Keep the
    sort keys outside the payload. A non-identical encoding never certifies.
    """
    keys = ", ".join(f"'{k}', {alias}.{k}" for k in sort_fields)
    data = ",\n          ".join(f"'{k}', {alias}.{k}" for k in sorted(fields))
    return f"""TO_JSON(SORT_ARRAY(COLLECT_LIST(NAMED_STRUCT(
        {keys}, 'payload', NAMED_STRUCT(
          {data}
        )))).payload, MAP('ignoreNullFields', 'false'))"""


def _rows(table, alias, group_keys):
    fields = {c.name for c in table.columns} - {"published_at"}
    address = _canonical_rows(alias, group_keys, fields - {"publication_id"})
    integrity = _canonical_rows(alias, group_keys, fields)
    keys = ", ".join(f"'{k}', {alias}.{k}" for k in group_keys)
    return f"""COUNT(*) AS n, COUNT(DISTINCT TO_JSON(NAMED_STRUCT({keys}))) AS unique_keys,
    {address} AS decisions,
    {integrity} AS sealed"""


def _digest(*, address):
    # Both digests omit only the self-reference inside verification proofs.
    fields = {"measure_rows": "m.decisions" if address else "m.sealed",
              "question_rows": "COALESCE(q.decisions, '[]')" if address else "COALESCE(q.sealed, '[]')",
              "schema_version": "CAST(h.schema_version AS STRING)"}
    if address:
        fields.update(input_digest="""CONCAT('"', h.input_digest, '"')""",
                      policy_version="""CONCAT('"', h.policy_version, '"')""")
    pieces = ",\n        ".join(
        f"""'{',' if i else '{'}"{key}":', {fields[key]}""" for i, key in enumerate(sorted(fields))
    )
    return f"""SHA2(CONCAT(
        {pieces},
        CASE WHEN h.schema_version = 2
             THEN CONCAT(',"verification_proofs":', COALESCE(v.payload, '[]')) ELSE '' END, '}}'), 256)"""


def _fields(alias, schema):
    names = [part.split(":")[0] for part in schema.split(",")]
    return ", ".join(f"{alias}.{name} AS {name}" for name in names)


def _verification_rows(engine):
    return f"""SELECT r.run_id AS parent_run, r.publication_id AS parent_publication,
    proof_pos AS ordinal, {_fields('vp', _VERIFICATION)},
    {_raw_pin("GET_JSON_OBJECT(r.publication_meta_json, '$.verification_proofs')", "proof_pos")} AS raw_proof
  FROM {engine}runs r
  LATERAL VIEW POSEXPLODE(FROM_JSON(GET_JSON_OBJECT(r.publication_meta_json, '$.verification_proofs'),
    'ARRAY<STRUCT<{_VERIFICATION}>>')) vt AS proof_pos, vp
  WHERE r.publication_id IS NOT NULL"""


def _measure_sql(engine):
    qrows = _rows(QUESTION_EVALUATION_RESULTS, "q", ("question_id", "asker_ref"))
    mrows = _rows(RUN_EVALUATION_RESULTS, "m", ("cohort", "asker_ref", "measure_id"))
    proof_fields = {part.split(":")[0] for part in _VERIFICATION.split(",")} - {"retest_publication_id"}
    header = ",\n    ".join(
        f"FROM_JSON(r.publication_meta_json, 'STRUCT<{part}>').{part.split(':')[0]} AS {part.split(':')[0]}"
        for part in _HEADER.split(",")
    )
    return f"""WITH headers AS (
  SELECT r.run_id, r.publication_id, r.publication_required_version, r.status,
    CASE WHEN r.eval_identity = 'group' THEN SHA2(CONCAT(
      SHA2(GET_JSON_OBJECT(r.config_json, '$.eval_principal'), 256), ':',
      SHA2(GET_JSON_OBJECT(r.config_json, '$.eval_principal_name'), 256)), 256) END AS asker_hash,
    {header},
    ARRAY_CONTAINS(JSON_OBJECT_KEYS(r.publication_meta_json), 'verification_proofs') AS has_proofs,
    SIZE(FROM_JSON(r.publication_meta_json,
      'STRUCT<verification_proofs:ARRAY<STRUCT<{_VERIFICATION}>>>').verification_proofs) AS proof_count
  FROM {engine}runs r
  INNER JOIN (SELECT run_id FROM {engine}runs GROUP BY run_id HAVING COUNT(*) = 1) u ON u.run_id = r.run_id
  WHERE r.publication_id IS NOT NULL AND r.publication_id RLIKE {_HEX}
    AND TRIM(r.run_id) <> '' AND r.status IN ('succeeded', 'partial')
    AND COALESCE(GET_JSON_OBJECT(r.config_json, '$.mode'), '') <> 'interactive'
    AND TRY_PARSE_JSON(r.publication_meta_json) IS NOT NULL
    AND ((NOT ARRAY_CONTAINS(JSON_OBJECT_KEYS(r.publication_meta_json), 'output_version')
      AND NOT ARRAY_CONTAINS(JSON_OBJECT_KEYS(r.publication_meta_json), 'report_sha256'))
      OR (r.publication_required_version = 2
        AND FROM_JSON(r.publication_meta_json, 'STRUCT<output_version:INT>').output_version = 1
        AND LENGTH(FROM_JSON(r.publication_meta_json, 'STRUCT<report_sha256:STRING>').report_sha256) = 64
        AND FROM_JSON(r.publication_meta_json, 'STRUCT<report_sha256:STRING>').report_sha256 RLIKE {_HEX}))
), verification_rows AS (
  {_verification_rows(engine)}
), ordered_proofs AS (
  SELECT v.*, LAG(v.recommendation_id) OVER (PARTITION BY v.parent_run ORDER BY v.ordinal) AS previous_id
  FROM verification_rows v
), verification_batches AS (
  SELECT p.parent_run, p.parent_publication, COUNT(*) AS n,
    {_canonical_rows("p", ("recommendation_id",), proof_fields)} AS payload,
    MIN(CASE WHEN SIZE(MAP_KEYS(p.raw_proof)) = 15 AND ARRAY_CONTAINS(MAP_KEYS(p.raw_proof), 'p_value')
      AND (ELEMENT_AT(p.raw_proof, 'p_value') IS NULL) = (p.p_value IS NULL)
      AND (p.ordinal = 0 OR p.recommendation_id > p.previous_id)
      AND p.retest_run_id = p.parent_run AND p.retest_publication_id = p.parent_publication
      AND TRIM(p.before_run_id) <> '' AND p.before_run_id <> p.parent_run
      AND p.recommendation_id RLIKE {_HEX} AND p.before_publication_id RLIKE {_HEX}
      AND p.proposal_hash RLIKE {_HEX} AND p.breaks_hash RLIKE {_HEX} AND p.detail_hash RLIKE {_HEX}
      AND p.result IN ('verified', 'no_effect', 'regressed', 'not_enough_evidence')
      AND p.improved >= 0 AND p.regressed >= 0 AND p.changed = CAST(p.improved AS BIGINT) + p.regressed
      AND (p.p_value IS NULL OR p.p_value BETWEEN 0 AND 1)
      AND TRY_CAST(p.applied_at AS TIMESTAMP) < TRY_CAST(p.verified_at AS TIMESTAMP)
      THEN 1 ELSE 0 END) AS valid
  FROM ordered_proofs p GROUP BY p.parent_run, p.parent_publication
), proposal_rows AS (
  SELECT q.run_id, q.publication_id, q.question_id, q.asker_ref,
    CASE WHEN SIZE(MAP_KEYS({_raw_pin("GET_JSON_OBJECT(q.evidence_refs_json, '$.proposal_proofs')", "pin_pos")})) = 5
      AND GET(FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>'), pin_pos) = pp.recommendation_id
      AND pp.recommendation_id RLIKE {_HEX} AND pp.content_hash RLIKE {_HEX} AND pp.proposal_hash RLIKE {_HEX}
      AND pp.confidence IN ('Likely', 'Possible') AND pp.eligible IS NOT NULL THEN 1 ELSE 0 END AS valid
  FROM {engine}question_evaluation_results q
  LATERAL VIEW POSEXPLODE(FROM_JSON(GET_JSON_OBJECT(q.evidence_refs_json, '$.proposal_proofs'),
    'ARRAY<STRUCT<{_PROPOSAL}>>')) pt AS pin_pos, pp
), question_batches AS (
  SELECT q.run_id, q.publication_id, {qrows},
    MAX(CASE WHEN q.asker_ref = 'base' AND (q.incomplete OR q.coverage <> 'complete') THEN 1 ELSE 0 END) AS partial_base,
    MIN(CASE WHEN q.policy_version = h.policy_version AND q.published_at IS NOT NULL
      AND (NOT ARRAY_CONTAINS(JSON_OBJECT_KEYS(q.evidence_refs_json), 'asker_hash')
        OR (h.schema_version = 2 AND q.asker_ref = 'base'
          AND GET_JSON_OBJECT(q.evidence_refs_json, '$.asker_hash') = h.asker_hash))
      AND q.incomplete IS NOT NULL AND q.blocked IS NOT NULL AND q.held_out IS NOT NULL
      AND q.counts_in_accuracy IS NOT NULL AND TRY_PARSE_JSON(q.evidence_refs_json) IS NOT NULL
      AND FROM_JSON(q.evidence_refs_json, 'STRUCT<schema_version:INT>').schema_version = h.schema_version
      AND TRY_PARSE_JSON(q.findings_json) IS NOT NULL AND TRY_PARSE_JSON(q.proposal_ids_json) IS NOT NULL
      AND FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>') =
          SORT_ARRAY(ARRAY_DISTINCT(FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>')))
      AND ((h.schema_version = 1 AND NOT ARRAY_CONTAINS(JSON_OBJECT_KEYS(q.evidence_refs_json), 'proposal_proofs'))
        OR (h.schema_version = 2 AND COALESCE(p.valid, 1) = 1
          AND COALESCE(p.n, 0) = SIZE(FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>'))
          AND COALESCE(p.n, 0) = SIZE(FROM_JSON(q.evidence_refs_json,
              'STRUCT<proposal_proofs:ARRAY<STRUCT<{_PROPOSAL}>>>').proposal_proofs)))
      THEN 1 ELSE 0 END) AS valid
  FROM {engine}question_evaluation_results q
  INNER JOIN headers h ON h.run_id = q.run_id AND h.publication_id = q.publication_id
  LEFT JOIN (
    SELECT run_id, publication_id, question_id, asker_ref, COUNT(*) AS n, MIN(valid) AS valid
    FROM proposal_rows GROUP BY run_id, publication_id, question_id, asker_ref
  ) p ON p.run_id = q.run_id AND p.publication_id = q.publication_id
     AND p.question_id = q.question_id AND p.asker_ref = q.asker_ref
  GROUP BY q.run_id, q.publication_id
), measure_batches AS (
  SELECT m.run_id, m.publication_id, {mrows},
    MIN(CASE WHEN m.policy_version = h.policy_version AND m.published_at IS NOT NULL
      AND m.total >= m.denominator AND m.total = SIZE(FROM_JSON(m.member_question_ids_json, 'ARRAY<STRING>'))
      AND ((m.denominator = 0 AND m.value IS NULL) OR
           (m.denominator > 0 AND m.numerator BETWEEN 0 AND m.denominator
            AND m.value = CAST(m.numerator AS DOUBLE) / NULLIF(m.denominator, 0))) THEN 1 ELSE 0 END) AS valid
  FROM {engine}run_evaluation_results m
  INNER JOIN headers h ON h.run_id = m.run_id AND h.publication_id = m.publication_id
  GROUP BY m.run_id, m.publication_id
), committed AS (
  SELECT h.run_id, h.publication_id
  FROM headers h
  INNER JOIN measure_batches m ON m.run_id = h.run_id AND m.publication_id = h.publication_id
  LEFT JOIN question_batches q ON q.run_id = h.run_id AND q.publication_id = h.publication_id
  LEFT JOIN verification_batches v ON v.parent_run = h.run_id AND v.parent_publication = h.publication_id
  WHERE h.schema_version = h.publication_required_version AND h.policy_version = '{POLICY_VERSION}'
    AND h.input_digest RLIKE {_HEX} AND TRIM(h.published_at) <> ''
    AND h.publication_status = CASE WHEN h.status = 'partial' OR q.partial_base = 1 THEN 'partial' ELSE 'complete' END
    AND ((h.schema_version = 1 AND NOT h.has_proofs)
      OR (h.schema_version = 2 AND h.has_proofs AND COALESCE(v.n, 0) = h.proof_count AND COALESCE(v.valid, 1) = 1))
    AND COALESCE(q.n, 0) = h.expected_question_rows AND COALESCE(q.unique_keys, 0) = h.expected_question_rows
    AND m.n = h.expected_measure_rows AND m.n = m.unique_keys AND m.valid = 1 AND COALESCE(q.valid, 1) = 1
    AND h.publication_id = {_digest(address=True)}
    AND h.integrity_digest = {_digest(address=False)}
)
SELECT m.run_id AS run_ref, m.publication_id AS publication_ref,
  m.cohort, m.asker_ref, m.measure_id, m.policy_version, m.status, m.numerator, m.denominator,
  m.total, m.value, m.coverage, m.unknown_reason, m.member_question_ids_json, m.published_at,
  r.status AS run_status, r.scope_id, r.scope_version, r.question_set_ref, r.question_set_version, r.benchmark_version
FROM {engine}run_evaluation_results m
INNER JOIN committed c ON c.run_id = m.run_id AND c.publication_id = m.publication_id
INNER JOIN {engine}runs r ON r.run_id = c.run_id AND r.publication_id = c.publication_id"""


def _question_sql(engine):
    return f"""SELECT q.run_id AS run_ref, q.publication_id AS publication_ref, q.question_id AS question_ref,
  q.asker_ref, q.policy_version, q.answer_basis, q.answer_outcome, q.counts_in_accuracy,
  q.non_verdict_reason, q.inclusion_reason, q.all_checks_outcome, q.coverage, q.incomplete,
  q.blocked, q.held_out, q.primary_review, q.findings_json, q.proposal_ids_json,
  q.no_proposal_reason, q.evidence_refs_json, q.published_at,
  r.status AS run_status, r.scope_id, r.scope_version, r.question_set_ref, r.question_set_version, r.benchmark_version
FROM {engine}question_evaluation_results q
INNER JOIN {engine}runs r ON r.run_id = q.run_id AND r.publication_id = q.publication_id
INNER JOIN (SELECT DISTINCT run_ref, publication_ref FROM eval_run_measures) c
  ON c.run_ref = q.run_id AND c.publication_ref = q.publication_id
WHERE r.publication_id IS NOT NULL"""


def _finding_sql(engine):
    return f"""SELECT q.run_ref, q.publication_ref, q.question_ref, q.asker_ref, q.policy_version, q.primary_review,
  finding_pos AS finding_index, f.direction AS direction, f.code AS code, f.check_id AS check_id,
  f.repeat AS repeat, f.turn AS turn, f.answer_passed AS answer_passed, q.published_at
FROM eval_question_results q
INNER JOIN {engine}runs r ON r.run_id = q.run_ref AND r.publication_id = q.publication_ref
LATERAL VIEW POSEXPLODE(FROM_JSON(q.findings_json, 'ARRAY<STRUCT<{_FINDING}>>')) ft AS finding_pos, f
WHERE r.publication_id IS NOT NULL
  AND ((f.direction = 'improve_benchmark' AND f.code IN ({_choices(IMPROVE_CODES)}))
    OR (f.direction = 'investigate' AND f.code IN ({_choices(INVESTIGATE_CODES)})))"""


def _proposal_ctes(engine):
    # content_hash covers the stored UTF-8 bytes (including all three JSON
    # columns). The immutable semantic hash is the pin used by applications.
    hashes = ", ':',\n        ".join(f"SHA2(NULLIF(rec.{field}, ''), 256)" for field in CONTENT_FIELDS)
    actions = "\n        OR ".join(
        f"(rec.lever = '{lever}' AND rec.action IN ({_choices(actions)}))"
        for lever, (_, _, actions) in LEVERS.items()
    )
    pin = f"GET(FROM_JSON(GET_JSON_OBJECT(q.evidence_refs_json, '$.proposal_proofs'), 'ARRAY<STRUCT<{_PROPOSAL}>>'), link_pos)"
    return f"""links AS (
  SELECT q.run_ref, q.publication_ref, q.question_ref, q.asker_ref, link_id AS recommendation_id,
    {pin}.proposal_hash AS proposal_hash, {pin}.content_hash AS content_hash,
    {pin}.confidence AS confidence, {pin}.eligible AS eligible,
    CASE WHEN NOT q.held_out AND q.inclusion_reason IN ('included', 'excluded_persona')
      AND NOT {disputed("q")} THEN 1 ELSE 0 END AS safe_member
  FROM eval_question_results q
  LATERAL VIEW POSEXPLODE(FROM_JSON(q.proposal_ids_json, 'ARRAY<STRING>')) lt AS link_pos, link_id
), merged AS (
  SELECT l.run_ref, l.publication_ref, l.recommendation_id,
    SORT_ARRAY(COLLECT_SET(l.question_ref)) AS members, COUNT(*) AS n,
    MIN(l.safe_member) AS safe_member, MIN(l.proposal_hash) AS proposal_hash,
    MIN(l.content_hash) AS content_hash, MIN(l.confidence) AS confidence,
    MIN(CASE WHEN l.asker_ref = 'base' THEN 1 ELSE 0 END) AS all_base,
    MIN(CASE WHEN l.asker_ref LIKE 'persona:%' THEN 1 ELSE 0 END) AS all_persona,
    CASE WHEN MIN(CASE WHEN l.eligible THEN 1 ELSE 0 END) = 1
      AND MIN(l.proposal_hash) = MAX(l.proposal_hash) AND MIN(l.content_hash) = MAX(l.content_hash)
      AND MIN(l.confidence) = MAX(l.confidence) THEN 1 ELSE 0 END AS consistent
  FROM links l GROUP BY l.run_ref, l.publication_ref, l.recommendation_id
), matched AS (
  SELECT m.run_ref, m.publication_ref, m.recommendation_id, m.members, m.proposal_hash,
    r.publication_required_version AS version, rec.lever, rec.action, rec.target_ref,
    rec.owner_role, rec.confidence, rec.reach,
    CASE WHEN rec.copies = 1 AND m.n = SIZE(m.members) AND m.n > 0 AND m.safe_member = 1
      AND SORT_ARRAY(FROM_JSON(rec.expected_effect_json, 'STRUCT<question_ids:ARRAY<STRING>>').question_ids) = m.members
      AND SORT_ARRAY(FROM_JSON(rec.evidence_json, 'STRUCT<question_ids:ARRAY<STRING>>').question_ids) = m.members
      AND ((rec.lever = 'access_removal' AND m.all_persona = 1) OR (rec.lever <> 'access_removal' AND m.all_base = 1))
      AND (r.publication_required_version = 1 OR (
        m.consistent = 1 AND m.confidence = rec.confidence
        AND rec.theme_id IS NULL AND rec.rank_score IS NULL AND rec.verification_status = 'pending'
        AND rec.owner_role IN ({_choices(get_args(OwnerRole))}) AND rec.reach IN ('asset', 'domain', 'workspace')
        AND TRY_PARSE_JSON(rec.evidence_json) IS NOT NULL AND TRY_PARSE_JSON(rec.expected_effect_json) IS NOT NULL
        AND TRY_PARSE_JSON(rec.prerequisites_json) IS NOT NULL
        AND GET_JSON_OBJECT(rec.evidence_json, '$.category') IN ({_choices(get_args(Category))})
        AND rec.recommendation_id = SHA2(CONCAT(rec.run_id, '|', rec.lever, '|', rec.target_ref, '|',
          GET_JSON_OBJECT(rec.evidence_json, '$.category')), 256)
        AND ({actions})
        AND m.content_hash = SHA2(CONCAT(
        {hashes}), 256)
      )) THEN 1 ELSE 0 END AS valid
  FROM merged m
  INNER JOIN {engine}runs r ON r.run_id = m.run_ref AND r.publication_id = m.publication_ref
  LEFT JOIN (
    SELECT x.*, COUNT(*) OVER (PARTITION BY x.recommendation_id) AS copies FROM {engine}recommendations x
  ) rec ON rec.run_id = m.run_ref AND rec.recommendation_id = m.recommendation_id
), proposals AS (
  SELECT s.*, MIN(s.valid) OVER (PARTITION BY s.run_ref, s.publication_ref) AS complete_set
  FROM matched s
)"""


def selected_verifications_sql(engine):
    """Only these physical rows can supply a verdict or its guard. The shared gate validates both headers."""
    return f"""SELECT v.* FROM {engine}verifications v LEFT JOIN {engine}runs h ON h.run_id = v.retest_run_id
  WHERE (v.publication_id IS NULL AND GET_JSON_OBJECT(h.publication_meta_json, '$.output_version') IS NULL
    AND GET_JSON_OBJECT(h.publication_meta_json, '$.report_sha256') IS NULL)
    OR (v.publication_id = h.publication_id AND FROM_JSON(h.publication_meta_json, 'STRUCT<output_version:INT>').output_version = 1
    AND LENGTH(GET_JSON_OBJECT(h.publication_meta_json, '$.report_sha256')) = 64
    AND GET_JSON_OBJECT(h.publication_meta_json, '$.report_sha256') RLIKE {_HEX})"""


def _fix_sql(engine):
    # Preserve every independently proven historical pair. Rank applications
    # before checking their pin, as of the retest start, never as of today.
    # Keep both sources of comparison claims: a missing/mutated verification
    # must not turn a past comparison into an apparently pending application.
    return f"""WITH {_proposal_ctes(engine)},
verification_rows AS (
  {_verification_rows(engine)}
), selected_verifications AS (
  {selected_verifications_sql(engine)}
), claims AS (
  SELECT v.recommendation_id, v.retest_run_id
  FROM selected_verifications v LEFT JOIN {engine}runs r ON r.run_id = v.retest_run_id
  WHERE r.run_id IS NULL OR r.publication_id IS NOT NULL OR r.publication_meta_json IS NOT NULL
  UNION
  SELECT p.recommendation_id, p.parent_run AS retest_run_id FROM verification_rows p
), applications AS (
  SELECT p.*, c.retest_run_id, a.applied_at, a.before_run_id, a.proposal_hash AS applied_hash,
    RANK() OVER (PARTITION BY p.recommendation_id, c.retest_run_id ORDER BY a.applied_at DESC) AS recency,
    COUNT(*) OVER (PARTITION BY p.recommendation_id, c.retest_run_id, a.applied_at) AS ties,
    MIN(CASE WHEN a.before_run_id = p.run_ref THEN 1 ELSE 0 END)
      OVER (PARTITION BY p.recommendation_id, c.retest_run_id, a.applied_at) AS same_baseline
  FROM proposals p
  LEFT JOIN claims c ON c.recommendation_id = p.recommendation_id
  LEFT JOIN {engine}runs r ON r.run_id = c.retest_run_id
  LEFT JOIN {engine}fix_applications a ON a.recommendation_id = p.recommendation_id
    AND (c.retest_run_id IS NULL OR a.applied_at < r.started_at)
  WHERE p.valid = 1 AND (p.version = 1 OR p.complete_set = 1) AND p.lever <> 'benchmark_fix'
), attempts AS (
  SELECT q.run_ref, q.publication_ref, q.question_ref, attempt_pos AS ordinal,
    GET_JSON_OBJECT(q.evidence_refs_json, '$.asker_hash') AS asker_hash,
    att.repeat AS repeat_num, att.turn AS turn_num, att.status AS attempt_status, att.error_code AS error_code
  FROM eval_question_results q
  LATERAL VIEW POSEXPLODE(FROM_JSON(GET_JSON_OBJECT(q.evidence_refs_json, '$.attempts'),
    'ARRAY<STRUCT<repeat:INT,turn:INT,status:STRING,error_code:STRING>>')) atq AS attempt_pos, att
  WHERE q.asker_ref = 'base' AND q.inclusion_reason = 'included' AND NOT q.held_out
    AND q.answer_outcome IN ('pass', 'fail') AND NOT q.blocked AND NOT q.incomplete
    AND q.coverage = 'complete' AND NOT {disputed("q")}
), complete_attempts AS (
  SELECT run_ref, publication_ref, question_ref, COUNT(*) AS attempts_read, MAX(asker_hash) AS asker_hash
  FROM attempts GROUP BY run_ref, publication_ref, question_ref
  HAVING MIN(CASE WHEN repeat_num = ordinal + 1 AND COALESCE(turn_num, 0) = 0
    AND attempt_status = 'completed' AND error_code IS NULL THEN 1 ELSE 0 END) = 1
), comparable AS (
  SELECT run_ref, publication_ref, attempts_read, COLLECT_SET(question_ref) AS members, asker_hash
  FROM complete_attempts GROUP BY run_ref, publication_ref, attempts_read, asker_hash
), targeted AS (
  SELECT r.run_id, fx.recommendation_id AS recommendation_id, fx.before_run_id AS before_run_id,
    fx.question_ids AS members, TRY_CAST(fx.applied_at AS TIMESTAMP) AS applied_at,
    COUNT(*) OVER (PARTITION BY r.run_id, fx.recommendation_id) AS copies
  FROM {engine}runs r
  LATERAL VIEW EXPLODE(FROM_JSON(GET_JSON_OBJECT(r.config_json, '$.retest.fixes'),
    'ARRAY<STRUCT<recommendation_id:STRING,before_run_id:STRING,question_ids:ARRAY<STRING>,applied_at:STRING>>')) tf AS fx
), comparisons AS (
  SELECT v.*, COUNT(*) OVER (PARTITION BY v.recommendation_id, v.retest_run_id) AS copies
  FROM selected_verifications v
), proven AS (
  SELECT v.recommendation_id, v.retest_run_id, p.retest_publication_id,
    v.improved, v.regressed, v.changed, v.p_value, v.result, v.verified_at, v.detail_json
  FROM comparisons v
  INNER JOIN applications a ON a.recommendation_id = v.recommendation_id AND a.retest_run_id = v.retest_run_id
  INNER JOIN verification_rows p ON p.recommendation_id = v.recommendation_id
    AND p.parent_run = v.retest_run_id AND p.before_run_id = v.before_run_id
  INNER JOIN {engine}runs b ON b.run_id = p.before_run_id AND b.publication_id = p.before_publication_id
  INNER JOIN {engine}runs r ON r.run_id = p.parent_run AND r.publication_id = p.parent_publication
  INNER JOIN comparable cb ON cb.run_ref = b.run_id AND cb.publication_ref = b.publication_id AND cb.attempts_read = b.repeats
  INNER JOIN comparable ca ON ca.run_ref = r.run_id AND ca.publication_ref = r.publication_id AND ca.attempts_read = r.repeats
  LEFT JOIN targeted t ON t.run_id = r.run_id AND t.recommendation_id = v.recommendation_id
  WHERE a.recency = 1 AND a.ties = 1 AND a.version = 2 AND r.publication_required_version = 2
    AND a.lever <> 'access_removal' AND v.copies = 1
    AND SIZE(ARRAY_EXCEPT(a.members, cb.members)) = 0 AND SIZE(ARRAY_EXCEPT(a.members, ca.members)) = 0
    AND a.run_ref = b.run_id AND a.publication_ref = b.publication_id AND a.before_run_id = b.run_id
    AND p.retest_publication_id = r.publication_id AND p.retest_run_id = r.run_id
    AND a.applied_hash = p.proposal_hash AND a.proposal_hash = p.proposal_hash
    AND a.applied_at = TRY_CAST(p.applied_at AS TIMESTAMP) AND r.started_at > a.applied_at
    AND r.started_at <= v.verified_at AND v.verified_at = TRY_CAST(p.verified_at AS TIMESTAMP)
    AND p.result = v.result AND p.improved = v.improved AND p.regressed = v.regressed AND p.changed = v.changed
    AND (p.p_value <=> v.p_value) AND SHA2(NULLIF(v.must_never_break_breaks, ''), 256) = p.breaks_hash
    AND SHA2(NULLIF(v.detail_json, ''), 256) = p.detail_hash
    AND b.repeats = r.repeats AND b.repeats > 0 AND TRIM(b.question_set_version) <> ''
    AND (b.eval_identity <> 'group' OR (cb.asker_hash IS NOT NULL AND cb.asker_hash = ca.asker_hash))
    AND b.question_set_version = r.question_set_version AND TRIM(b.scope) <> ''
    AND REPLACE(b.scope, '-', '_') = REPLACE(r.scope, '-', '_')
    AND TRY_PARSE_JSON(r.config_json) IS NOT NULL AND TRY_PARSE_JSON(b.config_json) IS NOT NULL
    AND b.eval_identity = r.eval_identity AND (b.eval_identity = 'app' OR (
      b.eval_identity IN ('group', 'eval_sp') AND TRIM(GET_JSON_OBJECT(b.config_json, '$.eval_principal')) <> ''
      AND TRIM(GET_JSON_OBJECT(b.config_json, '$.eval_principal')) = TRIM(GET_JSON_OBJECT(r.config_json, '$.eval_principal'))))
    AND (NOT ARRAY_CONTAINS(JSON_OBJECT_KEYS(r.config_json), 'retest') OR (
      FROM_JSON(GET_JSON_OBJECT(r.config_json, '$.retest'), 'STRUCT<schema_version:INT>').schema_version = 1
      AND GET_JSON_OBJECT(r.config_json, '$.retest.target_version') = r.question_set_version
      AND ARRAY_CONTAINS(FROM_JSON(GET_JSON_OBJECT(r.config_json, '$.retest.recommendation_ids'), 'ARRAY<STRING>'), a.recommendation_id)
      AND t.copies = 1 AND t.before_run_id = a.run_ref AND t.applied_at = a.applied_at AND t.members = a.members))
)
SELECT DISTINCT a.recommendation_id AS proposal_ref, a.run_ref AS before_run_ref,
  a.publication_ref AS before_publication_ref, v.retest_run_id AS retest_run_ref,
  v.retest_publication_id AS retest_publication_ref,
  CASE WHEN a.version = 2 THEN a.lever END AS lever,
  CASE WHEN a.version = 2 THEN a.action END AS action,
  CASE WHEN a.version = 2 THEN a.target_ref END AS target_ref,
  CASE WHEN a.version = 2 THEN a.owner_role END AS owner_role,
  CASE WHEN a.version = 2 THEN a.confidence END AS confidence,
  CASE WHEN a.version = 2 THEN a.reach END AS reach,
  a.applied_at, CASE WHEN a.version = 2 THEN a.applied_hash END AS proposal_hash,
  CASE WHEN v.retest_run_id IS NOT NULL THEN v.result
       WHEN a.applied_at IS NOT NULL THEN 'applied_pending_retest' ELSE 'proposed' END AS outcome_status,
  v.improved, v.regressed, v.changed, v.p_value, v.verified_at, v.detail_json
FROM applications a
LEFT JOIN proven v ON v.recommendation_id = a.recommendation_id AND v.retest_run_id = a.retest_run_id
WHERE a.recency = 1 AND (a.retest_run_id IS NULL OR v.retest_run_id IS NOT NULL)
  AND (a.applied_at IS NULL OR (a.same_baseline = 1 AND
    (a.version = 1 OR (a.ties = 1 AND a.applied_hash = a.proposal_hash))))"""


def logical_views(engine: str = "") -> dict[str, str]:
    """Return SQL in dependency order. ``engine`` is the checked and quoted prefix, including the dot."""
    return {
        "eval_run_measures": _measure_sql(engine),
        "eval_question_results": _question_sql(engine),
        "eval_review_findings": _finding_sql(engine),
        "eval_fix_outcomes": _fix_sql(engine),
    }
