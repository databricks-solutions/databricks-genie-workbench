import type { SetGroup } from "@/lib/genie-one-eval-v2"

/** An authored version has its own dataset. A file can change at the same path, so also match its digest when listed. */
export function currentSetRuns(group: SetGroup, setRef: string, hosted: boolean) {
  const current = hosted ? group.versions.find((v) => v.ref === setRef) : group.current
  const ref = current?.ref ?? setRef
  return group.runs.filter((r) => r.question_set_ref === ref &&
    (current?.version == null || r.question_set_version === current.version))
}
