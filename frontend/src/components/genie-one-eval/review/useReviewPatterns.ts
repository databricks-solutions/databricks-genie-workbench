import { useMemo } from "react"
import { listGenieOneEvalScopePatterns } from "@/lib/api"
import { adoptPatternList, reviewCountsMatch } from "@/lib/genie-one-eval-review"
import { useLoad } from "../v2/results/useLoad"
import { isReviewCard, memberSections } from "./member-review"

/** Questions, its review shortcut and its panel must all use the same confirmed read. */
export function useReviewPatterns(scopeId: string, version: number, kept: number, onForbidden: () => void) {
  const [read, reload] = useLoad(`patterns:${scopeId}:${version}`,
    () => listGenieOneEvalScopePatterns(scopeId, version), onForbidden)
  const list = useMemo(() => {
    if (read.status !== "ready" || !adoptPatternList(read.data, scopeId, version)) return null
    const { patterns, set_aside } = read.data
    if (!patterns.every((card) => isReviewCard(card, scopeId))) return null
    if (!reviewCountsMatch(memberSections(patterns, set_aside ?? []), kept)) return null
    return read.data
  }, [read, scopeId, version, kept])
  return { list, reload, loading: read.status === "loading" }
}
