/** Catalog and schema picks around a data asset, outermost first. A domain's
 * membership isn't known from a path; only the scope check can report it. */
export function holdersOf(option: { kind: string; ref: string }, picked: ReadonlySet<string>): string[] {
  if (!["table", "view", "metric_view", "schema"].includes(option.kind) || typeof option.ref !== "string") return []
  const parts = option.ref.split(".")
  const holders: string[] = []
  for (let depth = 1; depth < parts.length; depth++) {
    const key = `${depth === 1 ? "catalog" : "schema"}:${parts.slice(0, depth).join(".")}`
    if (picked.has(key)) holders.push(key)
  }
  return holders
}
