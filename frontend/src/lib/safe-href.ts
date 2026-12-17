/**
 * The one check for a link built from stored data (a citation's url, a deep link, a fix's open_asset_url, a
 * job link). Only an absolute http or https URL is a link; anything else (data:, blob:, javascript:, a protocol-relative
 * or relative path, a :citation[...] directive's text) is null, so the caller renders no href and the text stays.
 */
export function safeHref(url: string | null | undefined): string | null {
  if (typeof url !== "string" || !url.trim()) return null
  let parsed: URL
  try {
    parsed = new URL(url)
  } catch {
    return null // not absolute: a relative or protocol-relative path, or junk
  }
  return parsed.protocol === "https:" || parsed.protocol === "http:" ? url : null
}

/** The lower-case host of an http or https URL, else null. */
export function hostOf(url: string | null | undefined): string | null {
  const href = safeHref(url)
  return href == null ? null : new URL(href).hostname.toLowerCase()
}

/** The workspace's own host from the app's config (`/api/settings` databricks_host, with or without its scheme), or null. */
export function workspaceHostOf(configured: string | null | undefined): string | null {
  if (typeof configured !== "string" || !configured.trim()) return null
  const text = configured.trim()
  return hostOf(/^[a-z][a-z0-9+.-]*:\/\//i.test(text) ? text : `https://${text}`)
}

/** The citation kinds that name an object in the workspace. */
export const WORKSPACE_OBJECT_KINDS: ReadonlySet<string> = new Set(["table_or_metric_view", "agent", "dashboard"])

/** How a citation shows: its link, or null; and, for a web citation only, its site's host ("" when its url names no page). */
export interface CitationLinkView {
  href: string | null
  externalHost: string | null
}

/**
 * One rule for a citation's link, on every surface that renders citations (through
 * CitationLabel). A workspace object's citation links only when its URL is on the workspace's own host (none while that
 * host isn't known); a web citation always names its site's host, marked external; any other kind keeps safeHref's rule.
 */
export function citationLink(citation: { kind: string; url: string | null | undefined }, workspaceHost: string | null): CitationLinkView {
  const href = safeHref(citation.url)
  if (WORKSPACE_OBJECT_KINDS.has(citation.kind)) {
    return { href: href != null && workspaceHost != null && hostOf(href) === workspaceHost ? href : null, externalHost: null }
  }
  if (citation.kind === "web") return { href, externalHost: hostOf(href) ?? "" }
  return { href, externalHost: null }
}
