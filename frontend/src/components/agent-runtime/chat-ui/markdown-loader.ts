/**
 * chat-3y: the Markdown renderer (about 160 kB) loads when a message first needs it, not with
 * the chat's first screen. `preloadMarkdown` starts the load early (the composer's focus, the first send), so a reply's
 * first token never waits on it visibly; calling it again is free.
 */
let loading: Promise<typeof import("@/components/genie-one-eval/v2/Markdown")> | null = null

export function loadMarkdown() {
  loading ??= import("@/components/genie-one-eval/v2/Markdown")
  return loading
}

export function preloadMarkdown(): void {
  void loadMarkdown()
}
