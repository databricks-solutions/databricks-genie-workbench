/**
 * TL1 (api 1.112, a ruling): a draft question's expected tools, the skills or MCP servers a right answer must
 * use, graded per repeat by the Tools check (right_tool) beside Sources. chat-3ag: they're set with the one picker for
 * expected sources and tools (ExpectedPicker); this is their line beside the question's other expectations. Type,
 * radius and font come only from the shared tokens and components.
 */
import { TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { DraftTool } from "@/types"
import { EXPECTED_TOOLS_LABEL, TOOL_KIND_WORD, toolName } from "./chat-copy"

/** A question's expected tools, one line, beside its other expectations: each by its display name, its name on hover. */
export function ToolsLine({ tools }: { tools: readonly DraftTool[] }) {
  if (tools.length === 0) return null
  return (
    <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-expected-tools">
      {EXPECTED_TOOLS_LABEL}{" "}
      {tools.map((t, i) => (
        <span key={`${t.kind}:${t.name}`}>
          {i > 0 && ", "}
          <span title={t.display_name ? t.name : undefined} data-testid="g1e-chat-draft-expected-tool">{toolName(t)}</span>
          {` (${TOOL_KIND_WORD[t.kind]})`}
        </span>
      ))}
    </p>
  )
}
