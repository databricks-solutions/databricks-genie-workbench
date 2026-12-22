/**
 * TL1 (api 1.112, a ruling): a draft question's expected tools, the skills or MCP servers a right answer must
 * use, graded per repeat by the Tools check (right_tool) beside Sources. chat-3ag: they're set with the one picker for
 * expected sources and tools (ExpectedPicker); this is their line beside the question's other expectations. Type,
 * radius and font come only from the shared tokens and components.
 */
import { TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { X } from "lucide-react"
import { RADIUS } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import type { DraftTool } from "@/types"
import {
  EXPECTED_TOOLS_LABEL, REMOVE_TEXT, SKILL_UNGRADED_TEXT, TOOLS_FROM_ANSWER_TEXT, TOOLS_NONE_EXPECTED_TEXT, TOOL_KIND_WORD,
  removeToolLabel, toolName,
} from "./chat-copy"
import { FIELD_FOCUS } from "./field-focus"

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

/**
 * 2026-12-22: a question's expected tools, always on its card (never only behind Review expectations): "None expected"
 * when it has none, else each tool as a chip with its kind and, when it can be edited, a Remove. Keeping an answer saves
 * the tools it used (drafts._expected_tools); `fromAnswer` says so. A skill is declared but not graded yet.
 */
export function ToolsRow({ tools, onRemove, busy = false, fromAnswer = false }: {
  tools: readonly DraftTool[]
  /** Saves the tools left; absent when the question's tools can't be edited (a generated question). */
  onRemove?: (rest: DraftTool[]) => void
  busy?: boolean
  fromAnswer?: boolean
}) {
  const skills = tools.some((t) => t.kind === "skill")
  return (
    <div className={cn(TYPE.small, "space-y-1 text-secondary")} data-testid="g1e-chat-draft-tools-row">
      <div className="flex flex-wrap items-center gap-1.5">
        <span>{EXPECTED_TOOLS_LABEL}</span>
        {tools.length === 0 && <span data-testid="g1e-chat-draft-tools-none">{TOOLS_NONE_EXPECTED_TEXT}</span>}
        {tools.map((t) => (
          <span key={`${t.kind}:${t.name}`} className={cn(RADIUS.round, "inline-flex items-center gap-1 border border-default bg-elevated px-2 py-0.5")}
            data-testid="g1e-chat-draft-tool-chip" data-kind={t.kind}>
            <span className="text-muted">{TOOL_KIND_WORD[t.kind]}</span>
            <span className="text-primary" title={t.display_name ? t.name : undefined}>{toolName(t)}</span>
            {onRemove && (
              <button type="button" disabled={busy} aria-label={removeToolLabel(toolName(t))} title={REMOVE_TEXT}
                className={cn(FIELD_FOCUS, RADIUS.round, "p-0.5 text-muted hover:text-primary disabled:opacity-50")}
                onClick={() => onRemove(tools.filter((o) => !(o.kind === t.kind && o.name === t.name)))}
                data-testid="g1e-chat-draft-tool-remove">
                <X className="size-3" aria-hidden />
              </button>
            )}
          </span>
        ))}
      </div>
      {fromAnswer && tools.length > 0 && <p data-testid="g1e-chat-draft-tools-from-answer">{TOOLS_FROM_ANSWER_TEXT}</p>}
      {skills && <p data-testid="g1e-chat-draft-skill-ungraded">{SKILL_UNGRADED_TEXT}</p>}
    </div>
  )
}
