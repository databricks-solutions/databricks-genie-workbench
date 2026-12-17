import { useCallback, useEffect, useImperativeHandle, useLayoutEffect, useRef, useState, type ReactNode, type Ref } from "react"
import { Bot, BookPlus, ChevronDown, LockKeyhole } from "lucide-react"
import { preloadMarkdown } from "@/components/agent-runtime/chat-ui"
import { SEND_TO_ASSISTANT } from "@/components/agent-runtime/chat-ui/chat-ui-copy"
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { Button } from "@/components/ui/button"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { Composer } from "../assistant/composer/Composer"
import { cn } from "@/lib/utils"
import { getModels } from "@/lib/api"
import type { LLMModelInfo } from "@/types"
import { ChoiceMenu } from "./ChoiceMenu"
import { EMPTY_TEXT, EMPTY_TITLE, EXAMPLE_QUESTION, PLACEHOLDER_TEXT, WAY_BENCHMARK_TEXT } from "./chat-copy"
import { QUESTION_MAX_CHARS } from "./live-ask"

/** One catalog read, never a second inference path. The saved session does
 * not name its model: the current catalog default isn't evidence of it. */
export function AssistantModel({ value, onChange, busy, locked }: {
  value: string | null; onChange: (name: string) => void; busy: boolean; locked: boolean
}) {
  const [catalog, setCatalog] = useState<LLMModelInfo[] | "failed" | null>(null)
  const [open, setOpen] = useState(false)
  const trigger = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    let active = true
    getModels().then((models) => { if (active) setCatalog(models) }, () => { if (active) setCatalog("failed") })
    return () => { active = false }
  }, [])
  const close = useCallback(() => setOpen(false), [])
  const models = Array.isArray(catalog) ? catalog : []
  const selected = models.find((m) => value ? m.name === value : !locked && m.isDefault)
  const label = selected?.displayName ?? (locked ? "Session model" : !catalog ? "Loading models…"
    : catalog === "failed" ? "Models unavailable" : models.length ? "Default model" : "No alternative models")
  const detail = locked ? "Start a new chat to change the assistant model."
    : catalog && !models.length ? "You can still use the default." : "Set before your first message."
  const disabled = locked || busy || !models.length
  const Icon = locked ? LockKeyhole : Bot
  return <div className="relative min-w-0 max-w-40" onKeyDownCapture={(event) => {
    if (event.nativeEvent.isComposing) return
    if (event.key === "Escape" && open) { close(); trigger.current?.focus() }
    if (event.key === "ArrowDown" && !disabled && !open) { event.preventDefault(); setOpen(true) }
  }} onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) close() }}>
    <button type="button" ref={trigger} aria-haspopup="listbox" aria-expanded={open && !disabled}
      aria-label={`Chat options · Assistant model: ${label}. ${detail}`} title={`Assistant model: ${label}. ${detail}`}
      className={cn(TYPE.chatDetail, RADIUS.card, "flex min-h-9 max-w-full items-center gap-1.5 px-1.5 text-secondary hover:bg-elevated focus-visible:outline-accent")}
      disabled={disabled} onClick={() => setOpen(!open)}>
      <Icon className="size-4 shrink-0" aria-hidden /><span className="truncate">{label}</span>
      {!disabled && <ChevronDown className="size-3.5 shrink-0" aria-hidden />}
    </button>
    {open && !disabled && <div className="absolute bottom-full left-0 z-50 w-72 max-w-[calc(100vw-6rem)]">
      <ChoiceMenu placement="up" label="Assistant model" onClose={close}
        sections={[{ label: "Assistant model · Set before your first message", choices: models.map((m) => ({
          id: m.name, title: m.displayName, selected: selected === m, end: m.isDefault ? "Default" : undefined,
        })) }]} onPick={(name) => { onChange(name); close(); trigger.current?.focus() }} />
    </div>}
  </div>
}

/** Keep the input mounted, and its keystrokes out of the transcript and workspace. */
export function ChatInput({ first, sending, onSend, onStop, onBenchmark, options, csv, latest, editRef }: {
  first: boolean
  sending: boolean
  latest?: ChatItem
  editRef: Ref<() => void>
  onSend: (text: string) => boolean
  onStop: () => void
  onBenchmark?: () => void
  options: ReactNode
  csv: (toolbar: HTMLDivElement | null) => ReactNode
}) {
  const [text, setText] = useState("")
  const [toolbar, setToolbar] = useState<HTMLDivElement | null>(null)
  const input = useRef<HTMLTextAreaElement>(null)
  const [replace, setReplace] = useState<ChatItem | null>(null)
  const confirm = replace && replace === latest
  const change = (value: string) => { setReplace(null); setText(value) }
  const refill = (message: ChatItem) => {
    change(message.text)
    input.current?.focus({ preventScroll: true })
  }
  useImperativeHandle(editRef, () => () => {
    if (!latest) return
    if (text && text !== latest.text) setReplace(latest)
    else refill(latest)
  })
  const replaceButton = useRef<HTMLButtonElement>(null)
  useLayoutEffect(() => { if (confirm) replaceButton.current?.focus() }, [confirm])
  const selectExample = useRef(false)
  useLayoutEffect(() => {
    if (!selectExample.current) return
    selectExample.current = false
    input.current?.focus()
    input.current?.select()
  }, [text])
  return (
    <div className={cn("mx-auto w-full min-w-0", first ? "my-auto min-h-0 max-w-[45rem] overflow-y-auto p-1 pb-[12vh]" : "max-w-2xl shrink-0")}>
      {first && (
        <div className="mb-10 space-y-3 text-center" data-testid="chat-empty">
          <h2 className={cn(TYPE.figure2, "text-balance leading-tight tracking-tight text-primary")}>{EMPTY_TITLE}</h2>
          <p className={cn(TYPE.body, "text-pretty text-secondary")}>{EMPTY_TEXT}</p>
        </div>
      )}
      {confirm && (
        <div className={cn(TYPE.small, "mb-1 flex flex-wrap items-center gap-1 text-primary")} role="group" aria-label="Replace unsent text?">
          Replace unsent text?
          <Button ref={replaceButton} type="button" size="sm" variant="outline" data-testid="chat-edit-replace"
            onClick={() => refill(replace)}>Replace</Button>
          <Button type="button" size="sm" variant="ghost" data-testid="chat-edit-cancel"
            onClick={() => { setReplace(null); input.current?.focus({ preventScroll: true }) }}>Cancel</Button>
        </div>
      )}
      <Composer value={text} onChange={change} inputRef={input} busy={sending} onStop={onStop}
        sendLabel={SEND_TO_ASSISTANT} sent={!!latest} onFocus={preloadMarkdown}
        onSend={(message) => {
          if (!onSend(message)) return false
          change("")
          return true
        }} maxLength={QUESTION_MAX_CHARS}
        placeholder={first ? "Type your question…" : PLACEHOLDER_TEXT}
        extra={<>{!first && <div ref={setToolbar} className="contents" />}{options}</>} />
      {first && (
        <div className="mt-6 min-h-8 text-center">
          {!text && <button type="button" className={cn(TYPE.chatDetail, RADIUS.card, "g1e-write-chip border px-3 py-2 text-secondary")}
            data-testid="g1e-chat-example" onClick={() => {
              if (input.current?.value) return
              selectExample.current = true
              setText(EXAMPLE_QUESTION)
            }}>Use example: <span className="font-medium text-accent">{EXAMPLE_QUESTION}</span></button>}
        </div>
      )}
      <div className={first ? "mt-5 flex flex-wrap items-center justify-center gap-3" : "contents"}>
        {csv(toolbar)}
        {first && onBenchmark && <Button type="button" size="sm" variant="ghost" className="gap-1.5" onClick={onBenchmark}
          data-testid="g1e-chat-way-benchmark"><BookPlus className="size-4" aria-hidden />{WAY_BENCHMARK_TEXT}</Button>}
      </div>
    </div>
  )
}
