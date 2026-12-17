import { useLayoutEffect, useRef, useState, type KeyboardEvent } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { countText, questionShapeText, routeTypeText } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import type { PlanCell } from "@/types"
import { TermText } from "../v2/shell/Term"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { ForecastParts } from "./PlanForecast"
import { LEGEND_BADGE, LEGEND_LEVEL } from "./forecast-reason-copy"
import {
  ALSO_LEAD_TEXT, GRID_EXPLAINER_TEXT, READ_ONLY_TEXT, codeOf, slotKey, type PlanSelection,
} from "./plan-view"

export const OTHER_ASSETS_TEXT = "All other assets"
export const NOT_ITEMISED_TEXT = "(not itemised)"

type Row = PlanSelection["rows"][number]
// Bound layout work to 60 inputs for the usual five shapes. Jump still reaches any asset directly.
const PAGE_SIZE = 12

interface CoverageProps {
  selection: PlanSelection
  changed?: ReadonlySet<string>
  highlighted: (cell: PlanCell) => boolean
  disabled: boolean
  onEdit: (indexes: number[], text: string) => void
  onReturn: () => void
  showAll: boolean
  onShowAll: () => void
  /** On small screens the same inputs edit one row at a time; the picker includes non-itemised rows. */
  single: boolean
  selectedRow: string | null
  onSelectRow: (row: string) => void
}

function RowLabel({ row }: { row: Row }) {
  return (
    <>
      <span className="block wrap-anywhere text-primary">{row.name}</span>
      <span className={cn("block wrap-anywhere text-muted", TYPE.small)}>{row.sub}</span>
    </>
  )
}

/** Only the layout varies. The asset, shape, Also and read-only slots all use the same edit and validation rules. */
export function PlanCoverage({ selection, changed, highlighted, disabled, onEdit, onReturn, showAll, onShowAll, single, selectedRow, onSelectRow }: CoverageProps) {
  const { cells, rows, itemised, grid, columnTotals, questions, also } = selection
  const rest = showAll ? [] : rows.slice(itemised)
  // Jump, narrow editing and server validation all point at the same asset, even after a resize.
  const target = Math.max(0, rows.findIndex((row) => row.row === selectedRow))
  const selected = rows[target]
  const paged = !single && showAll && rows.length > PAGE_SIZE
  const start = paged ? Math.floor(target / PAGE_SIZE) * PAGE_SIZE : 0
  const visible = rows.slice(start, showAll ? start + PAGE_SIZE : itemised)
  const destination = useRef<HTMLTableCellElement>(null)
  const moveFocus = useRef(false)
  // Arrow keys and type-ahead change a native select immediately. Keep that choice separate from the table page.
  const [choice, setChoice] = useState<string | null>(null)
  const candidate = choice == null ? -1 : rows.findIndex((row) => row.row === choice)
  const jumpTarget = candidate < 0 ? target : candidate
  function jump(index: number) {
    if (!rows[index]) return
    setChoice(null)
    if (index === target) return single ? undefined : destination.current?.focus()
    if (!showAll && index >= itemised) onShowAll()
    moveFocus.current = !single
    onSelectRow(rows[index].row)
  }
  // Some browsers scroll the document on Home/End in a closed native select.
  function selectEdge(event: KeyboardEvent<HTMLSelectElement>) {
    if (event.ctrlKey || event.altKey || event.metaKey || (event.key !== "Home" && event.key !== "End")) return
    event.preventDefault()
    const edge = event.key === "Home" ? 0 : rows.length - 1
    if (single) jump(edge)
    else setChoice(rows[edge].row)
  }
  // Move only for explicit navigation, never while typing or when a check returns.
  useLayoutEffect(() => {
    if (moveFocus.current) destination.current?.focus()
    moveFocus.current = false
  }, [showAll, target])

  const renderCount = (indexes: number[], id: string, label: string, inline = false) => {
    const parts = indexes.map((i) => cells[i])
    const total = parts.reduce((n, c) => n + c.target_count, 0)
    const editable = selection.editable(indexes)
    const error = parts.some(highlighted)
    const applied = parts.some((c) => changed?.has(c.cell_id))
    const prefix = inline ? "g1e-plan-also-" : "g1e-plan-"
    const codes = editable ? "" : [...new Set(parts.map((c) => routeTypeText(codeOf(c.route_type))))].join(" · ")
    return (
      <span
        className={cn(inline ? "inline-flex" : "block", "min-w-0 items-center gap-1 p-1 data-[error=true]:ring-2 data-[error=true]:ring-danger", RADIUS.control)}
        data-testid={`${prefix}${inline ? "cell" : "slot"}-${id}`}
        data-error={error} data-editable={editable} data-changed={applied}
      >
        {editable ? (
          <Input
            type="number" min={0} step={1} inputMode="numeric"
            value={total} disabled={disabled}
            onChange={(e) => onEdit(indexes, e.target.value)}
            onKeyDown={(e) => { if (e.key === "Escape" && !e.nativeEvent.isComposing) onReturn() }}
            aria-label={label}
            aria-invalid={error}
            aria-describedby={error ? "g1e-plan-save-error" : undefined}
            className={cn("h-9 w-20 px-2 tabular-nums", applied && "border-accent bg-accent/10 font-semibold")}
            data-testid={`${prefix}${inline ? "" : "count-"}${id}`}
          />
        ) : (
          <span className={cn("block min-w-0 wrap-anywhere text-muted", TYPE.small)} data-testid={`${prefix}locked-${id}`}>
            <span className="block text-primary" data-testid={`${prefix}locked-count-${id}`}>{total}</span>
            <span className="block">{READ_ONLY_TEXT}</span>
            {codes && <span className="block" data-testid={`${prefix}locked-codes-${id}`}>{codes}</span>}
          </span>
        )}
      </span>
    )
  }

  const renderSlot = (row: Row, shape: string) => {
    const indexes = grid.slots.get(slotKey(row.row, shape))
    if (!indexes) return <span className="text-muted" data-testid="g1e-plan-slot-empty">—</span>
    return renderCount(indexes, `${row.row}-${shape}`, `Target count for ${row.name}, ${questionShapeText(shape)} · ${row.sub}`)
  }

  return (
    <>
      <p className="text-secondary" data-testid="g1e-plan-explainer">{GRID_EXPLAINER_TEXT}</p>
      {!single && rows.length > PAGE_SIZE && (
        <div className="flex min-w-0 flex-wrap items-center gap-2 text-secondary">
          <label htmlFor="g1e-plan-asset-select">Jump to asset</label>
          <select
            id="g1e-plan-asset-select"
            className={cn("h-9 min-w-0 max-w-full border border-default bg-surface px-2 text-primary focus-visible:outline-accent", RADIUS.control)}
            data-testid="g1e-plan-asset-select"
            value={jumpTarget}
            onKeyDown={selectEdge}
            onChange={(event) => setChoice(rows[event.target.selectedIndex].row)}
          >
            {rows.map((row, i) => <option key={row.row} value={i}>{row.name} · {row.sub} ({row.count})</option>)}
          </select>
          <Button type="button" variant="secondary" size="sm" onClick={() => jump(jumpTarget)} data-testid="g1e-plan-asset-jump">Jump</Button>
          <span role="status" className={TYPE.small}>{start + 1}–{start + visible.length} of {rows.length} · totals include all assets</span>
        </div>
      )}
      {single && selected ? (
        <div className="min-w-0 space-y-2" data-testid="g1e-plan-grid">
          <select
            aria-label="Asset to adjust"
            className={cn("h-10 w-full min-w-0 border border-default bg-surface px-2 text-primary focus-visible:outline-accent", RADIUS.control)}
            data-testid="g1e-plan-asset-select"
            value={target}
            onKeyDown={selectEdge}
            onChange={(event) => jump(event.target.selectedIndex)}
          >
            {rows.map((row, i) => <option key={row.row} value={i}>{row.name} · {row.sub} ({row.count})</option>)}
          </select>
          <fieldset key={selected.row} className="min-w-0" data-testid="g1e-plan-row">
            <legend className="max-w-full" data-testid="g1e-plan-row-asset"><RowLabel row={selected} /></legend>
            <div className={cn("flex flex-wrap items-center justify-between gap-2 py-1 text-secondary", TYPE.small)}>
              <span>This row: <span data-testid="g1e-plan-row-total">{selected.count}</span></span>
              <span>All rows: <span data-testid="g1e-plan-total">{questions}</span></span>
            </div>
            {grid.columns.map(({ key, shape }) => (
              <div key={key} className="flex min-w-0 flex-wrap items-center justify-between gap-1 border-t border-default py-1">
                <span className="min-w-0 wrap-anywhere">
                  <span data-testid="g1e-plan-column"><TermText>{questionShapeText(shape)}</TermText></span>
                  <span className={cn("block text-muted", TYPE.small)}>All rows: <span data-testid="g1e-plan-column-total">{countText(columnTotals.get(key))}</span></span>
                </span>
                {renderSlot(selected, key)}
              </div>
            ))}
            <p className={TYPE.h4} data-testid="g1e-plan-key-column"><TermText>Ground truth</TermText></p>
            <div className="space-y-1" data-testid="g1e-plan-row-key"><ForecastParts parts={selected.parts} row /></div>
          </fieldset>
        </div>
      ) : (
        <Table className={cn("text-primary [&_td]:px-2 [&_td]:py-2 [&_th]:px-2", TYPE.table)} aria-label="Questions by asset and shape" data-testid="g1e-plan-grid">
          <TableHeader>
            <TableRow>
              <TableHead scope="col">Asset</TableHead>
              <TableHead scope="col" className="text-right" data-testid="g1e-plan-total-column">Total</TableHead>
              {grid.columns.map(({ key, shape }) => (
                <TableHead key={key} scope="col" className="text-center" data-testid="g1e-plan-column">
                  <TermText>{questionShapeText(shape)}</TermText>
                </TableHead>
              ))}
              <TableHead scope="col" data-testid="g1e-plan-key-column"><TermText>Ground truth</TermText></TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {visible.map((row, i) => (
              <TableRow key={row.row} data-testid="g1e-plan-row">
                <TableHead scope="row" className="min-w-0 max-w-[16rem] scroll-mt-20 py-2 focus-visible:outline-accent" data-testid="g1e-plan-row-asset"
                  ref={i + start === target ? destination : undefined} tabIndex={-1}>
                  <RowLabel row={row} />
                </TableHead>
                <TableCell className="text-right tabular-nums" data-testid="g1e-plan-row-total">{row.count}</TableCell>
                {grid.columns.map(({ key }) => (
                  <TableCell key={key} className="text-center">{renderSlot(row, key)}</TableCell>
                ))}
                <TableCell className="min-w-36 max-w-64 space-y-1 wrap-anywhere" data-testid="g1e-plan-row-key">
                  <ForecastParts parts={row.parts} row />
                </TableCell>
              </TableRow>
            ))}
            {rest.length > 0 && (
              <TableRow data-testid="g1e-plan-other-row">
                <TableHead scope="row" className="text-primary">{OTHER_ASSETS_TEXT} ({rest.length})</TableHead>
                <TableCell className="text-right tabular-nums" data-testid="g1e-plan-other-total">{rest.reduce((n, row) => n + row.count, 0)}</TableCell>
                <TableCell className="text-muted" colSpan={grid.columns.length + 1}>
                  {NOT_ITEMISED_TEXT}{" "}
                  <Button variant="link" size="sm" className="px-0" onClick={() => jump(itemised)} data-testid="g1e-plan-show-all">Show them</Button>
                </TableCell>
              </TableRow>
            )}
            <TableRow className="font-semibold tabular-nums" data-testid="g1e-plan-total-row">
              <TableHead scope="row" className="text-primary">Total</TableHead>
              <TableCell className="text-right" data-testid="g1e-plan-total">{questions}</TableCell>
              {grid.columns.map(({ key }) => (
                <TableCell key={key} className="text-center" data-testid="g1e-plan-column-total">{countText(columnTotals.get(key))}</TableCell>
              ))}
              <TableCell />
            </TableRow>
          </TableBody>
        </Table>
      )}
      {paged && (
        <div className="flex flex-wrap items-center justify-end gap-2">
          <Button variant="secondary" size="sm" disabled={start === 0} onClick={() => jump(start - PAGE_SIZE)}>Previous assets</Button>
          <Button variant="secondary" size="sm" disabled={start + PAGE_SIZE >= rows.length} onClick={() => jump(start + PAGE_SIZE)}>Next assets</Button>
        </div>
      )}
      <p className="flex min-w-0 flex-wrap items-center gap-y-1 text-secondary" data-testid="g1e-plan-also">
        <span>{ALSO_LEAD_TEXT}</span>
        {also.map((kind, i) => (
          <span key={kind.route} className="inline-flex min-w-0 flex-wrap items-center gap-1">
            <span>{i === 0 ? " " : " · "}</span>
            <TermText>{kind.label}</TermText>
            {renderCount(kind.indexes, kind.route, `${kind.label} questions planned`, true)}
          </span>
        ))}
      </p>
      <dl className={cn("grid gap-1 text-secondary", TYPE.small)} data-testid="g1e-plan-legend">
        <div className="flex flex-wrap gap-x-2"><dt className="text-primary">{LEGEND_BADGE.term}</dt><dd>{LEGEND_BADGE.text}</dd></div>
        <div className="flex flex-wrap gap-x-2"><dt className="text-primary">{LEGEND_LEVEL.term}</dt><dd>{LEGEND_LEVEL.text}</dd></div>
      </dl>
      {rows.length > itemised && (
        <Button variant="link" size="sm" className="px-0" onClick={onReturn} aria-keyshortcuts="Escape">
          Back to plan summary
        </Button>
      )}
    </>
  )
}
