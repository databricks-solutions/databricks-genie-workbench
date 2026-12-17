/**
 * The persona x domain matrix on the run's Overview. Rows are personas,
 * columns are the question set's domains, and the last column is the cross-domain cell of each persona. Each cell
 * shows its value with evaluable and total; a cell with no evaluable question says so, with no percentage.
 */
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { errorMessage } from "@/lib/genie-one-eval"
import type { PersonaMatrix as PersonaMatrixData } from "@/types"
import type { Load } from "../results/useLoad"
import { cn } from "@/lib/utils"
import { Card, DataTable } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import { MATRIX_ACROSS_TEXT, MATRIX_ALL_TEXT, MATRIX_NOT_GRADED_TEXT, MATRIX_TITLE, matrixCellText, matrixRowNote, matrixRowWhy } from "./persona-matrix-view"

interface PersonaMatrixProps {
  load: Load<PersonaMatrixData>
  onRetry: () => void
}

export function PersonaMatrixCard({ load, onRetry }: PersonaMatrixProps) {
  return (
    <Card className="p-5" data-testid="g1e-persona-matrix">
      <h2 className="mb-3 font-semibold text-primary">{MATRIX_TITLE}</h2>
      {load.status === "loading" && <Skeleton className="h-24 w-full" data-testid="g1e-persona-matrix-loading" />}
      {load.status === "error" && (
        <div className="flex flex-wrap items-center gap-3" role="alert" data-testid="g1e-persona-matrix-error">
          <p className="text-danger-foreground">{errorMessage(load.error, "Couldn't load the persona matrix.")}</p>
          <Button variant="secondary" size="sm" onClick={onRetry}>Try again</Button>
        </div>
      )}
      {load.status === "ready" && !load.data.ready && (
        <p className="text-secondary" data-testid="g1e-persona-matrix-pending">{MATRIX_NOT_GRADED_TEXT}</p>
      )}
      {load.status === "ready" && load.data.ready && (
        <div className="overflow-x-auto">
          <DataTable className="w-full text-left" data-testid="g1e-persona-matrix-table">
            <thead>
              <tr className="text-secondary">
                <th scope="col" className="py-2 pr-3 font-medium">Persona</th>
                {/* PX2 (api 1.209): every question the persona asked, so a set with no domains still shows each result */}
                <th scope="col" className="py-2 pr-3 font-medium">{MATRIX_ALL_TEXT}</th>
                {load.data.domains.map((domain) => (
                  <th key={domain} scope="col" className="py-2 pr-3 font-medium">{domain}</th>
                ))}
                <th scope="col" className="py-2 pr-3 font-medium">{MATRIX_ACROSS_TEXT}</th>
              </tr>
            </thead>
            <tbody>
              {load.data.rows.map((row) => {
                const note = matrixRowNote(row)
                const why = matrixRowWhy(row)
                const across = load.data.cross_domain.find((c) => c.persona === row.persona)
                const all = (load.data.overall ?? []).find((c) => c.persona === row.persona)
                return (
                  <tr key={row.persona} className="border-t border-border" data-testid="g1e-persona-matrix-row">
                    <th scope="row" className="py-2 pr-3 font-medium text-primary">
                      {row.persona}
                      {note != null && <span className={cn("block font-normal text-secondary", TYPE.small)}>{note}</span>}
                      {why != null && (
                        <span className={cn("block font-normal text-secondary", TYPE.small)} data-testid="g1e-persona-matrix-why">{why}</span>
                      )}
                    </th>
                    <td className="py-2 pr-3 text-primary" data-testid="g1e-persona-matrix-all">
                      {all != null ? matrixCellText(all) : ""}
                    </td>
                    {row.cells.map((cell) => (
                      <td key={cell.domain ?? "none"} className="py-2 pr-3 text-primary" data-testid="g1e-persona-matrix-cell">
                        {matrixCellText(cell)}
                      </td>
                    ))}
                    <td className="py-2 pr-3 text-primary" data-testid="g1e-persona-matrix-across">
                      {across != null ? matrixCellText(across) : ""}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </DataTable>
        </div>
      )}
    </Card>
  )
}
