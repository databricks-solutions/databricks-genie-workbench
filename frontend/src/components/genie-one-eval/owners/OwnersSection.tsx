/**
 * A scope's owners, on its Settings tab (the coordinator's Owners change). Setup has no Owners panel: owners
 * matter per scope. The section lists the scope's owners list and its benchmark creator, each with where it comes from
 * ("(owners list)", "(benchmark creator)"; "you" for the signed-in person), from the owner resolution the scope already
 * has. It reads nothing new. Domain owners aren't shown on any screen (the guide's permissions page says why).
 */
import { cn } from "@/lib/utils"
import { Card } from "../v2/shell/visual"
import { TYPE } from "../v2/shell/visual-tokens"
import { useMe } from "../v2/shell/useMe"
import { OWNERS_LIST_EMPTY_TEXT, OWNERS_PURPOSE_TEXT } from "./owners-copy"

/** The scope's owners list and its benchmark creator, from the scope's own record. */
export interface OwnersScope {
  owners: readonly string[]
  createdBy: string
}

export function OwnersSection({ scope }: { scope: OwnersScope }) {
  const me = useMe()
  const creator = scope.createdBy
  const creatorLabel = me != null && creator.trim().toLowerCase() === me.trim().toLowerCase() ? "you" : creator
  return (
    <Card className="space-y-3 p-4" data-testid="g1e-owners">
      <h2 className={TYPE.h3}>Owners</h2>
      <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-owners-purpose">{OWNERS_PURPOSE_TEXT}</p>
      <ul className="space-y-1" data-testid="g1e-owners-list">
        {scope.owners.map((owner) => (
          <li key={owner} className="text-sm text-primary" data-testid="g1e-owner-scope-entry">{`${owner} (owners list)`}</li>
        ))}
        <li className="text-sm text-primary" data-testid="g1e-owner-scope-entry">{`${creatorLabel} (benchmark creator)`}</li>
      </ul>
      {scope.owners.length === 0 && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-owners-list-empty">{OWNERS_LIST_EMPTY_TEXT}</p>
      )}
    </Card>
  )
}
