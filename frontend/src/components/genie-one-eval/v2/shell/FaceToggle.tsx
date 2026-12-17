/**
 * Genie One Eval's Chat | Screens toggle (charter C1), in the header: the same tab row as the scope's tabs,
 * with the shared tab look and type tokens.
 */
import { FACES, FACE_FULL_NAME, FACE_LABEL, type Face } from "./face-preference"
import { TYPE, tabClass } from "./visual-tokens"
import { cn } from "@/lib/utils"

export function FaceToggle({ face, onSelect }: { face: Face; onSelect: (face: Face) => void }) {
  return (
    <div role="tablist" aria-label="Genie One Eval face" className="flex flex-wrap gap-1 border-b border-default" data-testid="g1e-face-toggle">
      {FACES.map((f) => (
        <button
          key={f}
          type="button"
          role="tab"
          id={`g1e-face-${f}-tab`}
          aria-label={FACE_FULL_NAME[f]}
          aria-selected={face === f}
          tabIndex={face === f ? 0 : -1}
          className={cn(tabClass(face === f), TYPE.body)}
          onClick={() => onSelect(f)}
          data-testid={`g1e-face-${f}`}
        >
          {FACE_LABEL[f]}
        </button>
      ))}
    </div>
  )
}
