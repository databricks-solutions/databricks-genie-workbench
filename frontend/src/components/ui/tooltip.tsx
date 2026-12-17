import * as React from "react"
import { cn } from "@/lib/utils"

interface TooltipProps {
  content: React.ReactNode
  children: React.ReactNode
  side?: "top" | "bottom" | "left" | "right"
  className?: string
  /** The wrapper's classes (default inline-flex), e.g. a full-width block for a list row. */
  wrapperClassName?: string
  defaultOpen?: boolean
}

function Tooltip({ content, children, side = "top", className, wrapperClassName, defaultOpen = false }: TooltipProps) {
  const [show, setShow] = React.useState(defaultOpen)

  const positionClasses = {
    top: "bottom-full left-1/2 -translate-x-1/2 mb-2",
    bottom: "top-full left-1/2 -translate-x-1/2 mt-2",
    left: "right-full top-1/2 -translate-y-1/2 mr-2",
    right: "left-full top-1/2 -translate-y-1/2 ml-2",
  }

  return (
    <div
      className={cn("relative", wrapperClassName ?? "inline-flex")}
      onMouseEnter={() => setShow(true)}
      onMouseLeave={() => setShow(false)}
      onFocus={() => setShow(true)}
      onBlur={() => setShow(false)}
    >
      {children}
      {show && (
        <div
          role="tooltip"
          className={cn(
            "absolute z-50 w-max max-w-xs whitespace-normal rounded-md border border-default bg-surface px-3 py-2 text-left text-xs leading-relaxed text-secondary shadow-lg",
            positionClasses[side],
            className,
          )}
        >
          {content}
        </div>
      )}
    </div>
  )
}

export { Tooltip }
