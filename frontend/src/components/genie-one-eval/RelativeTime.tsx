import { formatAbsolute, formatRelative } from "@/lib/genie-one-eval"

export function RelativeTime({ iso, now }: { iso: string; now?: number }) {
  return <time dateTime={iso} title={formatAbsolute(iso)}>{formatRelative(iso, now)}</time>
}
