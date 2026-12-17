// This is a partition of the original string, not a second Markdown parser. Only cut at a
// blank line which cannot belong to a container. Let Markdown resolve document-wide syntax.
const documentSyntax = /<|]:|\[\^|:citation\[/
const listItem = /^ {0,3}(?:[-+*]|\d{1,9}[.)])(?:[ \t]|$)/
const fenceLine = /^ {0,3}(`{3,}|~{3,})(.*)$/
const linePattern = /[^\r\n]*(?:\r\n?|\n|$)/g

function ranges(text: string) {
  const starts = [0]
  const whole = documentSyntax.test(text)
  const first = text.search(/[^ \r\n\t]/)
  let fence = ""
  let blank = false
  let list = false
  let tableWidth = 0
  let rowStart = -1
  for (const match of text.matchAll(linePattern)) {
    const raw = match[0]
    if (!raw) break
    const line = raw.replace(/[\r\n]+$/, "")
    const marker = fenceLine.exec(line)
    if (fence) {
      if (marker?.[1].startsWith(fence) && !marker[2].trim()) fence = ""
      continue
    }
    if (!/[^ \t]/.test(line)) {
      blank = true
      tableWidth = 0
      continue
    }
    const item = listItem.test(line)
    if (blank && !whole && !/^\s/.test(line) && !(item && list) && match.index > first) {
      starts.push(match.index)
      list = false
    }
    blank = false
    list ||= item
    if (marker && !(marker[1][0] === "`" && marker[2].includes("`"))) {
      fence = marker[1]
      tableWidth = 0
      continue
    }
    const row = line.replace(/^(?: {0,3}>[ \t]?)+/, "")
    if (row.includes("|") && /^[\s:|-]+$/.test(row)) {
      const rules = cells(row)
      if (rules.every((cell) => /^:?-+:?$/.test(cell.trim()))) tableWidth = rules.length
    }
    if (tableWidth && raw === line && cells(row).length < tableWidth) {
      // GFM pads a short final row with empty cells. Keep the actual fragment under the table.
      rowStart = match.index
    }
  }
  return { starts, fence, rowStart }
}

function cells(line: string) {
  return line.trim().replace(/\\\|/g, " ").replace(/^\||\|$/g, "").split("|")
}

function repairInline(text: string) {
  const line = text.slice(text.lastIndexOf("\n") + 1)
  // A nested or indented fence may not start at column zero. Leave ambiguous containers alone.
  if (/`{3,}|~{3,}/.test(text) || /[\\\s]$/.test(line) || /^(?: {4}|\t)/.test(line) || /[[\]<>|]/.test(line)) return text
  const marks = line.match(/\\.|`+|\*+|_+/g)?.filter((m) => m[0] !== "\\") ?? []
  const first = marks[0]
  if (!first || line.endsWith(first)) return text
  // A code span ends only at the same run of backticks. Different runs are literal.
  if (first[0] === "`") {
    return !line.includes("\\`") && !marks.slice(1).includes(first) && !line.endsWith("`") ? text + first : text
  }
  if (marks.length !== 1 || first.length > 2) return text
  const at = line.indexOf(first)
  if (at && !/[\s(]/.test(line[at - 1])) return text
  return /^[\p{L}\p{N}]/u.test(line.slice(at + first.length)) ? text + first : text
}

/** Preserve source line endings and the lack of a final newline. A nested fence or
 * indented block has container syntax in the source: use the renderer's code there. */
export function codePayload(text: string, displayed: string) {
  let fence = ""
  let start = 0
  for (const { 0: raw, index } of text.matchAll(linePattern)) {
    const marker = fenceLine.exec(raw.trimEnd())
    if (!marker) continue
    if (!fence) {
      fence = marker[1]
      start = index + raw.length
    } else if (marker[1].startsWith(fence) && !marker[2]) {
      return sameCode(text.slice(start, index), displayed)
    }
  }
  return fence ? sameCode(text.slice(start), displayed) : displayed
}

function sameCode(raw: string, displayed: string) {
  const normalized = (s: string) => s.replace(/\r\n?/g, "\n").replace(/\n{3,}/g, "\n\n").trimEnd()
  return normalized(raw) === normalized(displayed) ? raw : displayed
}

export function streamingBlocks(text: string, open: boolean) {
  const { starts, fence, rowStart } = ranges(text)
  return starts.map((start, index) => {
    const source = text.slice(start, starts[index + 1])
    const last = index === starts.length - 1
    let markdown = source
    let pending = ""
    // CommonMark itself closes an unfinished fence at EOF. Never touch its contents.
    if (open && last && !fence) {
      const lineStart = source.lastIndexOf("\n") + 1
      // Even a single "/" is enough for GFM to activate a reference elsewhere in the document.
      if (rowStart >= start || /]:[ \t]*(?:\r?\n)?[^\r\n]*$/.test(source)) {
        markdown = source.slice(0, lineStart)
        pending = source.slice(lineStart)
      } else {
        markdown = repairInline(source)
      }
    }
    // Bare URLs have no closing delimiter. Keep autolinks in the open range
    // inactive until that range settles. Never manufacture a destination.
    const partialUrl = open && last && !/\n[ \t]*\r?\n$/.test(markdown) && /(?:https?:\/\/|www\.|@)/i.test(markdown)
    return { start, source, markdown, pending, partialUrl }
  })
}
