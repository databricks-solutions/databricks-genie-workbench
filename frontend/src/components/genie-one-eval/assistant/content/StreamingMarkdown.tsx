import { Component, lazy, memo, Suspense } from "react"

// The composer already preloads v2/Markdown on focus/send. Load the Write-only adapter
// and the same renderer module only when there are actual assistant words to display.
const MarkdownBlocks = lazy(() => import("./MarkdownBlocks"))

interface ReplyProps {
  text: string
  streaming: boolean
}

// One boundary per message: a bad chunk or a render exception must not take down
// other turns, the composer, or Copy. The fallback always follows the latest original.
class ReplyBoundary extends Component<ReplyProps> {
  state = { failed: false }

  static getDerivedStateFromError() {
    return { failed: true }
  }

  render() {
    const fallback = <div className="prose prose-chat max-w-none wrap-anywhere whitespace-pre-wrap select-text text-primary">
      {this.props.text}
    </div>
    if (this.state.failed) return fallback
    return <Suspense fallback={fallback}><MarkdownBlocks {...this.props} /></Suspense>
  }
}

export const StreamingMarkdown = memo(ReplyBoundary)
