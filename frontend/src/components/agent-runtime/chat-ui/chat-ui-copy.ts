/** The shared chat interface's own words. A face's words (its tools, its empty state) are its own. */

export const YOU_LABEL = "You"
export const ASSISTANT_LABEL = "Assistant"
/** Copy is an icon; this is its tooltip. */
export const COPY_TEXT = "Copy"
export const COPY_LABEL = "Copy this message"
export const COPIED_LABEL = "Copied"
export const ERROR_TITLE = "Something went wrong"
export const RETRY_TEXT = "Retry"
export const RETRY_LABEL = "Retry the last message"
export const MESSAGE_LABEL = "Message"
export const SEND_LABEL = "Send message"
export const SEND_TO_ASSISTANT = "Send to assistant"
export const ACTIVITY_LABEL = "Activity"
export const FAILED_STEP_LABEL = "Step failed"
export const STOP_TEXT = "Stop"
export const STOP_LABEL = "Stop streaming"
export const SUGGESTIONS_LABEL = "Suggestions"
export const COMPOSER_HINT = "Enter to send, Shift+Enter for a new line"
/** An opened tool step's two parts. */
export const INPUT_LABEL = "Input"
export const RESULT_LABEL = "Result"
/** chat-3ab: a capped composer's count, once the text is near its limit. */
export const countText = (n: number, max: number) => `${n.toLocaleString("en-US")} of ${max.toLocaleString("en-US")} characters`
