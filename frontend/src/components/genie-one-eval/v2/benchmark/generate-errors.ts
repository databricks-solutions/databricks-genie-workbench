/**
 * A generate run's failure codes in plain words, so none reaches a person as a code.
 * - uc 1.46 generate_runs.error, '<phase>: phase_error <ErrorClass>[ <refusal>]': the phase, then the store's refusal
 *   (benchmark 1.37 store_refusals) or the error class.
 * - benchmark 1.38 and 1.40 route_error:<ErrorClass>, wrappers named outer then inner: Exhausted:<class>,
 *   GenerateCallError:<code>, PhraseError:<code>[:<the completer's class>]. The words name the innermost cause.
 * An unknown phase, refusal or class still reads as words, never as itself.
 */

const PHASE_WORDS: Readonly<Record<string, string>> = {
  resolve: "reading the scope", plan: "planning the questions", route: "finding each question's answer",
  phrase: "writing the questions", qualify: "checking the questions", store: "saving the benchmark",
}

const STORE_REFUSAL_WORDS: Readonly<Record<string, string>> = {
  bad_input: "it was given something it couldn't use",
  listed_twice: "two questions had the same ID",
  items_unreadable: "the stored questions couldn't be read",
  recommendations_unreadable: "the scope's answer-key fixes couldn't be read",
  decisions_unreadable: "the scope's review decisions couldn't be read",
  version_written_once: "a later version already exists",
  version_out_of_order: "the version doesn't follow the last one saved",
  carried_changed: "the questions it carries changed while it ran",
  version_holds_other_rows: "the version already holds other questions",
  dataset_unreadable: "the version's dataset couldn't be read",
  dataset_differs: "the version's dataset already exists with other questions",
  items_write_failed: "writing the questions failed",
  changed_under_write: "something else changed the version while it was saved",
  dataset_write_failed: "writing the version's dataset failed",
  empty_version: "no question passed the checks",
}

const PHRASE_WORDS: Readonly<Record<string, string>> = {
  completer_error: "the model call failed",
  unparseable_output: "the model's reply couldn't be read",
  empty_question: "the model wrote no question",
  not_one_question: "the model wrote more than one question",
  too_long: "the model's question was too long",
  key_value_in_question: "the model's question gave away the answer",
  copies_example: "the model copied an example",
}

/** The innermost class's own words. */
const CLASS_WORDS: Readonly<Record<string, string>> = {
  NoText: "the model returned no text",
  Truncated: "the model's reply was cut off",
  Refused: "the model declined to answer",
  ClientUnavailable: "the model endpoint isn't available",
  RateLimitError: "the model was too busy", TooManyRequests: "the service was too busy", ResourceExhausted: "the service was too busy",
  RequestLimitExceeded: "the service was too busy",
  APITimeoutError: "the model call timed out", TimeoutError: "it timed out", DeadlineExceeded: "it timed out", OperationTimeout: "it timed out",
  APIConnectionError: "the connection dropped", ConnectionError: "the connection dropped",
  AuthenticationError: "the sign-in was refused", Unauthenticated: "the sign-in was refused",
  PermissionDeniedError: "permission was refused", PermissionDenied: "permission was refused", PermissionError: "permission was refused",
  BadRequestError: "the model refused the request", BadRequest: "the request was refused", InvalidParameterValue: "the request was refused",
  NotFoundError: "something it needed wasn't found", NotFound: "something it needed wasn't found", ResourceDoesNotExist: "something it needed wasn't found",
  InternalServerError: "the service had an error", InternalError: "the service had an error", TemporarilyUnavailable: "the service was unavailable",
  SqlError: "its query failed", SqlParseError: "its query couldn't be read", OutsideSchemaError: "its query read outside the scope",
  JSONDecodeError: "a reply couldn't be read", ValidationError: "a reply wasn't in the expected shape",
  IncompleteResult: "a query result came back incomplete",
}
const UNNAMED = "an error we can't name"

/** route_error's class (wrappers outer then inner) in words: the innermost cause, and "after every retry" when exhausted. */
export function errorClassWords(cls: string): string {
  return knownErrorClassWords(cls) ?? UNNAMED
}

/** As errorClassWords, or null when no part of the class is one these words name. */
export function knownErrorClassWords(cls: string): string | null {
  const parts = cls.split(":").filter(Boolean)
  let retried = false
  let words: string | null = null
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i]
    if (part === "Exhausted") { retried = true; continue }
    if (part === "GenerateCallError") {
      if (parts[i + 1] === "exhausted") { retried = true; i++ }
      words ??= "the model call failed"
      continue
    }
    if (part === "PhraseError") {
      const code = parts[i + 1]
      if (code != null) i++
      words = (code && PHRASE_WORDS[code]) || "writing the question failed"
      continue
    }
    if (Object.hasOwn(CLASS_WORDS, part)) words = CLASS_WORDS[part]  // the innermost named cause wins
  }
  if (words == null && !retried) return null
  const base = words ?? "the call failed"
  return retried ? `${base}, after every retry` : base
}

/** A generate run's '<phase>: phase_error <ErrorClass>[ <refusal>]' in words; null when the error isn't of that shape. */
export function phaseErrorWords(error: string | null | undefined): string | null {
  const m = /^\s*([a-z_]+)\s*:\s*phase_error\s+(\S+)(?:\s+(\S+))?/.exec(error ?? "")
  if (m == null) return null
  const [, phase, cls, refusal] = m
  const where = PHASE_WORDS[phase] ?? "one of its steps"
  const why = refusal != null ? STORE_REFUSAL_WORDS[refusal] ?? "it was refused" : errorClassWords(cls)
  return `${why}, while ${where}`
}
