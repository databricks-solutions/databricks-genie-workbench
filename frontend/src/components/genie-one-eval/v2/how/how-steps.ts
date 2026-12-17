/**
 * How it works (v2): two paths that both produce benchmark questions, meeting at the benchmark. Write in Chat is
 * the path the person does by hand (three steps); Benchmark a scope is the automated path (four steps). They meet at the
 * benchmark, and the steps after it (run as the group, grade, results and the path map, fixes, retest) follow once, for
 * both. Each step has a takeaway headline, two or three plain lines, the source of its facts, the miniature that shows its
 * real screen element (miniatures.tsx) and its station on the diagram.
 *
 * The facts are the code's and the decisions': ADR-112 (drafts, keeping a Right answer), ADR-118 (asking as the group,
 * one-time runs, no secret kept), ADR-120 sections 2 and 3 (exact checks first, the fix card), RT-1 (repeatability,
 * the control, the four verdicts), CM-1 (the layer order).
 */

/** A step's track: the chat path, the scope path, the meeting point, or the steps shared after it. */
export type Track = "chat" | "benchmarks" | "meet" | "shared"

export type MiniatureKey =
  | "chat-write" | "chat-answer" | "chat-grade" | "benchmark"
  | "scope" | "plan" | "generate" | "review"
  | "run" | "grade" | "results" | "fixes" | "retest"

export interface HowStep {
  /** A stable key, also the step's testid suffix. */
  id: string
  track: Track
  /** The step's place in reading order, from 1 across both paths and the shared steps. */
  n: number
  /** Its name on the diagram and in the step list. */
  name: string
  /** The takeaway: one sentence, the conclusion the step leads to. */
  headline: string
  /** Two or three plain lines under the headline. */
  lines: readonly string[]
  /** Where the facts come from, for a reader who wants to check them. */
  source: string
  /** The miniature that shows the screen element this step describes. */
  miniature: MiniatureKey
}

export const CHAT_STEPS: readonly HowStep[] = [
  {
    id: "chat-write", track: "chat", n: 1, name: "Write",
    headline: "You write a question in plain words, and it joins your draft at once.",
    lines: [
      "Type the question the way a person would ask it.",
      "The chat adds it to your draft. Nothing is asked of Genie One until you press Ask Genie One.",
    ],
    source: "The first-question card and the draft (chat.md, Asking Genie One live; chat-copy.ts).",
    miniature: "chat-write",
  },
  {
    id: "chat-answer", track: "chat", n: 2, name: "Answer as you",
    headline: "Genie One answers as you, with your own access, and the card says so.",
    lines: [
      "The answer is Genie One's, asked with your access and kept in your Genie One history.",
      "A later run of this benchmark as you is marked as possibly influenced.",
    ],
    source: "LIVE_TITLE and LIVE_FIRST_ASK_TEXT (chat-copy.ts); contamination_for (services/genie_one_eval_live_ask.py).",
    miniature: "chat-answer",
  },
  {
    id: "chat-grade", track: "chat", n: 3, name: "Mark Right or Wrong",
    headline: "You mark each answer Right or Wrong, and a Right answer becomes the expected one.",
    lines: [
      "A Right keeps the answer's sources and tools as the question's expected ones.",
      "A Wrong waits for the facts a right answer must contain before it can be saved.",
    ],
    source: "ACCEPTED_TEXT and NEEDS_FACTS_HINT (chat-copy.ts); ADR-112 (keeping a Right answer).",
    miniature: "chat-grade",
  },
]

export const BENCHMARK_STEPS: readonly HowStep[] = [
  {
    id: "scope", track: "benchmarks", n: 4, name: "Scope",
    headline: "The scope check decides whether there is enough to plan.",
    lines: [
      "Pick the assets Genie One should answer about: tables, metric views, Genie Agents and dashboards.",
      "The check says Ready, Thin or Can't plan, with the reasons, before any question is planned.",
    ],
    source: "The scope check's verdicts, Ready, Thin and Can't plan (scope-copy.ts SCOPE_VERDICT_LABEL; ScopeCheckPanel.tsx).",
    miniature: "scope",
  },
  {
    id: "plan", track: "benchmarks", n: 5, name: "Plan",
    headline: "The plan sets question counts and forecasts what the ground truth will be based on.",
    lines: [
      "Questions are planned per asset, weighted by how often each asset is used.",
      "Ground truth can be Certified, Defined or Inferred. The level describes its source, not whether the answer is right.",
      "The headline score counts Certified and Defined questions that could be checked and weren't held out. Inferred results are shown separately.",
    ],
    source: "plan-view.ts (the default plan); RT-1 (Inferred results are shown separately).",
    miniature: "plan",
  },
  {
    id: "generate", track: "benchmarks", n: 6, name: "Generate",
    headline: "Each question comes with a golden route, and only the questions that qualify are kept to run.",
    lines: [
      "Generation writes a golden route for each question: the path its answer should take.",
      "Each question is checked against the qualification checks, and the ones that qualify are kept.",
    ],
    source: "generate-view.ts; contracts/benchmark.py QUALIFICATION_CHECKS and QUESTION_SOURCES.",
    miniature: "generate",
  },
  {
    id: "review", track: "benchmarks", n: 7, name: "Review",
    headline: "Review sorts every question into one of three sections before anything runs.",
    lines: [
      "Ready to run: these questions are eligible without further approval.",
      "Needs your approval: approve or reject each pattern on the current version. Set aside: these questions won't be asked.",
    ],
    source: "generate-view.ts generatedReviewText (the three sections); BenchmarkPanelAdds.tsx (Approve and Reject pattern).",
    miniature: "review",
  },
]

/** Where the two paths meet: the benchmark both produce questions for. */
export const MEET_STEPS: readonly HowStep[] = [
  {
    id: "benchmark", track: "meet", n: 8, name: "Benchmark",
    headline: "Both paths end at the benchmark: a chat draft saved as a version, and the scope's questions to run.",
    lines: [
      "Save writes the chat draft as the next version of a benchmark; a new one is named at its first save.",
      "Approval lets a question run. It doesn't guarantee the question will be asked or scored.",
      "Your grades and the AI judges' verdicts both count.",
    ],
    source: "chat-copy.ts (Saved as version N of the benchmark); JUDGE-1 (AI verdicts count); generate-view.ts generatedReviewText.",
    miniature: "benchmark",
  },
]

/** The steps after the benchmark, shared by both paths: they run once, for both. */
export const SHARED_STEPS: readonly HowStep[] = [
  {
    id: "run", track: "shared", n: 9, name: "Run as the group",
    headline: "A run asks Genie One as the asking group you chose, and the app keeps no secret for it.",
    lines: [
      "Each run submits one-time job runs as that group, so Genie One answers with the group's access.",
      "The app reads and keeps no secret for the group; each run is recorded against the group that asked.",
    ],
    source: "ADR-118 and group_ask.py: one-time runs as the chosen group, no secret read; GET /groups/check fails closed to membership.",
    miniature: "run",
  },
  {
    id: "grade", track: "shared", n: 10, name: "Grade",
    headline: "Exact checks decide first; an AI judge never overrides an exact check that failed.",
    lines: [
      "Not scored questions don't count toward accuracy. Each scored conversation counts once.",
      "Exact checks come first: for a single answer, the calculation takes priority over expected facts and text.",
      "An AI judge's verdict counts, with its reason shown. An answer that changes with nothing changed is named, not read as a fix's effect.",
    ],
    source: "JUDGE-1 (an AI verdict counts; judge quality is a release test); ADR-120 section 3 (an AI verdict places a cause only with no exact fail); RT-1 (repeatability).",
    miniature: "grade",
  },
  {
    id: "results", track: "shared", n: 11, name: "Results and the path map",
    headline: "Each miss is placed on the layer it came from, in one fixed order, from the domain down to the skill.",
    lines: [
      "The map compares what happened with what should have happened, layer by layer.",
      "The layers, top down: domain, sub-domain, page, Genie Agent or dashboard, metric view, table or view, skill or MCP server.",
    ],
    source: "CM-1, the one fixed layer order (pathmap/map-layers.ts MAP_BANDS); the headline is the Certified-and-Defined score.",
    miniature: "results",
  },
  {
    id: "fixes", track: "shared", n: 12, name: "Fixes",
    headline: "Each verdict gets one cause, one catalogue row, an owner, and a fix card. The app applies nothing.",
    lines: [
      "The check names the cause. The catalogue row for that cause and layer names the fix.",
      "The card gives the owner, or says none was found. You Copy or Download the change, then Mark applied once it is done.",
    ],
    source: "FixCard.tsx (Copy, Download, Mark applied, Retest now; NO_OWNER_CARD_TEXT); recommend/owners.py; ADR-120 sections 2 and 3.",
    miniature: "fixes",
  },
  {
    id: "retest", track: "shared", n: 13, name: "Retest",
    headline: "A retest judges a fix against a control: questions it doesn't touch, asked at the same time.",
    lines: [
      "The control re-asks equally failed questions the fix doesn't touch.",
      "The verdict is Verified, No effect, Worse or Not enough evidence. A must-never-break question that breaks makes it Worse.",
      "You start it with Retest now on a fix you have applied.",
    ],
    source: "RT-1 and verify/verdict.py (the four verdicts, in order); verify/control.py (the control set).",
    miniature: "retest",
  },
]

/** Both paths in reading order, then the meeting point, then the shared steps. */
export const HOW_STEPS: readonly HowStep[] = [...CHAT_STEPS, ...BENCHMARK_STEPS, ...MEET_STEPS, ...SHARED_STEPS]

/** The diagram's geometry, in its own units: Write in Chat on top, Benchmark a scope below, the benchmark hub between, the shared steps to the right. */
export const DIAGRAM = { width: 820, height: 290 } as const

export interface Station { x: number; y: number }

/** The hub: the benchmark both paths meet at. */
export const HUB: Station = { x: 320, y: 150 }

/** Where each step's station sits. */
export const STATIONS: Readonly<Record<string, Station>> = {
  "chat-write": { x: 40, y: 60 },
  "chat-answer": { x: 130, y: 60 },
  "chat-grade": { x: 220, y: 60 },
  benchmark: HUB,
  scope: { x: 40, y: 240 },
  plan: { x: 130, y: 240 },
  generate: { x: 220, y: 240 },
  review: { x: 310, y: 240 },
  run: { x: 420, y: 150 },
  grade: { x: 510, y: 150 },
  results: { x: 600, y: 150 },
  fixes: { x: 690, y: 150 },
  retest: { x: 780, y: 150 },
}

/** The short words on the diagram's stations (the full names are in the step list). */
export const STATION_LABEL: Readonly<Record<string, string>> = {
  "chat-write": "Write", "chat-answer": "Answer", "chat-grade": "Mark", benchmark: "Benchmark",
  scope: "Scope", plan: "Plan", generate: "Generate", review: "Review",
  run: "Run", grade: "Grade", results: "Results", fixes: "Fixes", retest: "Retest",
}
