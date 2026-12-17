---
sidebar_position: 10
description: "Prepare a benchmark with the assistant, ask Genie One as yourself, run a saved version as a group and review the results."
---

# The Chat face

Genie One Eval has two tabs on one core: **Benchmarks** and **Write in Chat**. Their toggle on the Genie One Eval page switches between them; the **How it works** link beside the toggle opens the **Genie One Eval** tab of **How It Works**, which explains both. Both read and write through the same routes, so anything the chat creates opens in Screens, and the reverse.

Check who will receive your question. **Send to assistant** helps you write a **draft benchmark**. **Ask Genie One** asks a question live with your access. A **Re-run** asks the saved version's questions as the run's asking group. The optional **Eval Advisor** explains a saved result. A reply from one doesn't change who gets your next message.

## The conversation

**Write in Chat** has its own composer, conversation and workspace. It shares the agent loop with **Create Agent**, whose chat controls and behavior are unchanged.

- **Start.** Type a question or select **Use example** to put editable text in the box. It doesn't send. **Upload CSV** imports questions when you select a file. **Add to a benchmark** opens the picker for benchmarks written in Chat or uploaded from CSV.
- **Choose the assistant model** before your first message. The picker uses `GET /api/models` and locks for the session. **Session model** means the exact name isn't available on return. Start a new chat to change models. This choice doesn't change Genie One, the judges or the Advisor.
- **Send to assistant.** The box grows as you type and shows a count near 2,000 characters. With a mouse or trackpad, **Enter** sends when Send is available and **Shift+Enter** adds a line. On touch screens, **Enter** adds a line. Finishing text composition doesn't send. You can type during a reply; nothing queues for automatic sending.
- **While you wait.** Your message and a progress label such as **Thinking…** appear together. The reply or a recovery message takes the label's place. This acknowledges your input, not a completed edit. Screen readers announce a finished reply or failure, not each word or the restored conversation.
- **Activity.** Expand consecutive routine reads to see the steps in order. A check marks a confirmed result, such as how many runs were found. Open a step for its purpose, not its raw inputs or output. Decisions, warnings and refusals stay visible. A suggested answer above the composer **sends** its text to the assistant when selected.
- **Edit and copy.** **Edit** on your last message fills the box for a new send. If you have different unsent text, choose **Replace** or **Cancel**. It doesn't revise the earlier turn or undo a draft edit. Copy a completed reply to get the original text, including Markdown. If copying fails, use **Select text**.
- **Read at your pace.** Sending brings your question into view once, with room for the reply. As the answer grows, the pane keeps your reading position instead of following the last line. Use **Jump to latest** to catch up or **Outline** after six messages of your own to return to an earlier question.
- **Workspace.** On wide screens the first draft questions can appear alongside the chat. Drag the divider or focus it and use the arrow keys to resize it. On smaller screens open **Show draft**. With a run linked, **Show workspace** reopens **Benchmark** or **Fixes**. Hiding it keeps your edits. The toggle shows the question count and any known saved version, unsaved changes or exclusions.

### What changed?

An offer in a message isn't a receipt. Check the named question, draft revision, benchmark, version or run before pressing its button. These actions use the same routes as the panel. An offer that no longer matches the draft or fix can become a status message instead.

- **Draft changes.** For an assistant addition or edit, the app checks the returned draft against a fresh read. A matching receipt can show the questions added, how many lack an expected answer or facts, or **Before** and **After** for a changed question or expected answer. **Review question** or **Review questions** opens and highlights the matching rows while that revision is current. If the change can't be matched, check the current draft. Returning to a chat doesn't reconstruct a comparison from the assistant's words.
- **Save and Run.** Save waits for pending reviews and checks the draft again. Look for the version saved and any skipped questions. **Run started** confirms a start, not a finished result. **Open in Benchmarks** opens the run without starting another.
- **Fixes.** **Mark applied** records your change for every fix grouped on the card. It neither makes the change nor verifies improvement. **Retest now** opens the retest dialog for review; only starting the retest requests a run.

### Stop, reconnect or return

**Stop assistant** ends the authoring stream. With focus in the desktop composer, **Escape** also requests Stop. Dismissing a menu or closing a workspace sheet isn't a cancellation. Stopping the assistant doesn't undo an edit or cancel a live ask or a benchmark run.

After 45 seconds without an event or heartbeat, Write treats the stream as dropped. With a session it can reconnect. **Retry** on a failed turn sends the message and remaining updates again, omitting a rejected update where possible. Retrying a panel notification doesn't repeat the button's action. If the session ended mid-turn, Retry starts a new session with the draft.

**Not confirmed** means the operation might have finished. Before repeating an edit or CSV import, check the draft. Use **Reload draft** if the latest changes aren't visible. For a save, check the latest benchmark version; for a run, check **Runs**; for a partially confirmed change, check **Fixes**. Don't infer that nothing happened from a lost connection.

**Recent chats** reopens earlier authoring sessions while they last. On return, the app reads the session, draft, linked run and saved version. **Retry** on a failed restore repeats the read. A matching live answer can come from this tab or be read by its recorded reference, without asking again. A changed question doesn't inherit the old wording's answer. Unsent composer text isn't saved with the session.

## Who can use it

**Write in Chat** is available to a workspace admin or a member of the evaluation group (`GENIE_ONE_EVAL_GROUP`). With the feature flag off, every Chat route answers 404; without Eval access, 403. Both answers come before the request body is read. A chat session belongs to the person who started it: anyone else gets 404, as for a session that doesn't exist. Sessions expire after an hour. The Advisor has [additional access requirements](./guide/permissions-and-setup.md#what-the-advisor-needs-at-startup).

## The draft benchmark

- **Adding questions.** Tell the assistant your questions. It can add up to five in one step or edit a draft question. For a larger batch or a removal, review the list or question and use the button to confirm. An expected answer is optional. The assistant can also suggest tables, metric views or Genie Agents you can see and record your picks as expected sources.
- **Expected facts.** For each question the chat may propose facts that a right answer must contain. Each one shows in the panel with a **Confirm** button. The chat never sets a fact itself. Only a number, or an exact value in double quotes, can be checked; the draft refuses any other fact, and the panel says why.
- **Expected sources.** A question's expected sources show under it, by name (a Genie Agent's name, say, not its ID), with the ref on hover. The chat and **Fix sources** keep each asset's name (`DraftSource.name`, api 1.108). The ref stays the source's identity.
- **Per-persona expectations** (api 1.114). When a question has a persona's own expectation (set in the question workspace), the panel lists it under the question: the persona, whether it should answer, answer in part or refuse, and what it overrides. Chat shows them only; editing them waits on the persona design.
- **Expected tools** (TL1, api 1.112). A question can also expect tools: the tools, skills or MCP servers a right answer must use. The **Tools** check (`right_tool`) grades each answer for them, beside Sources, and the run's answers show it. Under each question, **Add expected tools** (or **Edit tools**) opens its editor: type a name as Genie One's trace records it (a tool or skill by its tool name, an MCP server by its service name), pick its kind, and **Add**, or **Remove** one. Each change is one draft edit with the whole list, and removing the last clears them. The editor offers the tools seen in your runs as you type (`GET /tools-seen`, api 1.115): each seen tool as a tool, and its service as an MCP server. Change the kind before adding when it's a skill. The chat records tools you name with `set_expected_tools`. A tool shows by its display name, with its name on hover.
- **Edits from two places.** Every edit names the revision it read. If the draft changed in the meantime (you confirmed a fact while the chat was editing, say), the edit is refused, the panel re-reads the draft, and the chat reads it again before changing anything. Nothing is overwritten.
- **Storage.** Drafts are kept in Lakebase, and only their owner can read or edit them. Without Lakebase, the panel says drafts need it, and nothing is kept.

## Save and Re-run are your buttons

The authoring assistant can edit the draft, but only you can save a benchmark version or start a run. You can try a draft question live before you save it.

- **Save** writes a benchmark version as an MLflow dataset. Check the destination in the workspace. You can name a new benchmark or, where offered, change the destination before saving. Switching benchmarks replaces the original questions and keeps your additions. Expand the exclusions to see which questions still need corrections. A conversation counts once even if several turns need facts. **Open the benchmark** opens the version written.
- **Questions from a CSV file.** The composer's paperclip adds a CSV's questions to the draft (`POST /question-sets/drafts/{id}/csv`, api 1.99). Its columns are `question`, plus optional `expected_answer`, `expected_sources` (`;`-separated `kind:ref`, or a bare `catalog.schema.table`) and `expected_tools` (`;`-separated `kind:name`, the kind `mcp`, `skill` or `tool`; api 1.112). With no draft yet, one is opened first. Check the import summary, refused rows and **Review draft** before saving. A file that's too big (over 1 MB or 500 rows), not UTF-8, empty, or missing the `question` column is refused whole. Importing doesn't save a version.
- **Keeping a Right answer.** For a new draft question, recording your verdict and keeping the expected answer, sources and tools are separate steps. Check the message under the answer for what was kept or left out. A question marked **Wrong** that still needs a fact is left out of the saved version until you supply it.
- **Re-run version … once** becomes available after the panel confirms that the saved version has at least one graded question (a Right answer kept). If the version can't be checked, **Retry** reads it again. Check the asking group before starting. The app submits the run through `POST /runs`; Genie One answers as the asking group. Later draft edits aren't included. This doesn't schedule recurring runs or calibrate the judges.
- **Its results.** Compare the **AI verdict** with **Your verdict**. Where the run records a saved grade and a disagreement (`saved_grade`, `disagrees`), the card shows them. Reviewing an answer later doesn't rewrite the run's score.
- **Ask again live.** Each question the saved version holds offers **Ask again live** in the panel: the live card, for that question. Its saved grade stays the ground truth: Right or Wrong there records your verdict on that answer only, and changes nothing in the draft. A question no saved version holds yet (a CSV's row, say) offers **Try live** instead: its card grades it, as the chat's own card does.
- **Ask again in Chat.** On the latest version's **Questions** tab, this opens a single Chat question in **Write in Chat**. It checks the benchmark, version and question and opens your matching draft, without sending the question or reusing an earlier answer. Choose **Ask Genie One** for a fresh answer. For a completed answer marked **Right**, **Use as ground truth** replaces the draft's expected answer and sources, and updates tools if observed. If the question has facts, choose whether to keep them. This separate action doesn't apply to multi-turn replays. Save the next version to use the change in runs.
- **After saving.** Use **Add questions → Write in Chat** to keep adding to the benchmark. An edit or grade added to the draft after a save is not in that version. **Review draft in Chat** opens the pending draft from Questions; review all the changes before saving. Earlier versions and results stay as they were.
- **How each question is graded.** The panel distinguishes a kept grade from an expected answer you supplied and from a question with no expected answer or facts. A conversation counts as graded only if every turn has a kept Right answer.

The panel tells the chat what happened in short notes. Opening a question from Questions waits for the next turn. Both live-answer notes wait until the answer is stored, so another action can't send a reference to an answer still in progress. If the assistant is still writing, a button that needs a reply waits for that turn to end. The button has already called its route: retrying the notification doesn't repeat the action. Before linking a saved version or a run to your session, the turn checks it: the draft must be yours, the version a benchmark version's dataset, and the run must exist.

## Results

While the run is going, the panel shows its status, how many questions have been graded, and **Open the job run**, polling as Screens does. The agent never polls. It's told the run by its ID when you start it, says it's running, and picks it up when the panel tells it the run has ended. It reads only that run, never "the newest". The agent reads the runs list at most twice a turn. When the run ends, each question shows its result in Screens' words: **Right**, **Wrong**, **Not evaluable**, or **Not asked (run stopped)**. Each also shows the sources Genie One cited, beside the ones you expected. **Open in Benchmarks** switches to Benchmarks on that run's page.

When the agent reads a finished run's results, the chat shows **The run's answers** under its message. Each question has its result in Screens' words, then Genie One's own answer, first. Under it are its sources as the run graded them (api 1.91): missing (expected, not cited), cited, and extra (cited, not expected). Then come its checks, by the names Screens uses ("Checks: Rows pass"). A question asked more than once shows its sources and checks first, then each ask's answer. If the answers can't be read, the card says so and offers **Try again**. Each question's **Open** shows its question workspace in the chat, the one the Run screen opens: ground truth, each answer with the AI verdict and yours, What's wrong, and the question's path. **Previous** and **Next** step through the run's questions, and **Back to the chat** returns to the conversation as it was, with the focus on the Open you pressed. A fix it opens shows in the panel's Fixes, on that run. If the answer wasn't checked, a line says so. Each ask of it shows the sources it cited, and has your own **Right**, **Wrong**, **Fix facts** and **Fix sources**, the same buttons as the live card. A verdict is yours: one per person per answer, as feedback on that answer's MLflow trace (`POST /ask/{run_id}:{question_id}:{repeat}/verdict`, api 1.92). Your current verdict is read back, so a button you pressed before shows pressed. Anyone who can see the run can judge its answers. Each verdict and each sources fix is told to the chat at once.

The chat reads the same results through the same reader Screens uses. When it explains an answer, it names the sources Genie One cited and the ones the question expected, and whether the citation check passed. It never names a source it didn't read from a tool.

## Ask about this run

The [Eval Advisor](./guide/permissions-and-setup.md#the-advisor-on-one-installation), set up by a full install, explains a particular published result, including an earlier version you opened. It doesn't edit your **Write in Chat** draft, apply changes or start runs. The asking group tells you how the benchmark ran. Access to the explanation is checked **as you**.

Check **Whole run**, the selected question, attempt and turn, or the selected fix and retest beside the box. **Back to whole run** clears the selection where available. If the focus changed while you were typing, review the text before choosing **Use this focus**. Starter questions and **Edit** only fill the box. **Enter** adds a line here. Choose **Send** to ask the Advisor (up to 4,000 characters). Opening the panel, following a link and restoring history don't ask the Agent.

Your question appears with **Checking saved results…**. The progress label can change as the Advisor reviews evidence and the app verifies the explanation. The app displays a complete reply, not the Agent's streaming text. **This run** gives recorded findings; **What to check** suggests the next step. **From saved results** lists sources. A numbered source is a link only when the app can connect it to that exact destination. **Read original** shows the full reply. **Suggested wording · Not applied** is text you can copy, not a change to the benchmark.

The Agent selects a supported question type and evidence references. The app checks those references and supplies the counts, verdicts and links. A guide citation must match a retrieved section of the approved guide revision, its content hash and the run's policy. It can't establish what happened in your run. A partial run or unknown fix count limits what the Advisor can explain. If verification fails, use **View evidence** when offered or return to the saved results.

Question numbers follow the run's question list, even if the review queue is shorter. From the whole run, ask about **Question 2** or **Q2** to narrow the evidence to that question. When both questions in a two-question run need review and the last verified reply identified one, you can ask **What about the other one?** The app checks the previous reply again and selects the other finding. It won't switch away from an open question or fix based on your message. If the reference is ambiguous, open the question you mean.

### Returning to a review

Workbench keeps up to 12 completed questions per review. Each question goes to the Agent independently, without the prior messages. **New review** starts a separate thread; it doesn't delete upstream history. A change of run, published revision or asker doesn't carry the conversation across.

On an eligible reopen or **Back to review**, the app uses the in-memory return information to read the session again. It checks the entire ordered conversation and the current viewer's access before showing earlier replies or reopening a linked destination. If the same link is no longer available, inspect the refreshed review. **Restore review** retries an interrupted read, not a send. Returning can restore your reading position and unsent text; don't rely on a page reload to recover them.

### Stopping an Advisor question

**Stop** requests cancellation of that turn. If pressed before the session is acknowledged, it waits up to 15 seconds for the acknowledgement. **Stopping…** isn't confirmation. Only **Stopped** confirms cancellation. In the Advisor, **Escape** closes the panel. Closing the panel or losing the stream doesn't cancel the request or establish that billing stopped.

If the request may still be running or already finished, use **Check status** when a session is known. This reads the saved session without sending another question. Without a confirmed session, return to saved results and don't resend while the outcome is unknown. **Send again** is offered for an explicit rate-limit refusal before acknowledgement, not for an uncertain send.

## Asking Genie One live (Chat 3)

A draft question can be asked of Genie One straight from the chat, **as you**: Genie One answers with your access (`POST /api/genie-one-eval/ask/live`, api 1.90). For a question you're writing, this comes first, before any run and before its sources are asked: the first question you add gets its card under the agent's reply at once (`add_questions` offers it), and the agent offers any other with `offer_try`. Before the first card, the agent says what asking as you means. The card says it too: Genie One keeps the question in your Genie One history, and a later run of the set as you is then marked as possibly influenced. Nothing is asked until you press **Ask Genie One**. If you've asked the question before, the card says so above the answer. A chat's asks share one interactive run, which no Screens figure or list counts.

- **The answer streams in.** Genie One's working notes show first, each replaced as it changes. The final answer then replaces them; the notes fold into "How Genie One worked it out". Each source shows as Genie One cites it, once. A citation that names no source isn't shown. When available, **Open in Genie One** opens the original thread without asking again. **Ask a follow-up** opens a separate field for Genie One as you, in that thread. The main box still talks to the authoring assistant. **Ask again** requests a new answer.
- **Your verdict.** **Right** and **Wrong** record your verdict on that answer, as feedback on its MLflow trace (`POST /ask/{observation_ref}/verdict`). Pressing the same one again records nothing new. If MLflow can't take it, the card says so, and you can press again. If recording isn't available for that answer yet (its trace is missing), the card says so and offers **Ask again** for a new answer.
- **Your corrections.**
  - **Fix sources** lets you tick the sources a right answer should cite, from the question's expected sources and the ones Genie One cited.
  - **Fix facts** adds the value a right answer must contain.

  Each is one edit to the draft question, so saving the set makes it part of a benchmark version.
- **Only you press these.** The agent has no tool that asks Genie One live, records a verdict or corrects a question.

## Fixes

The **Fixes** card is the Screens fix list: a run's proposed fixes by owner, then lever, with **Mark applied** and **Retest**, and what changed against the baseline. The chat can read runs, fixes and changes and explain them. Marking a fix applied and retesting stay your buttons, in the list or in the chat's message. When you retest from the list, the chat is told.

If the ground truth looks wrong, check it with the benchmark's author before changing Genie One. Chat can offer to edit the draft's question or expected answer. For a generated question scored by a calculation, changing the expected answer doesn't replace that calculation or change a past score.

## One vocabulary with the Screens (chat-3u)

Every term Chat shares with the Screens is the Screens' word. Where they keep it as a constant, Chat imports it: `NOT_GRADED_TEXT`, `GRADED_BY_YOU_TEXT` and `UPLOAD_CSV_TEXT` from `v2/benchmarks/benchmarks-view`, and the `SavedGrade` component and `PERSONA_EXPECT_WORDS` from the question workspace's side. Changed in Chat: "question set" became **benchmark** (the composer, the panel's title, the agent's prompt and its notes); "Judges" became **AI verdict** and "Your grade" **Your verdict** (the workspace's columns); "Graded Right" became **Right, graded by you**; "Expected:" became **Expected answer:**; and "Add questions from a CSV" became **Upload a CSV**.

Where the two faces still differ, and which word to keep:

| Chat | Screens | Keep | Why |
|---|---|---|---|
| **Re-run version … once** | **Run benchmark** | Both | Chat checks the saved version for a kept grade before offering a single re-run. |
| **Fix facts**, **Fix sources** | **Edit the ground truth** | Both | Chat's act on one answer, field by field; the Screens' editor edits the whole ground truth |
| **Wrong, graded by you** | (no word: a version keeps only Right answers as graded) | Chat's | A Wrong grade waits for, or has, its facts; the Screens could show it the same way |
| **Expected answer**, **Expected sources**, **Expected tools** | the same words, as literals in `QuestionWorkspace` | The Screens' | One exported map in lane Q would make them one source; Chat says the same words until then |
| **Checks: Rows pass** (the shared `checkLabel`) | **Answer: Pass** (the workspace's checks) | The workspace's | The rows check is the answer check under HG1; the shared label should say **Answer** too (lane Q's or the lib's) |
| **Your draft benchmark** | (no draft in the Screens) | Chat's | The draft is the benchmark before its first version |

## Demo gaps (chat-3t)

These are historical notes from the 5 December demo, not the current labels, re-run threshold or availability. See [Save and Re-run](#save-and-re-run-are-your-buttons) for the current behavior.

| # | Gap | Why it matters for the demo | Size | State |
|---|---|---|---|---|
| 1 | A typed question's live answer came only after the agent searched for its sources and offered choices | Walk step A2 expects the answer to stream next; two turns of source-picking first felt stuck | S | Built: `add_questions` offers the first new question's live card itself; sources are asked after the answer |
| 2 | The panel said "No facts yet" on every question and never showed how one was graded | Under HG1 your grade is the ground truth, and the re-run waits for 5 graded; the demo has to show which are | S | Built: "Graded Right" or "Graded Wrong" per question; facts show only when there are some |
| 3 | A CSV's questions couldn't be tried live until the set was saved | Walk step A5 adds questions by CSV; grading them meant asking the agent one by one | S | Built: **Try live** on any question no saved version holds |
| 4 | Nothing in Chat leads to the saved benchmark in Screens | Walk step A7 opens Benchmarks next; the panel offers no way there | S | Needs the page to pass an opener for a benchmark, like `onOpenRun` (the lead's `GenieOneEval.tsx`) |
| 5 | A new benchmark is always named "Chat questions" | Walk step A7 finds it in the Benchmarks list by name | M | Needs a name at the first save (the drafts core) |
| 6 | Several questions added at once offer only the first's live card | A pasted list of questions shows one card | S | The agent offers the rest with `offer_try`; the panel's Try live covers each |

## How it's built

- **The agent loop.** The chat runs on the shared agent runtime (`backend/services/agent_runtime/`), the same loop as Create Agent. Each request is one LLM round plus one tool batch, streamed as server-sent events; `done.needs_continuation` tells the client to open the next round. A tool that awaits the Lakebase pool runs on the request's own event loop; any other tool runs in a worker thread.
- **Routes.** These are in `openapi.yaml` (api 1.86):
  - `POST /api/genie-one-eval/chat/turn` streams one round, carrying the panel's notes.
  - `GET` and `DELETE /api/genie-one-eval/chat/sessions/{session_id}` read and delete a session.
  - The draft routes (`/api/genie-one-eval/question-sets/drafts`) and `POST /runs` are shared with Screens.
- **The chat's own events.** Besides the runtime's events, a turn can send three of its own:
  - `draft_changed`: the panel re-reads the draft.
  - `confirm`: the panel shows the line asking for Save or Run.
  - `run_linked`: the panel follows that run.
- **What the agent can do.**
  - Read only: `list_runs`, `run_results`, `run_fixes`, `run_changes`, and `read_draft`.
  - Edit the draft: `add_questions` (confirmation for more than five), `edit_question`, `set_expected_sources`, `set_expected_tools`. `remove_question` offers a confirmation; only the user's button removes the question.
  - Ask the user: `propose_facts`, `ask_to_save`, and `offer_choices` (which ends the turn, so you answer first).
  - Offer a button: `offer_action` (Open in Screens for a run; Mark applied or Retest now for a fix). It checks the run, and the fix's state, through the readers Screens' routes use. It refuses a button the panel wouldn't show for that state, and any button for a benchmark fix.
  - Suggest sources: `suggest_sources`, which reads what you can pick, as you, through the scope picker's reader. A name you type (`main`, `main.sales`, `main.sales.orders`) is looked up whole, never split into words. A catalog gives its schemas to look into, a schema its tables, views and metric views, and a full name that asset. It's offered only once the sources-first part is on.
  - None of its tools saves, runs, marks a fix applied or retests.
- **Read limits.** `list_runs` and `suggest_sources` can each run at most twice per turn. The shared loop stops calling a tool for that turn after an upstream failure.
- **Code.** The backend is `backend/routers/genie_one_eval_chat.py` and `backend/services/genie_one_eval_chat/`. The Eval frontend uses `chat/` for authoring, `v2/benchmark-home/` for the Advisor and `assistant/` for conversation and workspace components, all under `frontend/src/components/genie-one-eval/`.

### Advisor reply format (API 1.226)

The review routes are separate from authoring. On `POST /api/genie-one-eval/chat/review/turn` and `GET /api/genie-one-eval/chat/review/sessions/{session_id}`, send exactly one `Genie-One-Eval-Reply-Format: blocks-v1` header to request structured replies. Missing, repeated, combined or unknown values leave the legacy response unchanged. Responses use `Cache-Control: no-store` and vary by this header. Cancellation uses `POST /api/genie-one-eval/chat/review/sessions/{session_id}/turns/{turn_id}/cancel` without format negotiation.

`blocks` is optional even with opt-in. It's a response-only rendering of the same authorized facts as `content`, not stored history or a new inference. Each `this_run` line cites evidence on that reply. An optional `next.binding` pairs a cited handle with one exact existing destination. Never infer a link from the wording or array order. Accept a valid legacy reply without a second POST. Reject unsolicited, null, malformed or unknown extensions rather than falling back to the text. For a streamed answer wait for the matching completed `done` event and a clean end of stream.
