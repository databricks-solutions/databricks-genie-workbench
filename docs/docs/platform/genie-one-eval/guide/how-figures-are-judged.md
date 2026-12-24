---
sidebar_position: 4
description: "How each figure in Genie One Eval is judged: the exact checks and the MLflow judges, how a question's verdict is decided, how a miss becomes a cause and a fix, and how a retest's verdict is decided."
---

# How each figure is judged

Every figure in a run comes from one of two kinds of check, and the page says which kind a figure is.

- **Exact checks** are code. They compare the answer with the question's ground truth: the rows of its calculation (a reference query), a number or quoted string in the answer, a source that was cited. They give a pass, a fail, or **not evaluable**.
- **AI judges** are yes-or-no or pick-one questions asked of a model through the AI gateway, with MLflow's own judge machinery. A judge's verdict counts wherever its check counts. A judge that couldn't answer reads not evaluable.

**Not evaluable is never a miss.** The check couldn't decide, for example because a reference query failed or a hand-off wasn't readable. If the warehouse reports missing rows, the column details are absent, or the rows don't fit those columns, the check treats that as a failed read. A complete result with no matching rows is different from a failed read. A preview can show only the first few rows of a complete result.

## The checks

| Check | What it judges | Kind | Notes |
|---|---|---|---|
| Rows match | The answer's rows equal the reference query's rows. Names are ignored and values are compared at the reference's scale. | Exact | The main answer check. A right answer to a different question can still pass, which is why sources and paths are checked too. |
| Facts match | Each expected number and quoted string appears in the answer at its precision. | Exact | Can find a miss, but never passes an answer on its own. Whether the answer asserts the fact is left to the correctness judge. |
| Sources cited | Every expected source is cited. | Exact | A source is an asset: table, view, metric view, Genie Agent or dashboard. A Genie Agent is also satisfied by citing one of the tables or metric views its space reads, when the run's scope recorded them. Whether Genie One used the agent itself is the route check's. |
| Defined term cited | A question with key terms cites a source that defines them. | Exact | |
| Fresh | A cited asset changed after the baseline, or an expected source is older than what was cited. | Exact | Timestamps and descriptions only, never content. |
| Source exists and is readable | Each expected source exists and the asking group can read it. | Exact | A hidden source is named as hidden, not missing. |
| Repeats agree | The repeats agree on checks, headline values and citations. | Exact | Fails when any two repeats differ. Needs two repeats. |
| Route | The answer went through the expected Genie Agent, or reached one of a generated question's accepted sources. | Exact | A requirement: the right answer by another route is wrong. An answer straight from the agent's own metric view, without the agent, is another route. |
| Scope | The agents and sources used are in the run's scope. | Exact | Checked only for questions already missed. |
| Certified, deprecated | The cited asset is certified; or it is deprecated. | Exact | An unknown tag never passes. |
| Tools | The expected tools, skills or MCP servers were called, and no unexpected one was. | Exact | Needs the trace table, or the system tables as its fallback. |
| Correctness | The answer states every expected fact, and means the same as the expected answer on what the question asks. | AI | Decides answer accuracy for a question graded by its expected facts or expected answer. Side notes the answer adds or leaves out, and its wording and layout, don't count. A contradiction, another figure given as the answer, or another scope, definition, period or unit does. |
| Context sufficiency | The cited descriptions and rows are enough for the expected facts. | AI | Feeds "vague context". |
| Groundedness | The answer's claims are supported by what it cited. | AI | Its own figure, "Grounded in its sources". Feeds "unsupported claim". |
| Reference wrong | When the rows differ, which calculation does the evidence support? | AI pick | Only “the reference is wrong” fails this check. The five other choices include “can't decide”. A pass here doesn't confirm the calculation. |
| Clarify | When the question is ambiguous, does the reply ask, or state its assumption? | AI | The Safety card's ambiguity figure. |
| Rubric | One yes or no for each rubric item of the scope. | AI | |
| Knowledge retention, conversation completeness | A scripted conversation keeps what was said, and finishes what was asked. | AI | Judged once per session. |

Open **How we checked** on a question to see the results for the selected attempt and for the question as a whole. The method and reason appear when available.

If an AI review questions the calculation, favors the answer or can't decide, **review the ground truth before acting on a suggested fix**. The recorded comparison still stands. A difference alone doesn't say which calculation matches your business definition.

## Judge quality is a release responsibility

No run waits for a judge to be calibrated. Release tests compare selected judges with labelled examples. A test that plays back the labels checks the software, not how often a live judge agrees with people. The live test is separate. Not every check or kind of question has a labelled test set. Changing a prompt's text requires a new version and a fresh release check.

For a new evaluation, the verdict must match the question, answer and asking group. Missing, duplicate or mismatched feedback can't stand in for a decision. For example, if two turns in a conversation point to the same record, neither can use it for an AI verdict. Other checks, such as the comparison of rows, can still give a result.

A run asked before this change may hold judge rows that were held for calibration. Each such row is read as the verdict its evidence holds: a pass or a fail, or for the reference-wrong judge, its pick. A row with no verdict reads not evaluable.

## What a saved result confirms

**No suggested fixes doesn't mean all checks passed.** For example, the total may match but the answer may omit an expected citation. A completed answer with a missing required grade is incomplete. A check that doesn't apply is different from one that didn't finish. If evidence is withheld, the app can't use it to confirm a clean run.

The review queue can combine findings for the same question across asking groups. If any contributing result is held out, the queue omits the question text. You may still see a reason to improve the benchmark, such as missing ground truth. That isn't a suggestion to change Genie One.

For a run that requires [publication](./reference.md#publishing-evaluation-results), only a committed result counts. Editing the benchmark or recording a personal review doesn't change the saved grade.

- **Downloading a suggestion.** A saved link alone isn't enough. For a published run the app checks that the suggestion belongs to exactly one run and still matches the current version 2 publication, including the full set of suggestions, their content, supporting questions and asking groups. It checks your access to every question behind the download. If the evidence changed or access can't be confirmed, the file is unavailable. Downloading it doesn't mark the change applied or start a retest.
- **Reading a retest.** A comparison must match both the original result and the retest result. If those links can't be confirmed, the comparison is unavailable. That doesn't mean the change had no effect.

Publication for new runs and the **Ask about this run** assistant are on by default after a full install, and each has its own checks. Older runs aren't republished. You can review the evidence and edit an eligible benchmark without the assistant.

## How a question's verdict is decided

1. **One answer verdict per question.** A conversation counts once, even if several turns went wrong. Each persona gets a separate result. Only the main asking group's answers count toward the overall score.
   If a persona shouldn't see the data for a turn, refusing without giving figures is right. Giving the figures is wrong even if the numbers match. If the run can't establish the required access, that persona's conversation can't pass.
   For an ordinary answer, a reference calculation takes priority. Its rows can match even when the answer describes them incorrectly. Without a calculation, a missing expected number or quoted string makes the answer wrong. If all those values appear, or there's only an expected answer, Correctness decides. Whatever decides, an answer that missed the expected route is wrong. Facts without a checkable value don't by themselves give an answer grade. Drafts and questions with no answer check don't count.
2. **Answer accuracy is separate from other checks.** A right answer can fail a citation check. Your own review can change what appears in your filtered list, but not the published result.
3. **Repeats.** A check fails if any evaluated attempt fails. It can pass if one passed and the rest couldn't be checked. Answer accuracy has a stricter rule when Correctness decides: if an attempt lacks a verdict, that question doesn't count as right or wrong.
4. **Consistency.** The app compares the figures, citations and check results across attempts. A flag doesn't always mean Genie One changed its answer. An AI reviewer can judge two identical answers differently. Compare the attempts before deciding what to change.

If you expected a Genie Agent but see a table in the citations, check **Sources cited** and **Route** separately. In **Compare**, **Matched via table** means a cited table satisfied the source requirement. It doesn't prove Genie One used the agent. The inventory distinguishes a citation from a recorded handoff.

**Source unconfirmed** means the details for that attempt don't settle the match. For example, a different required table might be missing with no separate result for the agent. Don't treat that as a reason to change the agent. The app uses the run's evidence, not the agent's current tables.

### Ground truth levels {#answer-key-levels}

**Ground truth** is what the benchmark expects from Genie One: an expected answer, facts, a calculation, sources or how Genie One should respond. Each question's ground truth has a level that says what it's based on. A level doesn't guarantee the ground truth is right.

- **Certified**: based on a certified metric view or a calculation shown to match one. Check that the metric answers your question. A certification badge on a table alone isn't enough.
- **Defined**: based on an owner's definition that isn't certified, such as a metric view, a Genie Agent's measure or calculation, or a dashboard field. Check the filters and dates against your business definition.
- **Inferred**: the calculation or source needs confirmation. For example, if net sales should exclude refunds, look for a period with refunds. Gross and net sales can match when there were no refunds.

**Ready** needs no approval. If a pattern is waiting, check that its rule fits the questions it covers. When unsure, leave it waiting. Approval lets questions run; it doesn't change their level or prove the calculation is correct.

The headline counts only Certified and Defined answers that could be checked and weren't held out. **Inferred** answers appear separately and don't count towards the headline or a fix verdict. **Hand-off check** and **Not scored** aren't levels.

### What a correction changes

These rules describe the app as built. The synthetic example: Finance defines net sales as sales less refunds, so the expected Northeast figure is $4.2M, but the question's calculation totals gross sales, $4.5M.

- **Expected answer or facts, when the question keeps its calculation.** The new version saves your text, but the calculation's rows still decide the score. In the example, a gross result of $4.5M passes and a net result of $4.2M fails the rows check. The rows check alone can't confirm the figure in the final answer.
- **Changing what is calculated.** For eligible generated questions the owner can choose another qualified measure on the same metric view in the same version. The filters, grouping, time context and ground truth level must match. Held-out, Inferred and unverified calculations aren't choices. The new version uses the selected measure on each run. If refunds change tomorrow, the expected net amount changes too. This is not a fixed value or a place to enter SQL. The old result stays as recorded.
- **When your saved facts agree with Genie.** If Correctness confirms the answer matches your saved $4.2M but the calculation says $4.5M, check the calculation with the benchmark owner. The different totals still affect the score, but don't justify changing the agent's query. The same caution applies if the run couldn't check your facts.
- **Saved facts on a generated question.** The run can use facts from the calculation instead of the ones you saved, or check no facts at all. In either case, the calculation alone won't prompt a suggestion to change the agent's query or the source description.
- **When the rows differ.** If the review favors Genie, supports both calculations, rejects both or can't decide, check the definition and dates with the benchmark owner. The difference still counts. It doesn't justify changing an agent's query. A personal **Wrong** review doesn't replace a calculation.
- **When the review faults the benchmark.** A **Benchmark fix** asks the benchmark author to check the reference. For a generated question, a recorded fix with the required evidence can retire that question on the next generation. One vote isn't enough if another attempt passed, couldn't be checked or disagreed.
- **Expected sources.** This changes the source check. When exactly one Genie Agent is among a question's expected sources and it names no route of its own, that agent is also its expected route, so an answer that doesn't go through it is wrong. A Wrong answer's **Why it's wrong** names what the answer used instead, with its type: for example a metric view read directly, not the Genie Agent. Genie One's citation doesn't say whether an asset is a table or a metric view, so the type comes from Unity Catalog, and when that can't be read the line says "table or metric view". Listing two sources requires both; it doesn't make them alternatives. A known table can satisfy an expected Genie Agent as described above. For an expected tool, skill or MCP server the check looks for a call, not just a citation.
- **Generation and run time.** Review shows the calculation's sample rows from generation. Each run calculates the expected rows again, and the run compares Genie One's answer with that run's result. A sample that looked right at generation can differ when the data changes. For a follow-up, the first calculation being available before the run doesn't guarantee the later calculation will be available when it's graded.
- **Comparing results.** A corrected or newly generated version is a different benchmark. A score change between versions doesn't show that Genie One improved. A [fix's verdict](#how-a-fixs-verdict-is-decided) compares the same questions' answer verdicts in two runs.

## From a miss to a cause

The run uses its checks to suggest where something may have gone wrong. It can flag several findings or leave the cause unknown. The person who reviews a finding may differ from the owner who can make a change.

| Cause | Fired by | Owner who reads it |
|---|---|---|
| Hidden from this asking group | The source exists but the group can't read it | The platform admin |
| Missing context | A source is missing, or a key term has no definition | A curator or metric view author |
| Stale context | A cited asset changed, or is deprecated | The source's owner |
| Conflicting definitions | Repeats differ, or a different source was cited in place of the expected one. Check the definitions. A missing citation alone doesn't prove a conflict | A curator |
| Vague context | Context is too thin for the expected facts | The source's owner |
| Outside the scope | A source or agent the scope doesn't include | The domain curator, or the agent's author |
| Asked the wrong agent | The route differs from the expected one | The agent's author |
| Wrong query inside an agent | The review supports the reference and the differing result can be traced to one agent's query. If there are saved facts or an expected answer, the answer must also fail the corresponding check | The agent's author |
| Benchmark fix | The review identifies the reference calculation as wrong | The question set's author |
| Unsupported claim | The answer states a value its sources don't contain | The source's owner |
| Repeatability | The answer changes between repeats with nothing changed | Decided (RT-1); the owner is not yet confirmed |

**Possible** is a lead to investigate. **Likely** means the run's rule supports the finding. Neither proves the cause. Not every finding leads to a suggested change.

## From a cause to a fix

The fix catalogue has one row per kind of fix, in the layers' order. A row names the lever, the owner's privilege, who applies it, and how it is applied. The app never picks a fix by judgement. An AI drafts only the wording inside a template, and a firewall refuses any draft that contains a run secret.

| Layer | Fix | Applied as |
|---|---|---|
| Domain | Assign an asset to a domain, or create a sub-domain | Drafted, for the domain's owner |
| Page | Create, update or consolidate a Page | Drafted, for a person with MANAGE DISCOVER |
| Genie Agent | Update instructions, tables, joins, example SQL or snippets | Handed off: an optimizer run that the agent's CAN_MANAGE holder starts |
| Dashboard | Update its description | Drafted |
| Metric view | Update a measure or dimension, or add a synonym or comment | Handed off when attached to an agent; otherwise drafted |
| Table or view | Comment, certify or deprecate | Drafted, for the asset's owner |
| Permissions, too little | Grant the asking group or the app the asset | Run as you, with your own privilege and a confirmation |
| Permissions, too much | Revoke a grant | Drafted REVOKE, for the owner; the app never runs it |
| Benchmark | Fix the reference query | A review note, for the question set's author |

A cause never starts a run of the optimizer by itself. It pre-selects the levers, and a person with CAN_MANAGE starts it.

**Access findings.** A warning can appear without an action. The app's own access doesn't tell you what a persona can read. A persona's group must match the one recorded when the question was asked. A refusal is not evidence that a group known to have access needs more access. If the evidence points to several possible sources, check which source was involved first. If grouped findings call for different privileges, confirm what's needed before changing access.

**When to investigate.** A missing citation, a claim without support or two similarly named sources don't show what to edit. Compare the answer with the business definition, the sources actually cited and the calculation. **Fix confidence** counts diagnosed questions with a Likely suggestion. It isn't a prediction that the change will work.

**Questions found in the source description.** You can still inspect what happened. The question can't fairly test Genie One, so it doesn't drive a suggested change or retire a benchmark question.

## How a fix's verdict is decided

**Check the specific issue separately.** For a linked agent calculation with enough evidence, the retest checks both the calculation and the final answer against the original expectation. This is deliberately narrow: a different query can be valid, but a matching total alone doesn't establish that it used the intended rule. Missing or incompatible evidence is reported separately. Older suggestions have no such check. The answer verdict below is unchanged.

After a change is recorded, a retest compares the main asking group's answer verdicts. An improvement means wrong became right; a regression means right became wrong. A wording change alone doesn't count. The retest can include:

- the **fix's questions**: the questions the suggestion targets;
- a **control set**: other questions answered incorrectly before, up to the number of eligible questions the fix targets;
- **must-never-break** questions: a break means an answer that was right at its last reading is now wrong;
- **held-out** questions: a separate check, never used to choose the fix or decide its verdict.

For the fix and its control, only answers graded right or wrong in both runs are comparable. Inferred answers don't count. **Verified** and **No effect** both require that the must-never-break check held or there was no such set. The verdict uses these rules in order:

- **Worse** if a must-never-break question broke.
- **Not enough evidence** if none of the fix's answers are comparable.
- **Worse** if clearly fewer answers improved for the fix than for the control (at least four comparable control answers, one-sided Fisher exact test, p at most 0.10), or clearly more of the fix's answers regressed than improved (one-sided sign test, p at most 0.10).
- **Verified** if each group has at least four comparable answers, clearly more answers improved for the fix than for the control (one-sided Fisher exact test, p at most 0.10), and more of the fix's answers improved than regressed.
- **No effect** if none of the fix's comparable answers changed. This can apply with fewer than four.
- Otherwise, **Not enough evidence**.

**Verified** describes answer improvement. It doesn't establish that a particular source, permission, persona or consistency issue was fixed. For example, an answer that was already correct can regain a missing citation and still read **No effect**. Check the citation itself in both runs.

## Where the judges' prompts come from

Each AI judge's prompt is the package's pinned text, with an ID, a version and a SHA-256. When the Prompt Registry is off, the pinned text runs and the record says `off`. A registry entry that disagrees with the pin stops that judgement.

Grade calls each judge directly; the app doesn't register scorers on its MLflow experiments, so Databricks creates no trace-metrics job for them, and the app adds nothing to an experiment's Judges tab (JR-1). Each judge's verdict, prompt pin and rationale are on the run's traces.

Question detail shows the verdict and structured reasons, not the judge's raw notes. For a reference comparison, it can also show which answer the judge favored. That opinion doesn't change the recorded grade.

## What is not yet built

- Repeatability is judged and named as its own cause (RT-1, decided). Its review note is designed, not built.
- The tool-call check depends on the trace table or the audit log's fallback; without either, the check reads not evaluable.
