---
sidebar_position: 3
description: "The core journeys of Genie One Eval, from choosing data to retest: choose data and check access, plan and generate questions, review, run as an asking group, results and the question panel, fixes and retest, Chat and personas."
---

# Core journeys

Each journey below is one thing a person does, what they get, and where to read the detail. Build status is marked where it matters. The journeys follow the order of work in the app: choose data, generate questions, run, read, fix, retest.

**New benchmark › Generate from a scope** has five steps: **Choose data → Check access → Plan questions → Review → Run**. Back keeps your saved work, and a link to a step keeps working. Nothing asks Genie One until you confirm on Run.

## 1. Choose data and check access {#1-scope-a-benchmark}

**Goal:** pick the data Genie One should answer from, and check it can be tested.

- Start from **New benchmark › Generate from a scope** on Benchmarks. Saved data with no questions yet waits on Benchmarks as **Not generated yet**, with **Continue**. A generated benchmark's **What it covers** shows its data, with **Generate a new version**.
- **Choose data.** Search, or use **View by** to switch between **Domain** and **Catalog**. Select domains, catalogs, schemas, tables, views or metric views. Genie Agents and dashboards can't be selected: they're found from the tables they read. You can type as soon as the search box appears, and your search stays open if domains finish loading while you type.
- **Save and check data** saves your selection and checks what's there. It doesn't create questions or start a run. The check reads the assets and their tags from Unity Catalog and says **Ready**, **Thin** (with what to add) or **Can't plan**. Thin is a warning, not a block.
- Keep the page open while it saves. If a check takes longer than the connection allows, the app looks for the completed check without starting it again. If a save can't be confirmed, check the latest version before retrying.
- **Check access.** The app needs data to calculate expected answers. Genie One answers for the asking group, whose access can differ from yours and the app's. Check what would be left out before you continue. If the app can't plan, review the missing access or change the data. An unavailable check isn't proof that access is missing. A question that needs an asset the group can't read shows **Hidden from Genie One** in its results.
- **See personas** shows which roles will also be tested. A workspace admin can use **Set up personas** to add one. If a permission is missing, check the owner and the group named in the [grant statements](./permissions-and-setup.md#per-scope-the-scopes-grants). Copying a statement or opening an email doesn't give anyone access.
- Saving fixes a version of the data you chose. Generated questions and runs refer to that version.


## 2. Plan and generate questions {#2-plan-and-generate}

**Goal:** see what the benchmark will test, then create its questions without writing each one.

- **Plan questions** opens on **What will this benchmark test?**: how many questions from which data, how much of it they cover, the forecast mix of [ground truth levels](./how-figures-are-judged.md#answer-key-levels), a few **Planned topics** and the estimate. Planned topics are topics, not generated questions. The forecast is a forecast: generation still checks every question, and some may be set aside.
- To steer the plan, **Describe a change** and choose **Apply**. Check the highlighted counts or **Undo** the change. Typing alone does not change the plan. Additional controls are in closed sections:
  - **Adjust coverage**: the grid of question counts by asset and question type. For a long list, select an asset and choose **Jump**. On a narrow screen, selecting the asset opens it directly. Totals include the other assets too. A cell can cover one asset, or two of the scope's metric views and tables that share a non-time dimension, even across domains or schemas.
  - **Imported question sets**: your own questions, scored with the generated ones.
  - **Answer rules**: choose **Add** for each rule every answer must follow. Together the rules form the rubric. Each adds one AI call per answer to the run estimate.
  - **How we estimated this**: model calls by purpose, and generating separated from each later run. Model calls are counted, not priced.
- **Back** asks before discarding your changes. **Re-check** can offer changed question counts to reapply, but asks before resetting other edits. The plan isn't generated if it exceeds the scope's cost limit.
- **Generate questions** saves the plan, checks the estimate and starts if it's within the limit. Generation can use model calls and run calculations. For a hand-off question, it can ask the Genie Agent itself as the asking group. It doesn't run the benchmark against Genie One.
- If the app can't match the estimate to the saved plan, generation won't start. Choose **Load the latest** and check the plan before trying again.
- Keep the page open until the start is confirmed. If the app can't tell whether generation started, choose **Check status** before trying again. **See progress** opens the generation already in progress.
- Generation runs as its own job. For a numeric answer the app can run a calculation to check the expected result. Other questions test behavior, such as asking for clarification. A calculation that runs, or two models that agree, can still miss a business rule. For example, gross sales and net sales can match in a quarter without refunds.
- About a fifth of the questions are held out. They're never used to choose fixes. A newly generated version keeps half its held-out questions and fills the rest from fresh ones. Saving a correction doesn't change which questions are held out.
- **Certified**, **Defined** and **Inferred** tell you what the ground truth is based on. They don't guarantee the answer is right. **Handoff** and **Not scored** aren't ground truth levels.

**Status:** built for the choose, plan and generate steps.

## 3. Review

**Goal:** decide which generated questions may run, before any result depends on them.

- After **Generate questions**, step 4 shows **Creating questions…** with the latest confirmed progress. You can leave and return from Benchmarks. Wait for a saved version before deciding which questions to run.
- When a version is ready, Review shows that version's questions by **pattern**: questions built the same way. Patterns that need your approval come first, then **Ready to run**, then **Set aside**.
- **Ready to run** means a question can run without further approval. It doesn't mean its expected answer was verified, and a ready question can still be skipped or left out of the score.
- A pattern needs approval when the checks found something to confirm. The card says **What to check**. For an Inferred question, the calculation or source needs confirmation.
- Each card shows one example from this version. **See ground truth** shows the example's expected answer or behavior, the original route and the checks it passed, when available. A sample is from generation. For questions scored by calculation, each run compares with a fresh result, so values can differ. If the ground truth is hidden, ask an owner to check it.
- **View questions** opens the version you're reviewing. From the current version's Questions, **Start review** returns to that version, including a version saved after a correction. Check the saved edits on the question itself: a generation sample doesn't include later corrections.
- **Main set** and **Held out** show how the questions are split, not how many were scored. Results shows which answers actually counted.
- **Approve pattern** covers the reviewable questions in the version you saw. Check the example and the other questions it represents before approving. Approval doesn't certify a calculation. If only unseen questions need review, leave them out.
- **Reject…** asks for an optional reason and says how many questions it affects. New runs skip a rejected pattern, and later generations retire its questions. You can't undo it here.
- A previous approval carries over only when the question and how it's checked still match. New or changed members of an approved pattern can need review even if the sample total is unchanged. If the version changed while you were reviewing, reload before deciding. A rejection still applies across versions.
- Questions waiting for approval aren't asked. Rejected questions aren't asked.
- **Continue with N ready** goes to Run. It doesn't start a run or approve anything, and the note beside it says how many waiting questions won't be asked. If nothing is ready, check a pattern or adjust the plan and generate again. If the decision isn't confirmed, reload to see what was saved before deciding again.
- A judge's label that was drafted with its evidence shows as **drafted** until a curator confirms it. Only confirmed labels count towards agreement with the judges.

**Status:** the pattern review and the label review are built as the UX spec describes; the curator queue runs in MLflow's review app.

## 4. Run as an asking group

**Goal:** ask Genie One exactly as a group of people would, so the answers show what that group can get.

- **Confirm the run.** The Run step asks **Run this benchmark?** It shows the benchmark version, the ready and waiting counts from review (or, when those aren't known, only the total in the version), the repeats, the group Genie One will answer as, and the run time when known. Each run first clears earlier Genie One chats for every participating group. **Run benchmark** starts it. **Finish without running** leaves with the benchmark saved, and **Open the benchmark** shows its questions. If a newer version appeared after your review, the step says so: check its questions before running. If no question is ready, the run stops before it asks anything.
- **You can't run a benchmark as yourself.** To try one question with your own access, use **Write in Chat → Ask Genie One**. The benchmark always uses an asking group. Every saved [persona](#8-personas) runs alongside that group, never instead of it. **Review personas in Check access** opens the list. Return to **Run** and check your group selection before starting.
- **Pick the group.** Run uses the name shown, even if the default changes. Choose one of your own groups from the list (the default is marked); choosing one checks it. For a group that isn't listed, choose **Another group** and type its name, then select **Check group**. If no group is available, **Start run** stays off until you choose one. To switch, choose **Change the group**. The app checks your membership at launch. It may only be able to confirm its own access then. If you aren't a member, ask the group's manager to add you, or keep the current group. See [Permissions and setup](./permissions-and-setup.md#who-can-start-a-run).
- **If something changed.** If the question counts don't match, go back to Review. If the start isn't confirmed, wait for the check of runs in progress. **View run** opens an active run for this scope. It might have been started by someone else.
- **Each group asks in its own run.** The app submits one asking run per group, as that group. The group's run clears its own earlier Genie One chats first, so earlier answers can't shape new ones. A run that can't clear its history stops before it asks anything.
- **A group that can't read the scope is refused.** When the app confirms the asking group can't read one of the scope's assets, the run doesn't start. The refusal names the asset and the grant to ask for.
- **Results are labelled by group.** A run is compared only with an earlier run that asked as the same group.
- **Who sees what.** The people with Can View on the run can open its page. The group's members can open its chats in Genie One from the question panel.

**Detail:** See [Permissions and setup](./permissions-and-setup.md#per-run) for more details on how runs work.

**Status:** built. Proof 7's non-admin check is a build-time check still open; the app shows the error it reads itself until it passes.

## 5. Read the results

**Goal:** decide whether to trust an answer and see what still needs checking.

- **Choose the version.** The benchmark's **Questions** tab shows what you saved. **Overview** shows results for the current version. If it hasn't run yet, **View earlier result** opens an older run when available. Check the run date, asking group and any **Partial** warning.
- **Read both counts.** “0 suggested fixes · 2 questions need review” means there are two questions to check, but no specific change to apply. Open **Fixes** to see why. A review item alone can't be marked applied or retested.
  - **Investigate:** If both totals are 8, compare what each total measures. The number alone doesn't prove the definition matches. Review the expected citation separately. If it's missing, check the sources before deciding what to change.
  - **Improve benchmark:** If the question has no ground truth, you can't tell whether the answer is correct. A failed supporting-claims check is a separate finding. Review the ground truth with the benchmark owner. For an editable question, keep only the requirements you mean to grade. To require facts alone, explicitly remove the prose requirement and check the new version before saving.
- **Read the score.** On **Overview** or the run's **Summary**, read the number right out of the answers checked. Unchecked doesn't mean wrong. Where [ground truth levels](./how-figures-are-judged.md#answer-key-levels) are shown, the headline counts Certified and Defined answers. Inferred answers appear separately. Check any must-never-break failures even if accuracy improved.
- **Find the answers.** **View answers from this run** opens the run's **Questions**. When you review incorrect answers from the score, look for **Wrong in this run**. It identifies the questions behind that score. The **Wrong after your review** filter includes your own grades, so it can show different questions. Remove the run filter to search all answers.
- **Open a question.** Compare the saved expectation with Genie One's answer. Use **Compare attempts** if there was more than one try. **View sources** and **How we checked** help explain the result. A number can be right even if Genie One didn't cite a required source. A missing citation alone doesn't tell you whether Genie One read it. When the answer check passed but a listed source wasn't cited, the question says **Answer passed · Expected source not cited**. For a failed AI check, **AI reviewer note (not verified)** can show the judge's note for that attempt. It's a lead to check, not a confirmed cause.
- **Record your review.** Where available, mark an answer **Right** or **Wrong**. Wait for confirmation beside your choice. Your review is saved on the answer's MLflow trace and updates the question list. It doesn't change the run's score, its findings or the benchmark.
- **Correct the ground truth.** If the expectation was wrong and you have permission, **Edit the ground truth** saves a new benchmark version. The original run keeps its version and score. Check what your edit changes ([what a correction changes](./how-figures-are-judged.md#what-a-correction-changes)):
  - The editor names the versions involved, for example “This run used v2. You're editing v4 for v5.” **What the next run will check** describes the rule that applies. With both expected facts and an expected answer, the next run checks both. Remove details you don't want to require.
  - **Use only these facts** shows the saved answer that will no longer be graded and asks you to confirm. It needs at least one checkable fact, with a number or an exact quoted value. Keep a definition without one in **Expected answer**. Your earlier reviews on past runs are unchanged.
  - If the question has a calculation, editing the words or facts alone leaves that calculation in charge of scoring. When a compatible measure is available, the owner can explicitly select it for the new version. Check the measure, filters and period, then save and review the changed questions. If no option fits, leave the question out and ask the benchmark owner. Typing a number never locks future results to it.
  - Changing the expected sources changes the sources check. When exactly one Genie Agent is among them, it's also the route: an answer that doesn't go through it is wrong, even when its figures are right. The question lists it under the expected answer, under **Expected route**. The path map names it by the name the benchmark saved for it, even when no step reached it. Other expected sources don't make an answer right or wrong. Genie One must cite every source you list; they aren't alternatives.
  - A run of the corrected version measures a different benchmark. A higher score doesn't show that Genie One improved.
- **Follow the evidence.** The question panel's **Compare** shows the expected and recorded paths. The **Run map** shows recorded steps; scope owners and admins can also see the **Estate map**. In **Report**, copy or download the run as Markdown or use **Compare with the previous run** when available.

## 6. Fixes and retest

**Goal:** decide what to change, who can do it and whether answers improved.

- **Find the suggestion.** From a question, use **Review suggested fix** to find the linked change from that run. If several are linked, choose among the related fixes. **View run fixes** opens the run's list. A benchmark's **Fixes** tab can span runs. Not every wrong answer has a suggestion, and one question can appear in several.
- **Review proposed change.** Check the evidence, affected questions and owner. **Possible** is a lead to investigate. **Likely** means the run's rule supports the suggestion, not that the cause is proven. **Benchmark corrections** go to the benchmark owner for the next version, not through **Mark applied**.
- **Before using questions in Auto-Optimize**, check the ground truth. A new evaluation needs more than a difference in amounts to suggest reviewing an agent's query. It needs a review supporting the benchmark calculation and a result traced to that agent. Older runs can still show suggestions without this evidence. Leave out questions whose expected answers you can't confirm. Saving new wording doesn't change a retained calculation.
- **Make the change.** Share a draft with the owner. Only a person with `CAN_MANAGE` can start the Genie Agent optimizer. Where offered, a grant runs as you, with your privileges and confirmation. The app never runs a revoke. **Mark applied** records a change you've already made. It doesn't make the change. If the evidence names a different asking group from the one recorded for the question or its persona, you can still read your answer, but you can't use it to support a fix.
- **Retest now.** Allow about ten minutes for the change to reach Genie One. Review the asking group, the run you're comparing against and the questions included before choosing **Start retest**. Alongside affected questions, the retest can include other questions for comparison, held-out questions and must-never-break questions.
- **Did the answers improve?** Read each fix's [verdict](./how-figures-are-judged.md#how-a-fixs-verdict-is-decided) separately. Fixes can overlap, so don't add their counts. **How we checked** distinguishes affected questions from answers graded in both runs. The verdict must match the starting run you chose and this retest. If the suggestion came from a different run, you can see how answers changed, but the direct check is unavailable. **Review suggested fix** opens the run that proposed it.
- **Couldn't compare?** Check that both runs used the same benchmark version as the retest request. A missing or different version leaves your change recorded without claiming it worked. Retest on the original version to make a fair comparison.
- **Revisit a change.** Open a specific retest to see its comparison, even after another retest. The original run's Fixes tab shows the latest state. A new suggestion for the same asset doesn't inherit credit for an earlier change. The in-app **Report** and its exports include only comparisons you can see. The shared report file contains the run's results without those viewer-specific comparisons.

**Answer impact** measures the main asking group's answer accuracy. When a separate check is available, read it too: a calculation can match even though the final answer is wrong. Missing evidence doesn't mean the change worked. **All questions in this retest** separates answer results from all checks. It's not a full benchmark score. A score that changes between two benchmark versions, or after an edit to the ground truth, isn't a fix verdict: the questions or their expectations changed.

## 7. Write in Chat

**Goal:** try a question, check the answer and keep a test you can repeat.

1. Type a question or choose **Use example** to edit one. **Send to assistant** helps prepare your draft. It doesn't ask Genie One. You can also **Add to a benchmark** you wrote or uploaded, or **Upload CSV**. Selecting a file imports its questions into a draft. Check any refused rows before saving.
2. **Check the draft.** Your message appears with a progress label. Wait for the change to be confirmed. Use **Review question** or **Review questions** on a receipt to find the affected rows. If you revised the wording, compare **Before** and **After**. An updated draft isn't a saved version.
3. Choose **Ask Genie One** to try the question with your own access. Genie One saves the question in your history, which may influence later answers. **Ask a follow-up** uses a separate box in that conversation. The main box still goes to the assistant. When available, **Open in Genie One** opens the original conversation without asking again. You can leave an answer ungraded.
4. Choose **Right** or **Wrong**. Chat records your review first, then updates the draft. Check the message under the answer to see what the draft kept or still needs. After **Right**, Chat can propose a few facts taken from the answer itself, such as its headline figure and any comparison. Confirm the ones a right answer must contain, or add your own. Nothing is kept until you confirm it, and **Cancel** keeps none. Later answers must state the confirmed facts and mean the same as the kept answer, but needn't repeat its side notes or layout. Choose **Use only these facts** under **Review requirements** to compare the facts alone. If you switch the same live answer from **Right** to **Wrong**, the draft no longer uses it as the expected answer. Confirmed values stay. If a value is missing, enter and confirm it or the question will be skipped when you save. Asking again about a saved answer doesn't replace it.
5. If Genie One used the wrong source, choose **Search or change sources** under the answer. Uncheck any unwanted sources, search by name and select the ones Genie One should use. Choose **Save sources** to update the draft. This doesn't change the original citations. If you kept the answer as **Right**, changing its sources keeps the text but clears that grade in the draft.
6. Choose **Show draft** to review your questions. If a run is linked, choose **Show workspace** and open **Benchmark**. You can hide the panel without losing your edits. Name the benchmark or check the selected destination. Review any exclusions, then save. Check the version and any skipped questions. Saving doesn't start a run or teach Genie One a new answer.
7. To test a saved version again, check its version and asking group before choosing **Re-run version … once**. Unsaved changes won't be included. Open the run for results or review **Fixes** in the workspace.

**Didn't get confirmation?** Check the current draft for an edit or import, the latest benchmark version for a save, **Runs** for a start or **Fixes** for a change you marked applied. A timeout doesn't tell you whether the action finished. **Reload draft** reads the draft again without repeating the edit.

**A question needs review, but there’s no suggested fix?** Open the question from **Fixes** to compare the answer, check its sources or review the ground truth. **Back to Fixes** returns to the same chat and refreshes the list. If the finding is still available, focus returns to the action you chose. Opening a question doesn’t apply a change or start a retest.

**Want a fresh answer to one saved question?** Open the benchmark's **Questions** tab on the latest version. Beside a single question you wrote in Chat, choose **Ask again in Chat**. Check the question, then choose **Ask Genie One**. This asks just that question with your access.

**Right** or **Wrong** reviews the new answer. To keep a correct answer, choose **Use as ground truth**. If the draft already has facts, decide whether they still apply. Check the answer, sources and tools in **Review & save**, then save the next version. Earlier versions and runs stay unchanged.

If you already updated the draft after saving, choose **Review draft in Chat** on **Questions**. You can save those changes without asking again. To add a different question, choose **Add questions → Write in Chat**.

You can type while the assistant replies. Send your next message when **Send to assistant** returns. **Edit** puts your last question back in the box without sending. **Jump to latest** catches up with a long reply. **Recent chats** takes you back to earlier conversations. Unsent text isn't saved.

To discuss a saved result instead, use [Ask about this run](../chat.md#ask-about-this-run-optional-off-by-default) if available. This separate, optional Advisor can't change your draft or rerun Genie One.

## 8. Personas

**Goal:** compare how Genie One answers the same questions for different groups.

- **Check access → See personas** lists the roles saved for this scope. A persona uses an account group's access. A workspace admin can review suggestions or add a persona. You must belong to every group the run uses. See [Permissions and setup](./permissions-and-setup.md#who-can-start-a-run).
- **Run** asks each included question for the main asking group and for every saved persona, on every repeat. You don't generate separate questions for a role. For example, with 10 ready questions, one repeat and two personas, plan for 30 asks. Changing the main group doesn't turn off the personas.
- **Read the results.** The headline describes the main group. The persona matrix shows results by role and domain. Open a question and look for **Each persona's result** to see the individual checks.
- **Check the expected access.** For a sales question, a group that can read the required tables should get the expected answer. A group missing access should get a refusal. If Genie gives that group figures, investigate a possible access leak. A refusal for a group that should have access is a different problem. If access couldn't be confirmed, the check is **Not evaluable**.
- **Check the group before acting.** If a persona has changed groups since the run, its original finding can still appear. A new evaluation of those replies won't redirect the access suggestion to the new group. If the source is unclear, ask the data owner to confirm it.

The memory report checks isolation first (whether one persona's conversations show up in another's answers), then recall.
