---
sidebar_position: 1
description: "What Genie One Eval is, in plain words: it asks Genie One questions as a group you choose, grades the answers and the path to them, and names the fix and its owner."
---

# What Genie One Eval is

Genie One Eval checks whether Genie One answers your business questions correctly, and when it doesn't, it tells the owner of the fix what to change.

You give it a **scope**: the domains, catalogs, schemas, tables, views and metric views you care about. It writes a **benchmark**, a set of questions with known good answers, from those assets. It asks Genie One each question as a **group** you choose, so Genie One answers with exactly that group's access. Then it grades each answer, and the path Genie One took to it. Every miss gets one cause and one fix, with the person who can apply it.

It doesn't change anything in your workspace. Owners apply the fixes. A **retest** then asks the same questions again and shows whether the fix helped, did nothing, or made things worse.

## The five steps

1. **Scope.** Pick what to evaluate. The app checks the scope is enough to test, and says so when it's thin.
2. **Generate.** Write the benchmark from the scope's assets, across domains and tables where the scope allows. A share of the questions is held back and never used to choose fixes.
3. **Run.** Ask each question as an asking group, twice by default, and record every step of each answer.
4. **Judge.** Grade each answer with exact checks and MLflow judges, then name the cause of each miss.
5. **Fix and retest.** Apply each fix, mark it applied, and retest it against a control set of questions it doesn't touch.

## Principles

- **Good context, good results.** An answer is only as good as the context Genie One reads: Pages, metric views, comments, domains, Genie Agent setup, instructions, access. A miss is attributed to the layer that owns it, not to "the agent" alone.
- **Recommend only.** The engine never creates or edits anything in the workspace. It gives owners ready-to-apply content.
- **Read only, with honest limits.** Where it can't see something, it says so, and says what access would show it. It never guesses.
- **Prove it after the fact.** A fix is verified only when its owner has applied it and a retest improved on the control.
- **The path, as observed.** Replays are built from what was actually recorded, and labelled that way.
- **Use the platform.** Unity Catalog, MLflow, Genie and Jobs do the work they're built for. The app's own code is the glue.

## Where you see it

Genie One Eval is a page in the Genie Workbench app, turned on by a setting (see [Permissions and setup](./permissions-and-setup.md)). It has two tabs on one core:

- **Write in Chat**: the same work in a conversation, with a draft benchmark beside it.
- **Benchmarks**: every benchmark, as cards or as a list. **New benchmark** makes one in three ways: **Generate from a scope**, **Write in Chat** (it opens the Write in Chat tab) or **Upload a CSV**. A scope is only the input of the first way, not a screen of its own: what it covers shows on the benchmark it produced, and a scope saved but not generated yet waits on Benchmarks as **Not generated yet**. Each benchmark has its overview, questions, runs, fixes, coverage and settings as tabs.

The **How it works** link in the page's header opens the **Genie One Eval** tab of **How It Works** (in the top nav): the two tracks, and what each step does, with a live picture of each screen.

Results are shown as tabs on a run: **Summary** (the headline and its levels, where it went wrong, the fixes waiting), **Questions** (one row per question, each check's outcome, and a question panel with its answer path), **Path map** (the **Run map**, the path of one run, or the **Estate map**, the scope's assets with the sources missed most), **Fixes** (the fixes), and **Report** (the run as Markdown).

## Where to go next

- [Getting started](./getting-started.md): install, setup and access, and your first benchmark.
- [Core journeys](./journeys.md): each journey from scope to retest, and what it gives you.
- [How each figure is judged](./how-figures-are-judged.md): the checks, the judges, the verdicts and the fix rules.
- [Permissions and setup](./permissions-and-setup.md): who can do what, what the installer creates, and what a person must still do by hand.
- [Reference](./reference.md): the settings and the two jobs.
- [Runbook](../runbook.md): day-to-day operation, from starting a run to turning the feature off.
