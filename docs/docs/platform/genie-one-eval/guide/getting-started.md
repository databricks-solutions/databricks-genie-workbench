---
sidebar_position: 2
description: "Getting started with Genie One Eval: install it on either path, finish its setup and access, and run a first benchmark."
---

# Getting started

Three steps: install it, finish its setup and access, then run a first benchmark. You need a workspace admin for the first two. Anyone in the access group can run the benchmark after that.

## 1. Install

Genie One Eval installs with the rest of Genie Workbench. With Eval enabled, both paths produce the same app, jobs, settings and access steps.

- **Terminal.** Run `scripts/install.sh` once to create `.env.deploy`, set the Genie One Eval settings in it, then run `scripts/deploy.sh`. Later code-only updates use `scripts/deploy.sh --update`.
- **Notebook.** Clone the repository into a Databricks Git folder, open `notebooks/install.py`, and fill in its widgets. Run it. Attach it to **Serverless Environment v5**. If you run it as a job, set that environment too: in a December 2026 check, a run on the default environment stopped once while granting Lakebase access and completed on the automatic retry. The install is safe to run again.

The README's installation section covers both paths step by step. Every setting is listed in [Reference](./reference.md#settings).

The feature is off after install. It stays off until `GENIE_ONE_EVAL_ENABLED` is `true` (the `genie_one_eval_enabled` widget on the notebook path). With it off, every Genie One Eval route returns 404 and the page is hidden.

With the notebook widget off, installs and updates leave both Eval job IDs empty and don't create, update or delete either job. This keeps retired jobs from returning. Existing jobs can still run outside the app until an administrator retires them. To reconnect or recreate the jobs, set the widget to `true` and rerun the notebook. The terminal bundle still manages both jobs even when the app hides Eval.

An install with Eval enabled creates:

- the engine's schema, `<catalog>.genie_one_eval`, with its tables and volumes;
- the runner job, `genie-one-eval-runner`, and the generate job, `genie-one-eval-generate`;
- the app's settings for both jobs and for the access steps below;
- the access steps in [Permissions and setup](./permissions-and-setup.md#what-the-installer-does), each printed as it runs.

Every step is idempotent. Running the installer again adds what's missing and never revokes a grant.

## 2. Setup and access

The installer does most of this. What's left is a few decisions and a check.

1. **Name the access group (optional).** `GENIE_ONE_EVAL_GROUP` names the workspace group that may open Genie One Eval, besides workspace admins. Empty means admins only.
2. **Confirm the default asking group, and your membership in it.** Every run asks Genie One as a group's identity, and a person may start a run only as a group they're a member of. The default group is `Genie One Eval tester` by default. If it doesn't exist, the installer says what it will create and asks first. Yes is the default: the terminal asks `[Y/n]` (Enter says yes), and the notebook's `g1e_confirm_default_ask_group` widget starts at true. If you can't create account groups, the installer asks for an existing group's name instead. Then it asks, the same way, whether to add you as a member of the group: the terminal's second `[Y/n]`, or the notebook's `g1e_confirm_ask_group_member` widget. Answer no, or set a widget to false, to skip either step.
3. **Let the app submit as the default group.** The installer gives Act-as on the group to the app's service principal, which the one-time run needs to submit as the group. The app doesn't read the group's rules and doesn't need Act-as for you. Other testers are added to the group by its manager. The app's request asks for exactly that: membership.
4. **Read the setup page.** Open Genie One Eval, then Setup. Each row is one access step. A green row is done. A red or grey row says what to do, and gives the statement or the request to send.
5. **Grant each scope's assets.** A scope's readers need access to its assets, for the asking group and for the app. The scope's owner or a domain curator runs the scope's grant statements. Or, when you're allowed to, run them as yourself with **Run these grants as me**: the app shows each statement in words, asks you to confirm, runs only the grants it wrote, and logs what it did.

**Lakebase** keeps Chat's drafts and sessions. The installer creates a Lakebase project, uses one you name, or skips it (the `lakebase_mode` widget). Without Lakebase, Chat says drafts need it, and nothing is kept. Runs and their results don't need Lakebase: they live in the engine's Delta tables.

## 3. Your first benchmark

You can do this on Benchmarks or in Write in Chat. Benchmarks is shown here.

1. **Pick a scope.** On Benchmarks, choose **Generate from a scope**. Every step has the breadcrumb **Genie One Eval › Benchmarks**, the way back. Choose one or more domains, catalogs, schemas, tables, views or metric views. Genie Agents and dashboards aren't picked; they're found from the tables they read. The scope check then says **Ready**, **Thin** (it will warn and still generate) or **Can't plan**, with what to add.
2. **Accept the plan.** The plan is a grid of question cells, one per kind of question for each asset or pair of assets. Accept the default, or write a brief and adjust the counts.
3. **Generate.** Read the cost estimate, then start generation. It runs as its own job and shows its phases while it runs. When it finishes, the benchmark's summary shows how many questions qualified, how many were excluded and why, and the split by how strongly each answer is known.
4. **Review, if you like.** Every item shows **auto-qualified** or **reviewed**. Review is never required.
5. **Start a run.** Pick the benchmark version. Pick the asking group; the app offers the scope's last group, then the default. Leave repeats at 2. Start the run.
6. **Read the results.** Start on **Summary**, then **Questions**. Open a question to see both repeats, its answer, the path it took, and its checks.
7. **Fix and retest.** Open **Recommendations**. Each fix card names the action, its owner, the question it came from and the change. Apply it yourself, mark it applied, then retest. The retest verdict is Verified, No effect, Worse or Not enough evidence, with the evidence behind it.

A run that stops before asking anything says why in its error card, in words: a missing group, a missing grant, or another run still asking as the same group.
