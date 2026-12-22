"""The group a run asks Genie One as, and whether the person and the app
can act as it.

- ``check_group``: one group's state for the person (GroupCheck). A person may start a run as a group they are a member
  of: membership is read from the person's own identity (identity.caller_groups), and nothing else. The group's rule
  set is never read, by the person's token or by the app's service principal (neither may read it).
  The app's Act-as is confirmed at submit, so ``app_can_act`` comes from the newest asking run of that group.
- ``choose``: which group a start asks as: the named one, else the scope's last-used one, else the shared default
  role (G1E_DEFAULT_ASK_GROUP). The default role is offered by the same check as any group (ID-5 item 3); there
  is no admin or curator rule.
- ``asking_groups_record``: the one writer of runs.config_json.asking_groups.
- ``manager_request``: the ready request for the group's manager. Text only; the app sends nothing. It asks for the
  person's membership, and for the app's Act-as (Assume) only when the submit needs it.

The app never grants: nothing here calls a grant API, and nothing reads a rule set.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import NamedTuple

from genie_one_eval.contracts.run import dataset_scope

from backend.models import ActAsRow, GroupCheck, ManagerRequest
from backend.services import genie_one_eval_keys as keys
from backend.services.genie_one_eval_question_sets import benchmark_key_of
from backend.services.genie_one_eval_settings import EvalSettings

# The app's Act-as is the role the submit needs (roles/group.assumer, named in the terminal command only).
ASSUMER_ROLE = "roles/group.assumer"
# Groups a run can't ask as, whatever their members (Databricks' jobs run-as rules).
NOT_ELIGIBLE_NAMES = frozenset({"admins", "users", "account users"})
SOURCES = ("chosen", "persona", "default")
# the eval identity kind every new run records when it asks as a group (runs.eval_identity).
KIND = "group"


class GroupRef(NamedTuple):
    name: str
    group_id: str
    # The SCIM resource type: True for a workspace-local group (WorkspaceGroup), False for an account group (Group),
    # None when the directory doesn't say. None is unknown, and the next submit decides (ID-5 item 7).
    workspace_local: bool | None = None


@dataclass(frozen=True)
class Person:
    email: str  # lower-cased; "" when the forwarded email is absent
    groups: frozenset[str]  # the caller's group names, lower-cased (genie_one_eval_identity.caller_groups)
    display: str  # what the manager request calls the person


@dataclass(frozen=True)
class Context:
    """What the check reads. ``production_context`` builds it from the app's clients; tests pass fakes."""

    find: Callable[[str], GroupRef | None]
    account_id: str | None
    app_id: str | None  # the app service principal's application ID
    app_name: str | None
    host: str | None


def _lower(value: object) -> str:
    return value.strip().lower() if isinstance(value, str) else ""


def app_can_act_from(asking_runs_newest_first: Iterable[dict], group_name: str) -> str:
    """ok when the newest submit as the group held, missing when it was refused (asking_run_id null), unknown before any
    submit. ``asking_runs_newest_first`` is each run's config_json.asking_runs entry, newest first."""
    want = _lower(group_name)
    for entry in asking_runs_newest_first:
        if isinstance(entry, dict) and _lower(entry.get("group_name")) == want:
            return "ok" if entry.get("asking_run_id") else "missing"
    return "unknown"


def asking_runs(configs_newest_first: Iterable[dict]) -> list[dict]:
    """Every asking run's record across runs, newest first (each run's list is in submit order)."""
    out: list[dict] = []
    for config in configs_newest_first:
        runs = config.get("asking_runs") if isinstance(config, dict) else None
        if isinstance(runs, list):
            out.extend(reversed([r for r in runs if isinstance(r, dict)]))
    return out


def _permissions_url(host: str | None, group_id: str) -> str:
    # The group's Permissions page. Its exact path is a build-time check (the manager request).
    return f"{(host or '').rstrip('/')}/settings/workspace/identity-and-access/groups/{group_id}"


def _app_command(rule_name: str, app_id: str | None) -> str:
    """The terminal line for the app's Act-as. The app can't read the rule set, so the line reads it first."""
    get_body = json.dumps({"name": rule_name, "etag": ""})
    return (f"databricks api get {RULE_SETS_PATH} --json '{get_body}', then add "
            f"servicePrincipals/{app_id or '<application-id>'} to the {ASSUMER_ROLE} rule and run databricks api put "
            f"{RULE_SETS_PATH} with that rule set")


RULE_SETS_PATH = "/api/2.0/preview/accounts/access-control/rule-sets"


def manager_request(found: GroupRef, *, person: Person, ctx: Context, you_missing: bool,
                    app_missing: bool) -> ManagerRequest:
    """The ready request for the group's manager. One request: the person's membership when they aren't a member,
    and the app's Act-as (Assume) when the submit needs it. Each line is only there when its side is missing."""
    name = found.name
    app = ctx.app_name or "Genie One Eval"
    app_id = ctx.app_id or "<application ID>"
    person_name = person.display or person.email or "me"
    rule_name = f"accounts/{ctx.account_id or '<account-id>'}/groups/{found.group_id}/ruleSets/default"
    lines: list[str] = []
    reasons: list[str] = []
    if you_missing:
        lines.append(f"Please add me ({person_name}) as a member of {name}.")
        reasons.append(f"So I can ask Genie One as members of {name}, and open those answers in Genie One as the group.")
    if app_missing:
        lines.append(f"Please add Genie One Eval (the app's service principal, {app}, application ID {app_id}) as "
                     f"someone who can act as {name}: the group's Assume permission, which the run's submit needs.")
        reasons.append(f"So Genie One Eval can submit the run as members of {name} and check how Genie One answers them.")
    subject = (f"Please add me to {name}, and let Genie One Eval act as it" if you_missing and app_missing
               else f"Please add me to {name}" if you_missing else f"Please let Genie One Eval act as {name}")
    return ManagerRequest(
        to=f"the manager of `{name}`, or an account admin",
        subject=subject,
        what=" ".join(lines),
        why=" ".join(reasons) + " No one joins the group, and no one's data access changes.",
        permissions_url=_permissions_url(ctx.host, found.group_id),
        app_name=app,
        person_name=person_name,
        one_command=_app_command(rule_name, ctx.app_id) if app_missing else "",
    )


def group_key(ref: str) -> str:
    """The key a question set's runs share for last-used: a benchmark's key (a generated scope's key, an authored
    benchmark's ID), else the set's own ref (an imported or Chat set)."""
    return benchmark_key_of(ref) or ref


def scope_key_of(ref: str) -> str | None:
    """The scope KEY a question set's ref names: a generated benchmark's, or a dataset_<scope> set's. Lossy: ``-`` is
    written ``_`` (contracts.run.scope_key), so it is not a scope ID. None for a set with no scope (an authored
    benchmark, a YAML file, a Chat set)."""
    key = benchmark_key_of(ref)
    if key:
        return key
    if ".dataset_" in ref:
        try:
            return dataset_scope(ref)
        except ValueError:
            return None
    return None


def scope_of(settings: EvalSettings, ref: str) -> str | None:
    """L2 (Bug A): the REAL scope_id of a question set's ref, found by its key in the scopes table (keys.scope_holder),
    so a hyphenated scope (``persona-walk``) keeps its hyphens. The one lookup the start's access read and personas
    use; None when the ref names no scope or no scope holds its key."""
    key = scope_key_of(ref)
    return keys.scope_holder(settings, key) if key else None


def run_key(config: dict) -> str | None:
    """A run's group key, from the question set it ran (config_json.question_set_ref)."""
    ref = config.get("question_set_ref") if isinstance(config, dict) else None
    return group_key(ref) if isinstance(ref, str) and ref else None


def check_group(name: str, *, person: Person, ctx: Context, app_can_act: str) -> GroupCheck:
    """One group's state for this person. The person can act as a group only as its
    member; the app's Act-as comes from its newest submit. Status is derived from those reads each time."""
    name = name.strip()
    member = _lower(name) in person.groups
    found = None if '"' in name else ctx.find(name)
    if found is None:
        return GroupCheck(name=name, group_id=None, status="not_found", member=None,
                          you_can_act="unknown", app_can_act="unknown")
    if _lower(name) in NOT_ELIGIBLE_NAMES or found.workspace_local is True:
        return GroupCheck(name=name, group_id=found.group_id, status="not_eligible", member=member,
                          you_can_act="unknown", app_can_act="unknown")
    you = "ok" if member else "missing"
    # ID-5 item 8: waiting_for_manager is derived, never stored. cannot_act: the person isn't a member.
    if you == "missing":
        status = "cannot_act"
    elif app_can_act == "missing":
        status = "waiting_for_manager"
    elif app_can_act == "ok":
        status = "ready"
    else:
        status = "unknown_until_run"
    request = None
    if you == "missing" or app_can_act == "missing":
        request = manager_request(found, person=person, ctx=ctx, you_missing=you == "missing",
                                  app_missing=app_can_act == "missing")
    return GroupCheck(name=name, group_id=found.group_id, status=status, member=member,
                      you_can_act=you, app_can_act=app_can_act, manager_request=request)


def act_as_row(check: GroupCheck) -> ActAsRow:
    """One group's Setup row pair (ID-2 item 6); the row's Fix is the manager request."""
    return ActAsRow(group_name=check.name, group_id=check.group_id, app_can_act=check.app_can_act,
                    you_can_act=check.you_can_act, fix="manager_request", manager_request=check.manager_request)


def setup_rows(names: Iterable[str], *, person: Person, ctx: Context, configs_newest_first: list[dict]) -> list[ActAsRow]:
    """One row pair per distinct group in use, in the order given."""
    rows: list[ActAsRow] = []
    seen: set[str] = set()
    runs = asking_runs(configs_newest_first)
    for name in names:
        key = _lower(name)
        if not key or key in seen:
            continue
        seen.add(key)
        rows.append(act_as_row(check_group(name, person=person, ctx=ctx,
                                           app_can_act=app_can_act_from(runs, name))))
    return rows


def choose(named: str | None, *, last_used: str | None, default: str) -> tuple[str, str] | None:
    """The group a start asks as and its source, or None when there's none (no_asking_group). The named one is
    "chosen"; the scope's last-used one is "chosen" too; the shared default role is "default"."""
    if named and named.strip():
        return named.strip(), "chosen"
    if last_used:
        return last_used, "chosen"
    if default:
        return default, "default"
    return None


def last_used_ref(configs_newest_first: Iterable[dict], ref: str) -> tuple[str, str | None] | None:
    """the first asking group of the newest run of the same group key (see ``group_key``) that asked
    as one, as (display name, group ID); the ID is None when that run recorded none. None when no run did."""
    key = group_key(ref)
    for config in configs_newest_first:
        if not isinstance(config, dict) or run_key(config) != key:
            continue
        groups = config.get("asking_groups")
        if isinstance(groups, list) and groups and isinstance(groups[0], dict):
            name = groups[0].get("group_name")
            if isinstance(name, str) and name.strip():
                group_id = groups[0].get("group_id")
                return name.strip(), (group_id.strip() or None) if isinstance(group_id, str) else None
    return None


def last_used_group(configs_newest_first: Iterable[dict], ref: str) -> str | None:
    """The first asking group of the newest run of the same group key (see ``group_key``) that asked as one."""
    found = last_used_ref(configs_newest_first, ref)
    return found[0] if found is not None else None


def _start_order(when) -> tuple[int, float]:
    """A start time's sort key: a row with no start time is oldest."""
    return (0, 0.0) if when is None or not hasattr(when, "timestamp") else (1, when.timestamp())


def last_used_in_scope(runs, generates, key: str) -> tuple[str, str | None] | None:
    """FD-9, the one reader of a scope's last-used asking group (Access, GET /asking-group, the run start and the generate
    start all use it through ``choose``): the group the newest run or generate run of the scope recorded, as (display
    name, group ID; None when that row recorded none). ``runs`` are (started_at, config) of every run and count when their
    group key is ``key``; ``generates`` are (started_at, config) of the scope's generate runs. Newest first by start time;
    a row with no start time counts oldest; a row that recorded no group is passed over. None when none recorded one."""
    rows = [(when, config) for when, config in runs if isinstance(config, dict) and run_key(config) == key]
    rows += [(when, config) for when, config in generates if isinstance(config, dict)]
    rows.sort(key=lambda row: _start_order(row[0]), reverse=True)
    for _when, config in rows:
        groups = config.get("asking_groups")
        first = groups[0] if isinstance(groups, list) and groups and isinstance(groups[0], dict) else None
        name = first.get("group_name") if first is not None else None
        if isinstance(name, str) and name.strip():
            group_id = first.get("group_id")
            return name.strip(), (group_id.strip() or None) if isinstance(group_id, str) else None
    return None


def asks_as(config: dict, name: str) -> bool:
    """Whether a run's config names this group among its asking groups."""
    want = _lower(name)
    groups = config.get("asking_groups") if isinstance(config, dict) else None
    return any(_lower(g.get("group_name")) == want for g in groups or [] if isinstance(g, dict))


def asking_groups_record(entries: Iterable[tuple[str, str | None, str]]) -> list[dict]:
    """The one writer of runs.config_json.asking_groups
    [{group_name, group_id, source}], source chosen | persona | default."""
    record: list[dict] = []
    for name, group_id, source in entries:
        if source not in SOURCES:
            raise ValueError(f"unknown asking-group source {source!r}")
        record.append({"group_name": name, "group_id": group_id, "source": source})
    return record


def act_as_detail(check: GroupCheck) -> str:
    """The refusal in words, with the fix: never an API error, and never a request for Assume by a person."""
    name = check.name
    if check.status == "not_found":
        return f"No account group named `{name}` is assigned to this workspace. Check the name, or ask an admin to assign the group."
    if _lower(name) in NOT_ELIGIBLE_NAMES:
        return f"Genie One Eval can't ask as `{name}`: that built-in group can't be an asking group. Name a group of its own."
    if check.status == "not_eligible" and check.you_can_act == "unknown":
        # A workspace-local group: never an asking group (ID-5 item 7). The read is never made for it.
        return f"`{name}` is a workspace group, which can't be an asking group. Name an account group."
    if check.you_can_act == "missing":
        return (f"You're not a member of `{name}`, so you can't run as it. Ask its manager to add you as a member: "
                "the request is below.")
    if check.app_can_act == "missing":
        return (f"Genie One Eval can't act as `{name}` yet: its last run to ask as the group was refused. "
                "Ask the group's manager: the request is below.")
    return f"You can run as `{name}`: you're a member of it."


def _workspace_local(group) -> bool | None:
    """meta.resourceType of a SCIM group: WorkspaceGroup is workspace-local, Group an account group. Absent or any
    other value: None, unknown (ID-5 item 7), and the next submit decides."""
    meta = getattr(group, "meta", None)
    kind = getattr(meta, "resource_type", None) if meta is not None else None
    if kind == "WorkspaceGroup":
        return True
    if kind == "Group":
        return False
    return None


MY_GROUPS_MAX = 200  # a person in more groups than this sees the first ones by name and can type any other
_FILTER_CHUNK = 20  # names per directory filter (`displayName eq "a" or ...`)


def my_groups(names: Iterable[str], lookup: Callable[[list[str]], list[GroupRef]]) -> list[GroupRef]:
    """api 1.231: the caller's own groups (``names``, lower-cased, from genie_one_eval_identity.caller_groups) a run could
    ask as, by their directory display name, sorted: never admins, users or account users, and never a workspace-local
    group (the same rules as check_group). A group the directory doesn't find is left out; one whose type it doesn't say
    stays (the next submit decides, as check_group's). ``lookup`` reads the directory; a failed read raises."""
    wanted = sorted({_lower(n) for n in names if n and _lower(n) not in NOT_ELIGIBLE_NAMES and '"' not in n})
    wanted = wanted[:MY_GROUPS_MAX]
    found: dict[str, GroupRef] = {}
    for ref in lookup(wanted) if wanted else []:
        key = _lower(ref.name)
        if key in wanted and ref.workspace_local is not True and key not in found:
            found[key] = ref
    return sorted(found.values(), key=lambda r: (_lower(r.name), r.name))


def production_lookup(names: list[str]) -> list[GroupRef]:
    """The directory's account and workspace groups named ``names``, through the app's client, a few names a call."""
    from backend.services.auth import get_service_principal_client

    client = get_service_principal_client()
    out: list[GroupRef] = []
    for start in range(0, len(names), _FILTER_CHUNK):
        chunk = names[start:start + _FILTER_CHUNK]
        query = " or ".join(f'displayName eq "{name}"' for name in chunk)
        for group in client.groups.list(filter=query, attributes="displayName,id,meta"):
            if group.display_name and group.id:
                out.append(GroupRef(name=group.display_name.strip(), group_id=str(group.id),
                                    workspace_local=_workspace_local(group)))
    return out


def production_context() -> Context:
    """The app's clients for the group lookup, and the app's identity for the manager request. The rule set is never
    read: membership comes from the person's own identity, and the app's Act-as from its submits."""
    from backend.services import genie_one_eval_answers_as as answers_as
    from backend.services.auth import get_databricks_host, get_service_principal_client

    def find(name: str) -> GroupRef | None:
        client = get_service_principal_client()
        for group in client.groups.list(filter=f'displayName eq "{name}"', attributes="displayName,id,meta"):
            if _lower(group.display_name) == _lower(name) and group.id:
                return GroupRef(name=group.display_name.strip(), group_id=str(group.id),
                                workspace_local=_workspace_local(group))
        return None

    try:
        host = get_databricks_host()
    except Exception:  # noqa: BLE001
        host = None
    try:
        app_name = answers_as.app_sp_name()
    except Exception:  # noqa: BLE001
        app_name = None
    return Context(
        find=find,
        account_id=(os.environ.get("DATABRICKS_ACCOUNT_ID") or "").strip() or None,
        app_id=(os.environ.get("DATABRICKS_CLIENT_ID") or "").strip() or None,
        app_name=app_name,
        host=host,
    )
