"""The asking run's notebook folder must give users CAN READ. The probe reads the folder from the job (never
hard-coded), reads its permissions read-only, and names the exact folder when missing; an unreadable folder is unknown;
a start with it missing is refused with the fix in words. Synthetic fakes only."""

from __future__ import annotations

from types import SimpleNamespace

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import CODE_READ_GRANT

FOLDER = "/Workspace/Shared/genie-one-eval/jobs"
SETTINGS = grants.EvalSettings(enabled=True, group="", catalog=None, schema=None, job_id="123", warehouse_id=None)


def _job(path: str = f"{FOLDER}/run_ask"):
    return SimpleNamespace(settings=SimpleNamespace(tasks=[SimpleNamespace(notebook_task=SimpleNamespace(notebook_path=path))]))


def _acl(*entries):
    return SimpleNamespace(access_control_list=[
        SimpleNamespace(group_name=group, all_permissions=[SimpleNamespace(permission_level=SimpleNamespace(value=level))])
        for group, level in entries])


def _ws(acl=None, job=None, fail=None):
    def get_permissions(workspace_object_type, workspace_object_id):
        if fail is not None:
            raise fail
        assert workspace_object_type == "directories" and workspace_object_id == "42"  # read-only, the folder's ID
        return acl
    return SimpleNamespace(
        jobs=SimpleNamespace(get=lambda job_id: job or _job()),
        workspace=SimpleNamespace(get_status=lambda path: SimpleNamespace(object_id=42, path=path),
                                  get_permissions=get_permissions),
    )


def _run(ws, settings=SETTINGS):
    spec = next(s for s in grants.GRANTS if s.id == CODE_READ_GRANT)
    return grants._run_probe(spec, grants.ProbeContext(settings=settings, ws=ws, app_id="app-sp"))


def test_the_folder_comes_from_the_jobs_notebook_not_a_fixed_path():
    assert grants.job_read_paths(_job("/Workspace/Users/x/y/run_ask")) == (("/Workspace/Users/x/y",), ())
    assert grants.job_read_paths(SimpleNamespace(settings=SimpleNamespace(tasks=[]))) == ((), ())


def test_users_with_can_read_or_more_is_ok():
    assert _run(_ws(_acl(("users", "CAN_READ")))).status == grants.OK
    assert _run(_ws(_acl(("users", "CAN_EDIT")))).status == grants.OK


def test_users_missing_is_missing_and_names_the_exact_folder():
    result = _run(_ws(_acl(("admins", "CAN_MANAGE"))))
    assert result.status == grants.MISSING
    assert result.objects == (FOLDER,)


def test_a_level_below_can_read_is_missing():
    assert _run(_ws(_acl(("users", "CAN_VIEW")))).status == grants.MISSING


def test_an_unreadable_permission_read_is_unknown_never_missing():
    assert _run(_ws(fail=PermissionError("no"))).status == grants.UNKNOWN


def test_no_job_or_no_folder_is_unknown():
    assert _run(_ws(_acl(), job=_job(""))).status == grants.UNKNOWN
    assert _run(_ws(_acl()), settings=grants.EvalSettings(enabled=True, group="", catalog=None, schema=None,
                                                          job_id=None, warehouse_id=None)).status == grants.UNKNOWN


def test_a_refused_start_with_the_code_row_missing_says_the_fix_in_words():
    spec = next(s for s in grants.GRANTS if s.id == CODE_READ_GRANT)
    result = _run(_ws(_acl()))
    status = SimpleNamespace(id=CODE_READ_GRANT, grant_sql=spec.objects_sql(result.objects, "app-sp"))
    words = grants.start_refusal_words([status], [CODE_READ_GRANT])
    assert FOLDER in words and "users CAN READ" in words
    assert words != CODE_READ_GRANT


def test_no_words_when_the_code_row_is_not_what_is_missing():
    status = SimpleNamespace(id="app_sp.job.can_manage", grant_sql="other")
    assert grants.start_refusal_words([status], ["app_sp.job.can_manage"]) is None
    assert grants.start_refusal_words([], []) is None
