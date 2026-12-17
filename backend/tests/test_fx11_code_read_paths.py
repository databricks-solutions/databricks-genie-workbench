"""FX-11 (lead, dev run): asking_group.code_read checks every workspace path the asking run reads, taken from the job itself:
the notebook task's folder and each workspace path in the environment's dependencies (the engine wheel, the requirements file,
"-r <path>" or bare). Ready only when all those folders give users CAN READ. A volume path (/Volumes/...) needs READ VOLUME,
which this check doesn't read: named in words, never checked as CAN_READ, and not ready. Synthetic fakes only."""

from __future__ import annotations

from types import SimpleNamespace

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import CODE_READ_GRANT

APP = "/Workspace/Shared/genie-one-eval/app"
NOTEBOOK = "/Workspace/Users/owner/notebooks"
SETTINGS = grants.EvalSettings(enabled=True, group="", catalog=None, schema=None, job_id="123", warehouse_id=None)


def _job(notebook: str = f"{NOTEBOOK}/run_ask", dependencies=()):
    return SimpleNamespace(settings=SimpleNamespace(
        tasks=[SimpleNamespace(notebook_task=SimpleNamespace(notebook_path=notebook))],
        environments=[SimpleNamespace(environment_key="default", spec=SimpleNamespace(dependencies=list(dependencies)))]))


def _acl(*entries):
    return SimpleNamespace(access_control_list=[
        SimpleNamespace(group_name=group, all_permissions=[SimpleNamespace(permission_level=SimpleNamespace(value=level))])
        for group, level in entries])


READABLE = _acl(("users", "CAN_READ"))
UNREADABLE = _acl(("admins", "CAN_MANAGE"))


def _ws(folder_acls: dict[str, object], job, unreadable: tuple[str, ...] = ()):
    """Each folder gets its own object ID; a folder in ``unreadable`` raises on its status read."""
    ids = {folder: 100 + i for i, folder in enumerate(folder_acls)}
    by_id = {v: folder_acls[k] for k, v in ids.items()}

    def get_status(path):
        if path in unreadable:
            raise PermissionError("no")
        return SimpleNamespace(object_id=ids[path], path=path)

    def get_permissions(workspace_object_type, workspace_object_id):
        assert workspace_object_type == "directories"  # read-only
        return by_id[int(workspace_object_id)]

    return SimpleNamespace(jobs=SimpleNamespace(get=lambda job_id: job),
                           workspace=SimpleNamespace(get_status=get_status, get_permissions=get_permissions))


def _run(ws):
    spec = next(s for s in grants.GRANTS if s.id == CODE_READ_GRANT)
    return grants._run_probe(spec, grants.ProbeContext(settings=SETTINGS, ws=ws, app_id="app-sp"))


def _words(objects):
    spec = next(s for s in grants.GRANTS if s.id == CODE_READ_GRANT)
    return spec.objects_sql(objects, "app-sp")


def test_the_read_paths_come_from_the_notebook_and_each_dependency():
    job = _job(f"{NOTEBOOK}/run_ask", [
        f"-r {APP}/genie_one_eval-requirements-job.txt",
        f"{APP}/genie_one_eval-0.0.0-py3-none-any.whl",
        "/Volumes/main/eval/wheels/aux-0.1-py3-none-any.whl",
        "pandas==2.2",
    ])
    assert grants.job_read_paths(job) == ((NOTEBOOK, APP), ("/Volumes/main/eval/wheels/aux-0.1-py3-none-any.whl",))


def test_a_folder_shared_by_two_paths_is_listed_once():
    job = _job(APP + "/run_ask", [f"-r {APP}/genie_one_eval-requirements-job.txt", f"{APP}/x.whl"])
    assert grants.job_read_paths(job) == ((APP,), ())


def test_ready_only_when_every_workspace_folder_is_readable():
    job = _job(f"{NOTEBOOK}/run_ask", [f"-r {APP}/req.txt", f"{APP}/x.whl"])
    assert _run(_ws({NOTEBOOK: READABLE, APP: READABLE}, job)).status == grants.OK


def test_a_missing_wheel_folder_is_named_even_when_the_notebook_folder_is_readable():
    job = _job(f"{NOTEBOOK}/run_ask", [f"{APP}/x.whl"])
    result = _run(_ws({NOTEBOOK: READABLE, APP: UNREADABLE}, job))
    assert result.status == grants.MISSING
    assert result.objects == (APP,)
    words = _words(result.objects)
    assert APP in words and NOTEBOOK not in words


def test_a_missing_notebook_and_requirements_folder_are_both_named():
    job = _job(f"{NOTEBOOK}/run_ask", [f"-r {APP}/req.txt"])
    result = _run(_ws({NOTEBOOK: UNREADABLE, APP: UNREADABLE}, job))
    assert result.status == grants.MISSING
    assert result.objects == (NOTEBOOK, APP)


def test_an_unreadable_dependency_folder_is_unknown_never_missing():
    job = _job(f"{NOTEBOOK}/run_ask", [f"{APP}/x.whl"])
    assert _run(_ws({NOTEBOOK: READABLE, APP: READABLE}, job, unreadable=(APP,))).status == grants.UNKNOWN


def test_a_volume_path_is_never_checked_as_can_read_and_is_not_ready():
    volume = "/Volumes/main/eval/wheels/aux-0.1-py3-none-any.whl"
    job = _job(f"{NOTEBOOK}/run_ask", [volume])
    result = _run(_ws({NOTEBOOK: READABLE}, job))
    assert result.status == grants.UNKNOWN
    assert result.objects == (volume,)


def test_a_missing_folder_with_a_volume_names_both_and_says_read_volume():
    volume = "/Volumes/main/eval/wheels/aux-0.1-py3-none-any.whl"
    job = _job(f"{NOTEBOOK}/run_ask", [f"{APP}/x.whl", volume])
    result = _run(_ws({NOTEBOOK: READABLE, APP: UNREADABLE}, job))
    assert result.status == grants.MISSING
    assert result.objects == (APP, volume)
    words = _words(result.objects)
    assert APP in words and volume in words and "READ VOLUME" in words
    assert "CAN READ" in words


def test_a_package_name_dependency_is_not_a_path_and_is_ignored():
    job = _job(f"{NOTEBOOK}/run_ask", ["pandas==2.2", "-r requirements.txt"])
    assert grants.job_read_paths(job) == ((NOTEBOOK,), ())
    assert _run(_ws({NOTEBOOK: READABLE}, job)).status == grants.OK
