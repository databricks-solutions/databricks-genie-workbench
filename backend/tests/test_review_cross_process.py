"""Two independent FastAPI workers, one shared file, no upstream network."""

import multiprocessing
import socket
from pathlib import Path


def _worker(folder, first, entered, release, uncertain, output):
    def offline(*args, **kwargs):
        raise AssertionError("Unexpected network access")

    socket.socket.connect = socket.socket.connect_ex = socket.getaddrinfo = offline
    from backend.tests import test_review_durable_reservations as cases

    # Spawn doesn't inherit fixtures or in-process session state.
    if not first:
        assert entered.wait(45)
    app, _, fake, body, *_ = cases.exact_review.__wrapped__(cases.disclosure_rig.__wrapped__(Path(folder)))
    url = cases.PREFIX + "/review/turn"
    with app:
        if first:
            def interrupted(*, on_created, **kwargs):
                fake.send_calls.append({})
                on_created("conv-1", "resp-1")
                entered.set()
                assert release.wait(45)
                raise cases.advisor_error("stream_missing_completed", 502)

            fake.send_turn = interrupted
            response = app.post(url, json=body, headers=cases.ALICE)
            uncertain.set()
            result = dict(cases._parse_sse(response.text))
            output.put((first, response.status_code, result["done"]["status"], len(fake.send_calls)))
        else:
            try:
                duplicate = app.post(url, json=body, headers=cases.ALICE)
            finally:
                release.set()
            assert uncertain.wait(45)
            fresh = app.post(url, json={**body, "turn_id": "fresh"}, headers=cases.ALICE)
            output.put((first, duplicate.status_code, fresh.status_code, len(fake.send_calls)))


def test_two_workers_serialize_first_send_and_hold_unresolved_run(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    output = ctx.Queue()
    sync = ctx.Event(), ctx.Event(), ctx.Event(), output
    workers = [ctx.Process(target=_worker, args=(tmp_path, first, *sync)) for first in (True, False)]
    for worker in workers:
        worker.start()
    try:
        for worker in workers:
            worker.join(60)
            assert worker.exitcode == 0
        assert sorted(output.get(timeout=5) for _ in workers) == [(False, 409, 409, 0), (True, 200, "uncertain", 1)]
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
        output.close()
