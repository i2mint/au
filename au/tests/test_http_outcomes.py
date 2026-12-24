"""Both HTTP interfaces answer alike for a task that failed, was cancelled, or ended."""

import pytest

from au import http
from au.base import ComputationResult, ComputationStatus
from au.testing import InMemoryStore, SyncTestBackend

RECORDS = {
    "done": ComputationResult(42, ComputationStatus.COMPLETED),
    "none": ComputationResult(None, ComputationStatus.COMPLETED),
    "failed": ComputationResult(
        None, ComputationStatus.FAILED, error=ValueError("no luck")
    ),
    "silent": ComputationResult(None, ComputationStatus.FAILED, error=ValueError()),
    "cancelled": ComputationResult(
        None, ComputationStatus.CANCELLED, terminal_reason="changed my mind"
    ),
    "running": ComputationResult(None, ComputationStatus.RUNNING),
    "waiting": ComputationResult(None, ComputationStatus.PENDING),
}


def _get(framework, url, *, mk_store=InMemoryStore):
    pytest.importorskip(framework)
    store = mk_store()
    store.update(RECORDS)
    if framework == "flask":
        app = http.mk_flask_interface([], SyncTestBackend(), store)
        response = app.test_client().get(url)
        return response.status_code, response.json
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    client = TestClient(http.mk_http_interface([], SyncTestBackend(), store))
    response = client.get(url)
    return response.status_code, response.json()


@pytest.mark.parametrize("wait", ["", "?wait=true"])
@pytest.mark.parametrize("framework", ["fastapi", "flask"])
@pytest.mark.parametrize(
    "task_id, status, result, error",
    [
        ("done", "completed", 42, None),
        ("none", "completed", None, None),
        ("failed", "failed", None, "no luck"),
        ("silent", "failed", None, "ValueError"),
        ("cancelled", "cancelled", None, "changed my mind"),
    ],
)
def test_the_outcome_of_a_task(framework, wait, task_id, status, result, error):
    code, body = _get(framework, f"/tasks/{task_id}/result{wait}")
    assert code == 200
    assert (body["status"], body["result"], body["error"]) == (status, result, error)
    assert body["completed_at"] and body["created_at"]


@pytest.mark.parametrize("framework", ["fastapi", "flask"])
@pytest.mark.parametrize("task_id", ["running", "waiting"])
def test_a_task_that_has_not_ended_has_no_outcome(framework, task_id):
    code, body = _get(framework, f"/tasks/{task_id}/result")
    assert code == 200
    assert body["status"] == RECORDS[task_id].status.value
    assert body["result"] is None and body["error"] is None


def test_a_wait_that_is_over_keeps_its_answers():
    url = "/tasks/running/result?wait=true&timeout=0.01"
    code, body = _get("fastapi", url)
    assert (code, body["status"]) == (200, "running")
    assert body["error"] == "Timeout while waiting for result"
    assert _get("flask", url)[0] == 408


class _Unreachable(InMemoryStore):
    def __getitem__(self, key):
        raise ConnectionError("reset by peer")

    def __contains__(self, key):
        return True


@pytest.mark.parametrize("wait", ["", "?wait=true"])
@pytest.mark.parametrize("framework", ["fastapi", "flask"])
def test_an_error_of_the_store_is_not_one_of_the_task(framework, wait):
    code, body = _get(framework, f"/tasks/done/result{wait}", mk_store=_Unreachable)
    assert code == 500
    assert "reset by peer" in str(body)
