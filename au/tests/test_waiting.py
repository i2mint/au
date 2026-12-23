"""Callers that wait do so until the task ends when they give no timeout."""

import threading
import time

import pytest

from au.base import ComputationResult, ComputationStatus, FileSystemStore, ThreadBackend
from au import api, async_task
from au.testing import InMemoryStore


def _naps(seconds):
    time.sleep(seconds)
    return seconds


def _fails():
    time.sleep(0.05)
    raise ValueError("no luck")


def test_async_task_waits_for_the_result_without_a_timeout(tmp_path):
    store = FileSystemStore(tmp_path)
    with async_task(_naps, 0.2, backend=ThreadBackend(store), store=store) as handle:
        pass
    assert handle.result == 0.2


def test_async_task_attaches_the_error_of_a_failed_task(tmp_path):
    store = FileSystemStore(tmp_path)
    with async_task(_fails, backend=ThreadBackend(store), store=store) as handle:
        pass
    assert "no luck" in str(handle.error)


def test_async_task_still_honors_a_timeout(tmp_path):
    store = FileSystemStore(tmp_path)
    kwargs = dict(backend=ThreadBackend(store), store=store, timeout=0.05)
    with async_task(_naps, 0.5, **kwargs) as handle:
        pass
    assert isinstance(handle.error, TimeoutError)


def _fastapi_client(store):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from au.http import mk_http_interface

    return TestClient(mk_http_interface([], backend=ThreadBackend(store), store=store))


def _flask_client(store):
    pytest.importorskip("flask")
    from au.http import mk_flask_interface

    return mk_flask_interface([], backend=ThreadBackend(store), store=store).test_client()


def _json(response):
    return response.json() if callable(response.json) else response.json


@pytest.mark.parametrize("mk_client", [_fastapi_client, _flask_client])
def test_wait_without_a_timeout_answers_when_the_task_ends(mk_client):
    store = InMemoryStore()
    client = mk_client(store)
    store["k"] = ComputationResult(None, ComputationStatus.RUNNING)
    done = ComputationResult(42, ComputationStatus.COMPLETED)
    threading.Timer(0.2, store.__setitem__, ("k", done)).start()
    body = _json(client.get("/tasks/k/result?wait=true"))
    assert (body["status"], body["result"]) == ("completed", 42)


def test_wait_reports_a_cancelled_task_as_cancelled():
    store = InMemoryStore()
    store["k"] = ComputationResult(
        None, ComputationStatus.CANCELLED, terminal_reason="changed my mind"
    )
    body = _fastapi_client(store).get("/tasks/k/result?wait=true").json()
    assert (body["status"], body["error"]) == ("cancelled", "changed my mind")


@pytest.mark.parametrize(
    "mk_client, status_code", [(_fastapi_client, 200), (_flask_client, 408)]
)
def test_wait_on_an_id_without_a_record_is_given_up_on(
    tmp_path, monkeypatch, mk_client, status_code
):
    """A FileSystemStore shows an unknown id as PENDING, like a task still queued."""
    monkeypatch.setattr(api, "_UNRECORDED_WAIT_SECONDS", 0.05)
    response = mk_client(FileSystemStore(tmp_path)).get("/tasks/nope/result?wait=true")
    assert response.status_code == status_code
    if status_code == 200:
        assert response.json()["status"] == "pending"


def test_wait_goes_on_past_that_for_a_running_task(monkeypatch):
    monkeypatch.setattr(api, "_UNRECORDED_WAIT_SECONDS", 0.05)
    test_wait_without_a_timeout_answers_when_the_task_ends(_fastapi_client)


def test_an_error_in_the_body_is_not_held_until_the_task_ends(tmp_path):
    store, start = FileSystemStore(tmp_path), time.monotonic()
    with pytest.raises(KeyError):
        with async_task(_naps, 2, backend=ThreadBackend(store), store=store):
            raise KeyError("mine")
    assert time.monotonic() - start < 1
