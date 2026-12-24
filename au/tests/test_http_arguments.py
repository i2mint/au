"""The HTTP routes hand a request's ``args`` and ``kwargs`` to the function, and nothing else.

Names such as ``key``, ``store``, ``backend`` or ``retry_policy`` in a request's
``kwargs`` are the function's arguments; the task id and the store are au's own.
"""

import pytest

from au.base import FileSystemStore
from au.testing import SyncTestBackend


def echo(key=None, store=None, backend=None, retry_policy=None, **rest):
    return {
        "key": key,
        "store": store,
        "backend": backend,
        "retry_policy": retry_policy,
        **rest,
    }


KWARGS = {"key": "job-7", "store": "s", "backend": "b", "retry_policy": "r", "x": 1}


def _fastapi_post(store, body):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from au.http import mk_http_interface

    app = mk_http_interface([echo], backend=SyncTestBackend(), store=store)
    client = TestClient(app)
    return client, client.post("/tasks", json=body)


def _flask_post(store, body):
    pytest.importorskip("flask")
    from au.http import mk_flask_interface

    app = mk_flask_interface([echo], backend=SyncTestBackend(), store=store)
    client = app.test_client()
    return client, client.post("/tasks", json=body)


@pytest.fixture(params=["fastapi", "flask"])
def post(request):
    return {"fastapi": _fastapi_post, "flask": _flask_post}[request.param]


def test_request_kwargs_all_reach_the_function(post, tmp_path):
    store = FileSystemStore(tmp_path / "store")
    _, response = post(store, {"function_name": "echo", "kwargs": KWARGS})
    assert response.status_code == 202
    body = response.get_json() if hasattr(response, "get_json") else response.json()
    task_id = body["task_id"]
    assert task_id != "job-7"
    assert store[task_id].value == KWARGS


def test_the_task_record_stays_in_the_store_folder(post, tmp_path):
    folder = tmp_path / "store"
    store = FileSystemStore(folder)
    _, response = post(
        store,
        {"function_name": "echo", "kwargs": {"key": "../outside"}},
    )
    assert response.status_code == 202
    assert sorted(p.name for p in tmp_path.iterdir()) == ["store"]


def test_submit_many_hands_each_kwargs_dict_to_its_function():
    from au.api import submit_many
    from au.testing import InMemoryStore

    store = InMemoryStore()
    (task_id,) = submit_many(
        [(echo, (), {"key": "job-7", "store": "s"})],
        backend=SyncTestBackend(),
        store=store,
    )
    assert task_id != "job-7"
    assert store[task_id].value["key"] == "job-7"
    assert store[task_id].value["store"] == "s"


def test_a_workflow_task_receives_its_key_argument():
    from au.testing import InMemoryStore
    from au.workflow import TaskGraph

    graph = TaskGraph(backend=SyncTestBackend(), store=InMemoryStore())
    t = graph.add_task(echo, key="job-7")
    assert graph.execute(timeout=5)[t]["key"] == "job-7"


def test_kwargs_that_are_not_a_mapping_are_refused():
    from au.api import _submit

    with pytest.raises(TypeError, match="mapping"):
        _submit(echo, (), [("a", 1)], backend=SyncTestBackend())


@pytest.mark.parametrize(
    "body",
    [
        1,
        [],
        ["function_name"],
        "echo",
        {},
        {"function_name": None},
        {"function_name": ["echo"]},
        {"function_name": {"echo": 1}},
        {"function_name": "echo", "args": None},
        {"function_name": "echo", "args": "abc"},
        {"function_name": "echo", "args": {"a": 1}},
        {"function_name": "echo", "kwargs": None},
        {"function_name": "echo", "kwargs": "abc"},
        {"function_name": "echo", "kwargs": [["a", 1]]},
        {"function_name": "no_such", "args": None},
    ],
)
def test_a_malformed_submission_is_the_clients_error(post, tmp_path, body):
    store = FileSystemStore(tmp_path / "store")
    _, response = post(store, body)
    assert response.status_code == (400 if hasattr(response, "get_json") else 422)
    assert list(store) == []


def test_a_well_formed_submission_of_an_unknown_function_is_404(post, tmp_path):
    _, response = post(FileSystemStore(tmp_path), {"function_name": "no_such"})
    assert response.status_code == 404
