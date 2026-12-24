"""``FileSystemStore`` validates its keys: each names a file of the store's folder."""

import sys

import pytest

from au.api import submit_task
from au.base import ComputationResult, ComputationStatus, FileSystemStore
from au.testing import SyncTestBackend

DONE = ComputationResult(1, ComputationStatus.COMPLETED)

INVALID = ["a/b", "a\\b", "a/", "a\0b"]


@pytest.fixture
def store(tmp_path):
    return FileSystemStore(tmp_path / "store")


@pytest.mark.parametrize("key", INVALID)
@pytest.mark.parametrize("error", [ValueError, KeyError])
def test_an_invalid_key_is_refused(store, key, error):
    with pytest.raises(error, match="Not a file name"):
        store[key] = DONE
    with pytest.raises(error):
        store[key]
    with pytest.raises(error):
        del store[key]
    assert key not in store
    assert store.get(key) is None
    assert list(store) == []


@pytest.mark.parametrize("key", ["", ".", ".."])
def test_a_file_name_is_more_than_dots(tmp_path, key):
    store = FileSystemStore(tmp_path / "store", suffix="")
    with pytest.raises(ValueError):
        store[key] = DONE


@pytest.mark.parametrize("key", ["a..b", "..a", "a b", "a.b", "-", "\u00e9", "0"])
def test_a_valid_key_is_stored(store, key):
    store[key] = DONE
    assert key in store and store[key].value == 1
    assert list(store) == [key]


@pytest.mark.skipif(sys.platform == "win32", reason="not in a Windows file name")
def test_a_colon_is_part_of_a_key(store):
    store["job:1"] = DONE
    assert store["job:1"].value == 1


@pytest.mark.skipif(sys.platform != "win32", reason="drives are of Windows")
def test_a_drive_is_not_part_of_a_key(store):
    with pytest.raises(ValueError):
        store["C:a"] = DONE


def test_a_task_is_not_submitted_under_an_invalid_key(store):
    ran = []
    with pytest.raises(ValueError, match="Not a file name"):
        submit_task(ran.append, 1, key="a/b", store=store, backend=SyncTestBackend())
    assert ran == [] and list(store) == []


@pytest.mark.parametrize("route", ["status", "result"])
@pytest.mark.parametrize("framework", ["fastapi", "flask"])
def test_an_invalid_task_id_is_not_found(store, framework, route):
    pytest.importorskip(framework)
    from au import http

    if framework == "fastapi":
        pytest.importorskip("httpx")
        from fastapi.testclient import TestClient

        client = TestClient(http.mk_http_interface([], SyncTestBackend(), store))
    else:
        app = http.mk_flask_interface([], SyncTestBackend(), store)
        client = app.test_client()
    assert client.get(f"/tasks/a%5Cb/{route}").status_code == 404
