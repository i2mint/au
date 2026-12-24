"""A task whose process was killed has failed; an error need not have a text."""

import os
import signal
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest

from au import api, async_compute
from au.base import (
    ComputationHandle,
    ComputationResult,
    ComputationStatus,
    FileSystemStore,
    LoggingMiddleware,
    ProcessBackend,
    ThreadBackend,
    _Launch,
)
from au.hooks import HooksMiddleware, TracingMiddleware
from au.retry import RetryPolicy, retry_with_policy
from au.testing import InMemoryStore

WAIT = 20  # seconds: far over what these jobs take
RUNNING, FAILED = ComputationStatus.RUNNING, ComputationStatus.FAILED


class Textless(Exception):
    def __str__(self):
        raise RuntimeError("no text")


def _raise_textless():
    raise Textless()


def _exit(code):
    os._exit(code)


def _nap(seconds):
    time.sleep(seconds)


def _same(x):
    return x


class Watched(FileSystemStore):
    """Notes whether its lock is held at each read and write."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.held, self.seen = [], []

    @contextmanager
    def exclusive(self, key):
        with super().exclusive(key):
            self.held.append(key)
            yield
            self.held.pop()

    def _read(self, key):
        self.seen.append(("read", bool(self.held)))
        return super()._read(key)

    def __setitem__(self, key, result):
        self.seen.append(("write", bool(self.held)))
        super().__setitem__(key, result)


class OwnCompareAndSet(FileSystemStore):
    """Notes what is written by its ``write_unless``."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.writes = []

    def write_unless(self, key, result, **kwargs):
        self.writes.append(result.status)
        return super().write_unless(key, result, **kwargs)


@pytest.fixture
def store(tmp_path):
    return FileSystemStore(tmp_path)


def _ended(backend, key):
    process = backend._processes[key]
    process.join(WAIT)
    assert process.exitcode is not None


def _begun(store, key):
    until = time.monotonic() + WAIT
    while store[key].started_at is None:
        assert time.monotonic() < until
        time.sleep(0.01)


@pytest.mark.parametrize("mk_backend", [ThreadBackend, ProcessBackend])
def test_an_error_without_a_text_is_recorded(store, mk_backend):
    tracing = TracingMiddleware()
    middleware = [LoggingMiddleware(), HooksMiddleware(), tracing]
    backend = mk_backend(store, middleware=middleware)
    handle = async_compute(backend=backend, store=store)(_raise_textless)()
    with pytest.raises(RuntimeError, match="Textless"):
        handle.get_result(timeout=WAIT)
    assert handle.get_status() == FAILED


def test_the_middleware_names_an_error_without_a_text(caplog):
    hooks, tracing, error = HooksMiddleware(), TracingMiddleware(), Textless()
    LoggingMiddleware().on_error("k", error)
    hooks.on_error("k", error)
    tracing.before_compute(_same, (), {}, "k")
    tracing.on_error("k", error)
    assert "Computation k failed: Textless" in caplog.messages
    assert hooks._events[-1].data["error"] == "Textless"
    assert tracing._spans["k"]["error"] == "Textless"


def test_an_error_without_a_text_is_retried():
    calls = []

    def fails_once():
        calls.append(1)
        if len(calls) == 1:
            raise Textless()
        return "done"

    policy = RetryPolicy(max_attempts=2, initial_delay=0)
    assert retry_with_policy(fails_once, policy=policy) == "done"


def test_a_handle_notices_that_the_process_was_killed(store):
    handle = async_compute(backend=ProcessBackend(store), store=store)(_exit)(3)
    with pytest.raises(RuntimeError, match="exit code 3, without an outcome"):
        handle.get_result(timeout=WAIT)
    record = store[handle.key]
    assert record.status == FAILED and record.started_at is not None


@pytest.mark.skipif(sys.platform == "win32", reason="signals")
def test_the_signal_is_named(store):
    backend = ProcessBackend(store)
    backend.launch(_nap, (WAIT,), {}, "k", store)
    os.kill(backend._processes["k"].pid, signal.SIGKILL)
    _ended(backend, "k")
    with pytest.raises(RuntimeError, match="by signal 9"):
        ComputationHandle("k", store, backend).get_result(timeout=WAIT)


def test_the_simple_api_and_the_next_launch_notice_it_too(store, monkeypatch):
    backend = ProcessBackend(store)
    monkeypatch.setattr(api, "_default_backend", backend)
    for key in ("a", "b"):
        api.submit_task(_exit, 3, key=key, store=store)
        _ended(backend, key) if key == "b" else backend._processes[key].join(WAIT)
    assert api.get_status("b", store=store) == FAILED
    assert store["a"].status == FAILED  # noticed as "b" was launched
    assert backend._processes == {}


@pytest.mark.parametrize("framework", ["fastapi", "flask"])
@pytest.mark.parametrize("route", ["status", "result"])
def test_the_http_interfaces_notice_it(store, framework, route):
    pytest.importorskip(framework)
    from au import http

    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    if framework == "flask":
        client = http.mk_flask_interface([], backend, store).test_client()
        body = client.get(f"/tasks/k/{route}").json
    else:
        pytest.importorskip("httpx")
        from fastapi.testclient import TestClient

        client = TestClient(http.mk_http_interface([], backend, store))
        body = client.get(f"/tasks/k/{route}").json()
    assert body["status"] == "failed"


def test_terminate_is_an_outcome_and_a_cancellation_stays_one(store):
    backend = ProcessBackend(store)
    for key in ("terminated", "cancelled"):
        backend.launch(_nap, (WAIT,), {}, key, store)
    backend.terminate("terminated")
    assert store["terminated"].status == FAILED
    handle = ComputationHandle("cancelled", store, backend)
    assert handle.cancel(reason="enough")
    assert handle.get_status() == ComputationStatus.CANCELLED


@pytest.mark.parametrize("status", [ComputationStatus.COMPLETED, FAILED])
def test_a_known_outcome_is_kept(store, status):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    store["k"] = ComputationResult(1, status)
    assert not backend._settle("k")
    assert (store["k"].status, store["k"].value) == (status, 1)


@pytest.mark.parametrize("func, args", [(_same, (1,)), (sys.exit, (3,))])
def test_a_record_that_was_cleaned_up_after_its_run_does_not_come_back(
    store, func, args
):
    backend = ProcessBackend(store)
    backend.launch(func, args, {}, "k", store)
    _ended(backend, "k")
    del store["k"]
    backend.launch(_same, (2,), {}, "other", store)
    assert "k" not in list(store)


LATER_RUNS = [
    dict(created_at=datetime.now() + timedelta(hours=1)),  # reserved, not launched
    dict(started_at=datetime.now()),  # by a backend that does not name its runs
    dict(started_at=datetime.now(), metadata={"launch": "another"}),
]


@pytest.mark.parametrize("later", LATER_RUNS)
def test_a_later_run_under_the_key_is_not_failed(store, later):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    store["k"] = ComputationResult(None, RUNNING, **later)
    backend.launch(_same, (1,), {}, "other", store)
    assert store["k"].status == RUNNING


@pytest.mark.skipif(sys.platform == "win32", reason="signals")
def test_a_run_in_another_backend_is_not_failed_by_this_one(store):
    here, there = ProcessBackend(store), ProcessBackend(store)
    api.submit_task(_nap, WAIT, key="k", store=store, backend=here)
    os.kill(here._processes["k"].pid, signal.SIGKILL)
    _ended(here, "k")
    assert api.cancel_task("k", store=store)
    api.submit_task(_nap, WAIT, key="k", store=store, backend=there)
    _begun(store, "k")
    here.launch(_same, (1,), {}, "other", store)
    assert ComputationHandle("k", store, here).get_status() == RUNNING
    there.terminate("k")


@pytest.mark.parametrize("mk_store", [dict, InMemoryStore])
@pytest.mark.parametrize("exitcode, status", [(3, FAILED), (0, RUNNING)])
def test_a_store_that_the_process_does_not_write_to(mk_store, exitcode, status):
    """The reservation is all it has: the outcome of a normal end is not known."""
    store = mk_store()
    backend = ProcessBackend(store)
    store["k"] = ComputationResult(None, RUNNING)
    backend.launch(_exit, (exitcode,), {}, "k", store)
    _ended(backend, "k")
    assert ComputationHandle("k", store, backend).get_status() == status


def test_a_run_that_ends_well_without_an_outcome_has_failed(store):
    backend = ProcessBackend(store)
    backend.launch(_exit, (0,), {}, "k", store)
    _ended(backend, "k")
    assert ComputationHandle("k", store, backend).get_status() == FAILED


def test_the_end_is_recorded_later_if_the_store_fails(store, monkeypatch):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    with monkeypatch.context() as m:
        m.setattr(type(store), "_read", lambda *_: 1 / 0)
        assert not backend._settle("k")
    assert backend._settle("k") and store["k"].status == FAILED


def test_the_end_is_recorded_later_if_the_store_does_not_keep_it(store, monkeypatch):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    with monkeypatch.context() as m:  # as when the disk is full: logged, not raised
        m.setattr(type(store), "__setitem__", lambda *_: None)
        assert not backend._settle("k")
    assert backend._settle("k") and store["k"].status == FAILED


def test_a_process_is_not_put_back_over_a_new_launch(store, monkeypatch):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    new = object()

    def launched_meanwhile(*_):
        backend._processes["k"] = new
        raise OSError("no answer")

    monkeypatch.setattr(type(store), "_read", launched_meanwhile)
    assert not backend._settle("k")
    assert backend._processes["k"] is new


def test_the_record_is_looked_at_and_written_under_the_lock_of_the_store(tmp_path):
    store = Watched(tmp_path)
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    store.seen.clear()
    assert backend._settle("k")
    assert {"read", "write"} == {what for what, _ in store.seen}
    assert all(under_lock for _, under_lock in store.seen)


def test_a_process_launched_by_a_subclass_in_its_own_way_is_dropped(store):
    class Own:
        exitcode = 3

    backend = ProcessBackend(store)
    backend._processes["k"] = Own()
    assert not backend._settle("k") and backend._processes == {}


def test_a_store_with_a_compare_and_set_of_its_own_is_asked_for_it(tmp_path):
    store = OwnCompareAndSet(tmp_path)
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    assert backend._settle("k") and store.writes == [FAILED]


def test_an_end_is_recorded_once_whoever_asks(store):
    backend = ProcessBackend(store)

    class Slow:  # a process whose exit code takes a while to read
        launch = _Launch(store, "token", datetime.now())

        @property
        def exitcode(self):
            time.sleep(0.05)
            return -9

    backend._processes["k"] = Slow()
    recorded = []
    threads = [
        threading.Thread(target=lambda: recorded.append(backend._settle("k")))
        for _ in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(WAIT)
    assert sorted(recorded) == [False, False, False, True]


@pytest.mark.skipif(sys.platform == "win32", reason="signals")
def test_a_key_launched_again_is_never_seen_as_failed(store, monkeypatch):
    backend, written = ProcessBackend(store), []
    backend.launch(_nap, (WAIT,), {}, "k", store)
    _begun(store, "k")
    os.kill(backend._processes["k"].pid, signal.SIGKILL)
    _ended(backend, "k")
    monkeypatch.setattr(backend, "_settle", written.append)
    backend.launch(_same, (7,), {}, "k", store)
    assert written == []


def test_a_killed_run_is_not_in_flight_for_a_new_submission(store):
    backend = ProcessBackend(store)
    api.submit_task(_exit, 3, key="k", store=store, backend=backend)
    _ended(backend, "k")
    api.submit_task(_same, 7, key="k", store=store, backend=backend)
    assert ComputationHandle("k", store, backend).get_result(timeout=WAIT) == 7


def test_a_workflow_ends_when_the_process_of_a_task_is_killed(store):
    from au.workflow import TaskState, WorkflowBuilder

    builder = WorkflowBuilder(store=store, backend=ProcessBackend(store))
    workflow = builder.add_task("step", _exit, 3).build()
    workflow.execute(timeout=WAIT)
    assert workflow.tasks["step"].state == TaskState.FAILED


def test_a_key_is_launched_again_after_its_process_was_killed(store):
    backend = ProcessBackend(store)
    backend.launch(_exit, (3,), {}, "k", store)
    _ended(backend, "k")
    store["k"] = ComputationResult(None, RUNNING)
    backend.launch(_same, (7,), {}, "k", store)
    assert ComputationHandle("k", store, backend).get_result(timeout=WAIT) == 7


def test_many_threads_launch_at_once(store):
    backend, errors = ProcessBackend(store), []

    def launch(n):
        try:
            for i in range(5):
                backend.launch(_same, (n,), {}, "shared", store)
                backend.launch(_same, (n,), {}, f"{n}-{i}", store)
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=launch, args=(n,)) for n in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(WAIT)
    assert errors == []
    for n in range(4):
        handle = ComputationHandle(f"{n}-4", store, backend)
        assert handle.get_result(timeout=WAIT) == n
