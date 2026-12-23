"""A result the store cannot hold ends the job as failed; ended processes are dropped."""

import time
from datetime import date

import pytest

from au import async_compute
from au.base import (
    ComputationResult,
    ComputationStatus,
    FileSystemStore,
    ProcessBackend,
    SerializationFormat,
    ThreadBackend,
    compute_and_record,
)

WAIT = 10  # seconds: far over what these jobs take


def _today():
    return date(2020, 1, 2)


def _same(x):
    return x


def _naps(seconds):
    time.sleep(seconds)
    return seconds


@pytest.mark.parametrize("mk_backend", [ThreadBackend, ProcessBackend])
def test_a_result_that_json_cannot_hold_ends_the_job_as_failed(tmp_path, mk_backend):
    store = FileSystemStore(tmp_path)
    handle = async_compute(backend=mk_backend(store), store=store)(_today)()
    with pytest.raises(RuntimeError, match="not JSON serializable"):
        handle.get_result(timeout=WAIT)
    assert handle.get_status() == ComputationStatus.FAILED


def test_the_pickle_format_holds_it(tmp_path):
    store = FileSystemStore(tmp_path, serialization=SerializationFormat.PICKLE)
    compute_and_record(_today, (), {}, key="k", store=store, middleware=[])
    assert store["k"].value == _today()


def test_the_hook_hears_of_the_failure(tmp_path):
    class Hooks:
        heard = []

        def before_compute(self, func, args, kwargs, key): ...

        def after_compute(self, key, result):
            self.heard.append("after")

        def on_error(self, key, error):
            self.heard.append(type(error))

    store = FileSystemStore(tmp_path)
    compute_and_record(_today, (), {}, key="k", store=store, middleware=[Hooks()])
    assert Hooks.heard == [TypeError]


def test_a_failed_write_raises_and_leaves_the_record_and_no_temp_file(tmp_path):
    store = FileSystemStore(tmp_path)
    store["k"] = ComputationResult(1, ComputationStatus.COMPLETED)
    with pytest.raises(TypeError):
        store["k"] = ComputationResult({1, 2}, ComputationStatus.COMPLETED)
    assert store["k"].value == 1
    assert not list(tmp_path.rglob("*.tmp"))


def test_the_process_backend_forgets_ended_processes(tmp_path):
    store = FileSystemStore(tmp_path)
    backend = ProcessBackend(store)
    for i in range(4):
        backend.launch(_same, (i,), {}, f"k{i}", store)
        backend._processes[f"k{i}"].join(WAIT)
    assert list(backend._processes) == ["k3"]


def test_the_process_backend_keeps_a_running_process_to_terminate(tmp_path):
    store = FileSystemStore(tmp_path)
    backend = ProcessBackend(store)
    backend.launch(_naps, (WAIT,), {}, "slow", store)
    slow = backend._processes["slow"]
    backend.launch(_same, (1,), {}, "quick", store)
    assert backend._processes["slow"] is slow
    backend.terminate("slow")
    assert not slow.is_alive()
