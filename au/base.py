"""
Asynchronous computation framework with pluggable backends.

This module provides a decorator-based approach to transform synchronous functions
into asynchronous ones that return immediately with a handle to check status
and retrieve results later.

Architecture Overview:
--------------------
1. Storage abstraction (ComputationStore): Implements MutableMapping interface
2. Execution abstraction (ComputationBackend): Handles computation launching
3. Result handling (ComputationHandle): Clean API for status/result retrieval
4. Middleware system: For cross-cutting concerns like logging and metrics
5. Cleanup mechanisms: Automatic expiration of old results

Usage Patterns:
--------------
Simple file-based async:
    >>> @async_compute()
    ... def my_function(x):
    ...     return x * 2

Custom configuration (example setup):
    >>> import tempfile
    >>> with tempfile.TemporaryDirectory() as tmpdir:
    ...     store = FileSystemStore(tmpdir, ttl_seconds=3600)
    ...     backend = ProcessBackend(store, middleware=[LoggingMiddleware(), MetricsMiddleware()])
    ...     @async_compute(backend=backend, store=store)
    ...     def api_computation(data):
    ...         return data * 2
    ...     # Function is ready to use
    ...     True
    True

Shared infrastructure:
    >>> import tempfile
    >>> with tempfile.TemporaryDirectory() as tmpdir:
    ...     store = FileSystemStore(tmpdir, ttl_seconds=3600)
    ...     backend = ProcessBackend(store)
    ...     @async_compute(backend=backend, store=store)
    ...     def step1(x):
    ...         return x + 1
    ...     @async_compute(backend=backend, store=store)
    ...     def step2(x):
    ...         return x * 2
    ...     # Functions are ready to use
    ...     True
    True
"""

from abc import ABC, abstractmethod
from collections.abc import Callable, Hashable, Mapping, MutableMapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from functools import wraps
from pathlib import Path
from typing import (
    Any,
    Generic,
    Optional,
    TypeVar,
    Union,
    List,
    Dict,
    NamedTuple,
    NoReturn,
)
import builtins
import functools
import json
import logging
import multiprocessing
import os
import pickle
import time
import uuid
import warnings
import concurrent.futures
import threading
import random
import shutil
import sys
import tempfile
from contextlib import contextmanager, nullcontext
import weakref

try:  # POSIX: lets FileSystemStore exclude writers in other processes too
    import fcntl
except ImportError:  # Windows
    fcntl = None

logger = logging.getLogger(__name__)


def _au_worker_entrypoint(serialized_data: bytes) -> None:
    """
    Universal entry point for any worker processing an au task from a queue.

    Args:
        serialized_data: Pickled data containing func, args, kwargs, key,
                        store_reconstruction_info, and middleware (the
                        instances themselves, rebuilt here by unpickling)
    """
    task_data: dict = {}
    try:
        task_data = pickle.loads(serialized_data)
        func = task_data["func"]
        args = task_data["args"]
        kwargs = task_data["kwargs"]
        key = task_data["key"]
        store = _reconstruct_store(task_data["store_reconstruction_info"])
        middleware = task_data.get("middleware")
        if middleware is None:
            middleware = _reconstruct_middleware(
                task_data.get("middleware_configs", [])
            )
    except Exception as e:
        # The task could not even be set up: record that, if it says where.
        logger.error(f"Worker entrypoint failed: {_error_text(e)}", exc_info=True)
        try:
            if "key" in task_data and "store_reconstruction_info" in task_data:
                store = _reconstruct_store(task_data["store_reconstruction_info"])
                failure = ComputationResult(None, ComputationStatus.FAILED, error=e)
                _record_unless_cancelled(store, task_data["key"], failure)
        except Exception as inner_e:
            logger.error(
                f"Failed to write failed result in worker entrypoint: {inner_e}"
            )
        raise  # so the queue records the job as failed, not done

    # Outside the handler above: what compute_and_record raises (a BaseException,
    # or a failure the store would not record) reaches the queue's own record.
    compute_and_record(func, args, kwargs, key=key, store=store, middleware=middleware)


def _reconstruct_store(store_info: dict[str, Any]) -> "ComputationStore":
    """Reconstruct a ComputationStore from reconstruction info."""
    store_class = store_info["class"]

    if store_class == "FileSystemStore":
        return FileSystemStore(
            base_path=store_info["base_path"],
            suffix=store_info.get("suffix", ".json"),
            ttl_seconds=store_info.get("ttl_seconds"),
            serialization=SerializationFormat(store_info.get("serialization", "json")),
            auto_cleanup=store_info.get("auto_cleanup", True),
            cleanup_probability=store_info.get("cleanup_probability", 0.1),
        )
    else:
        raise ValueError(f"Unknown store class: {store_class}")


def _queue_payload(
    func: Callable,
    args: tuple,
    kwargs: dict,
    *,
    key: str,
    store: "ComputationStore",
    middleware: list["Middleware"],
) -> bytes:
    """The pickled task a queue worker hands to :func:`_au_worker_entrypoint`.

    The middleware travels as instances. One that does not pickle is refused
    here, at launch, by name, rather than with a bare error from the payload.
    """
    task_data = {
        "func": func,
        "args": args,
        "kwargs": kwargs,
        "key": key,
        "store_reconstruction_info": store.get_reconstruction_info(),
        "middleware": middleware,
    }
    try:
        return pickle.dumps(task_data)
    except Exception:
        for mw in middleware:
            try:
                pickle.dumps(mw)
            except Exception as e:
                raise TypeError(
                    f"The middleware {type(mw).__name__} cannot be sent to a queue "
                    f"worker, which receives it pickled ({type(e).__name__}: {e}). "
                    "Make it picklable (e.g. a __getstate__ that drops a lock or a "
                    "handle, and a __setstate__ that recreates it), or use it with "
                    "ThreadBackend or ProcessBackend."
                ) from e
        raise


def _reconstruct_middleware(
    middleware_configs: list[dict[str, Any]],
) -> list["Middleware"]:
    """Rebuild middleware from ``{"class": ..., "kwargs": ...}`` configs.

    Exists only for jobs queued by au versions (<= 0.1.4) that sent configs
    instead of the middleware instances. Those versions skipped a class they
    could not rebuild, and so does this: the job runs without it.
    """
    middleware = []
    for config in middleware_configs:
        try:
            middleware.append(config["class"](**config.get("kwargs", {})))
        except Exception as e:
            logger.warning(f"Skipping {config['class'].__name__} middleware: {e}")
    return middleware


class ComputationStatus(Enum):
    """Status of a computation task."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


#: The statuses a computation ends in. :attr:`ComputationResult.is_ready` is
#: membership in it, and a late worker's RUNNING must not overwrite any of them.
_FINISHED = frozenset(
    {ComputationStatus.COMPLETED, ComputationStatus.FAILED, ComputationStatus.CANCELLED}
)
#: What a worker's outcome must not overwrite: a cancellation is final.
_CANCELLED = frozenset({ComputationStatus.CANCELLED})


def _as_utc(moment: datetime) -> datetime:
    """``moment`` in UTC, to measure time with: a naive one is read as this
    machine's local time, as au writes it, so a daylight-saving change between
    two moments does not count (i2mint/au#39)."""
    return moment.astimezone(timezone.utc)


def _local_naive(moment: datetime) -> datetime:
    """``moment`` as this machine's naive local time, as au's own times are
    (``datetime.now()``); ``fromtimestamp`` keeps ``fold`` for the hour a
    daylight-saving change repeats."""
    return datetime.fromtimestamp(moment.timestamp()) if moment.tzinfo else moment


def moment_iso(moment: datetime | None) -> str | None:
    """ISO 8601 with its UTC offset (a naive moment read as local time), so a
    reader in another time zone reads the same instant."""
    return moment and moment.astimezone().isoformat()


#: The suffix of the key, beside each stored time, holding its UTC offset in
#: seconds. Beside it, not inside it: the time itself stays naive local, which
#: an au from before i2mint/au#39 sharing the store still reads (an offset in
#: it would make that reader's comparisons raise).
_UTC_OFFSET_SUFFIX = "_utcoffset"


def _stamp(name: str, moment: datetime | None) -> dict[str, Any]:
    """How a store writes a moment: naive local ISO under ``name``, its UTC
    offset in seconds under ``name + _UTC_OFFSET_SUFFIX``."""
    if moment is None:
        return {name: None}
    moment = _local_naive(moment)
    offset = moment.astimezone().utcoffset().total_seconds()
    return {name: moment.isoformat(), name + _UTC_OFFSET_SUFFIX: offset}


def _missing(name: str) -> NoReturn:
    """Raise for a required field a stored record lacks (read as FAILED)."""
    raise KeyError(name)


def _read_stamp(stored: Mapping[str, Any], name: str) -> datetime | None:
    """A stored moment as this machine's naive local time. One stored without
    an offset (before i2mint/au#39) is taken as written: local time."""
    text = stored.get(name)
    if not text:
        return None
    moment = datetime.fromisoformat(text)
    offset = stored.get(name + _UTC_OFFSET_SUFFIX)
    if isinstance(offset, (int, float)) and moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone(timedelta(seconds=offset)))
    return _local_naive(moment)


class ComputationCancelledError(Exception):
    """Raised by :meth:`ComputationHandle.get_result` when a computation was cancelled.

    This lets callers distinguish a deliberate user cancellation (a first-class
    :attr:`ComputationStatus.CANCELLED`) from a genuine computation failure
    (:attr:`ComputationStatus.FAILED`) without string-sniffing the error message.
    """


class SerializationFormat(Enum):
    """Supported serialization formats."""

    JSON = "json"
    PICKLE = "pickle"


@dataclass
class ComputationResult:
    """
    Result of a computation with metadata.

    >>> result = ComputationResult("done", ComputationStatus.COMPLETED)
    >>> result.is_ready
    True
    """

    value: Any
    status: ComputationStatus
    error: BaseException | None = None
    created_at: datetime = field(default_factory=datetime.now)
    completed_at: datetime | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    terminal_reason: str | None = None
    started_at: datetime | None = None  # when the run began, if a worker ran it

    def __post_init__(self):
        """Stamp ``completed_at`` on a result that is already terminal."""
        # A terminal result is stamped when made, whatever store holds it.
        if self.is_ready and self.completed_at is None:
            self.completed_at = datetime.now()

    @property
    def is_ready(self) -> bool:
        """Check if computation reached a terminal state (success, failure, or cancellation)."""
        return self.status in _FINISHED

    @property
    def duration(self) -> timedelta | None:
        """How long the run took (from the record's creation, if no start)."""
        if self.completed_at:
            return _as_utc(self.completed_at) - _as_utc(
                self.started_at or self.created_at
            )
        return None


T = TypeVar("T")


class ComputationStore(MutableMapping[str, ComputationResult], ABC):
    """
    Abstract base for storing computation results with TTL support.

    Stores should implement cleanup of expired results.
    """

    def __init__(self, *, ttl_seconds: int | None = None) -> None:
        """
        Initialize store with optional TTL.

        Args:
            ttl_seconds: Time-to-live for results in seconds
        """
        self.ttl_seconds = ttl_seconds

    @abstractmethod
    def create_key(self) -> str:
        """Generate a unique key for a new computation."""
        pass

    @abstractmethod
    def get_reconstruction_info(self) -> dict[str, Any]:
        """Get information needed to reconstruct this store in a worker process."""
        pass

    def is_expired(self, result: ComputationResult) -> bool:
        """Check if a result has expired based on TTL."""
        if self.ttl_seconds is None or not result.is_ready:
            return False

        expiry_time = _as_utc(result.created_at) + timedelta(seconds=self.ttl_seconds)
        return datetime.now(timezone.utc) > expiry_time

    @abstractmethod
    def cleanup_expired(self) -> int:
        """Remove expired results. Returns count of removed items."""
        pass

    def write_unless(
        self,
        key: str,
        result: ComputationResult,
        *,
        keep: frozenset[ComputationStatus],
        stale_after: timedelta | None = None,
    ) -> tuple[bool, ComputationResult]:
        """Write ``result`` under ``key`` unless the status stored there is in
        ``keep``; return whether it wrote, and what the store now holds.

        With ``stale_after``, a record whose status is in ``keep`` is still
        overwritten once it began (``started_at``, else ``created_at``) at least
        that long ago, compared in UTC (a naive time is taken as local): a
        lease. For a reservation not yet started, it counts from the
        reservation, so time spent queued counts too. Nothing fences the old
        record's writer: one still running past the lease may later write over
        the new record (no per-submission token yet: i2mint/au#30).

        A compare-and-set: au's conditional writes (a worker's RUNNING and
        outcome, a caller's CANCELLED) go through it, so none lands between
        another's read and write (i2mint/au#28). This default reads (with
        :meth:`_read`) and writes under :meth:`exclusive`. A store with an
        atomic conditional write of its own overrides this method whole
        instead, and answers True to :attr:`compare_and_set_spans_writers`: on
        a database, one ``UPDATE ... WHERE status NOT IN (:keep) OR
        coalesce(started_at, created_at) <= now() - :stale_after`` (the ``OR``
        only with ``stale_after``). A read that fails raises.

        >>> from au.testing import InMemoryStore
        >>> store = InMemoryStore()
        >>> done = ComputationResult(1, ComputationStatus.COMPLETED)
        >>> store.write_unless("k", done, keep=_CANCELLED)[0]
        True
        >>> store["k"] = ComputationResult(None, ComputationStatus.CANCELLED)
        >>> wrote, held = store.write_unless("k", done, keep=_CANCELLED)
        >>> wrote, held.status.value
        (False, 'cancelled')
        """
        with self.exclusive(key):
            return _set_unless(
                self, key, result, keep=keep, stale_after=stale_after, read=self._read
            )

    def _read(self, key: str) -> ComputationResult | None:
        """The record under ``key`` (None if nothing is), read with no side
        effect: :meth:`write_unless` reads under the lock that holds off every
        writer. Override where reading does more (a cleanup sweep)."""
        return self.get(key)

    @property
    def compare_and_set_spans_writers(self) -> bool:
        """Whether every compare-and-set write to this store, from whatever
        process or machine, goes through this :meth:`write_unless` (default:
        no, its lock holds off this process only). A store that can say yes (one living in a single
        process, or whose compare-and-set is atomic where the data lives) lets
        :meth:`ComputationHandle.cancel` trust it rather than restate itself."""
        return False

    def _lock_identity(self) -> Hashable:
        """What tells stores sharing one in-process lock apart: two instances
        over the same records must return the same thing (:class:`FileSystemStore`
        returns its resolved directory). By default, the instance."""
        return id(self)

    @contextmanager
    def exclusive(self, key: str):
        """Hold off every other au writer of ``key`` while the block runs.

        The default excludes writers in this process only, which covers a store
        living in one process. A store written from several processes, or
        several machines, overrides this with a lock they all share
        (:class:`FileSystemStore` does). Not reentrant.
        """
        with _in_process_lock(self._lock_identity()):
            yield


#: The in-process locks, one per store identity (``_lock_identity``, or the id of
#: a plain mapping). Weak: a lock nobody holds or waits on is dropped.
_LOCKS: "weakref.WeakValueDictionary[Hashable, threading.Lock]" = (
    weakref.WeakValueDictionary()
)
#: Guards the get-or-create in ``_LOCKS``.
_LOCKS_GUARD = threading.Lock()


def _in_process_lock(identity: Hashable) -> threading.Lock:
    """The lock of the store ``identity`` names, made on first use.

    A plain ``Lock``, not an ``RLock``: a nested ``FileSystemStore.exclusive`` in
    one thread would open and close the lock file again, and that close releases
    the outer record lock.
    """
    with _LOCKS_GUARD:
        lock = _LOCKS.get(identity)
        if lock is None:
            lock = _LOCKS[identity] = threading.Lock()
        return lock


def _forget_in_process_locks() -> None:
    """A forked child inherits each lock as it was, held if another thread of
    the parent held it at the fork, and nothing in the child would release it."""
    global _LOCKS, _LOCKS_GUARD
    _LOCKS, _LOCKS_GUARD = weakref.WeakValueDictionary(), threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_in_process_locks)


def _set_unless(
    store: MutableMapping[str, ComputationResult],
    key: str,
    result: ComputationResult,
    *,
    keep: frozenset[ComputationStatus],
    stale_after: timedelta | None = None,
    read: Callable[[str], ComputationResult | None],
) -> tuple[bool, ComputationResult]:
    """The compare-and-set's body, for a caller already holding the lock."""

    def is_stale(record: ComputationResult) -> bool:
        if stale_after is None:
            return False
        began = _as_utc(record.started_at or record.created_at)
        return datetime.now(timezone.utc) - began >= stale_after

    current = read(key)
    if current is not None and current.status in keep and not is_stale(current):
        return False, current
    store[key] = result
    return True, result


def _write_unless(
    store: MutableMapping[str, ComputationResult],
    key: str,
    result: ComputationResult,
    *,
    keep: frozenset[ComputationStatus],
    stale_after: timedelta | None = None,
) -> tuple[bool, ComputationResult]:
    """:meth:`ComputationStore.write_unless` for any mapping au writes to: the
    store's own for a :class:`ComputationStore`; for a plain mapping, the same
    read and write under its in-process lock.

    >>> store = {}
    >>> done = ComputationResult(1, ComputationStatus.COMPLETED)
    >>> _write_unless(store, "k", done, keep=_CANCELLED)[0]
    True
    >>> store["k"] = ComputationResult(None, ComputationStatus.CANCELLED)
    >>> _write_unless(store, "k", done, keep=_CANCELLED)[1].status.value
    'cancelled'
    """
    if isinstance(store, ComputationStore):
        # Only when set: a store overriding write_unless from before stale_after
        # existed keeps working where no lease is used.
        lease = {} if stale_after is None else {"stale_after": stale_after}
        return store.write_unless(key, result, keep=keep, **lease)
    with _in_process_lock(id(store)):
        return _set_unless(
            store, key, result, keep=keep, stale_after=stale_after, read=store.get
        )


#: On Windows a file another handle has open cannot be replaced (``os.replace``)
#: or opened while it is being replaced: both raise ``PermissionError`` for the
#: few milliseconds a reader or writer holds it. Elsewhere that error is real.
_RETRY_PERMISSION_ERRORS = sys.platform == "win32"
_PERMISSION_RETRIES = 50
_PERMISSION_RETRY_SECONDS = 0.01


def _retrying_on_windows(operation: Callable[[], Any]) -> Any:
    """``operation()``, retried briefly while Windows holds the file (au#10)."""
    for attempt in range(_PERMISSION_RETRIES):
        try:
            return operation()
        except PermissionError:
            if not _RETRY_PERMISSION_ERRORS or attempt == _PERMISSION_RETRIES - 1:
                raise
            time.sleep(_PERMISSION_RETRY_SECONDS)


#: Where ``FileSystemStore`` writes a result before renaming it into place.
_WRITING_DIR = ".writing"
#: The file, in ``_WRITING_DIR``, that ``FileSystemStore.exclusive`` locks.
#: Nothing may sweep it out of ``_WRITING_DIR`` (a cleanup of stray temp files):
#: a process that opens a new file of that name holds a lock nobody else sees.
_LOCK_FILE = "lock"
#: Directories already warned about having no record locks (one warning each).
_UNLOCKABLE_DIRS: set[Path] = set()


class StoredError(Exception):
    """Stands in, after a store's round trip, for an error au does not rebuild
    as itself: any class but a builtin ``Exception`` one, or one whose rebuilt
    message would differ. Its class is named after the original and shown as
    ``au.stored.<module>.<name>`` (``type_name`` holds the original's full
    name); its message is the original's. ``except`` the original class does
    not match it: test ``isinstance(error.__cause__, au.StoredError)`` on what
    ``get_result`` raises.
    """

    type_name: str = ""

    def __reduce__(self):
        """Pickle a stand-in error by its type name and message."""
        if not self.type_name:  # a plain StoredError: pickles as any exception
            return super().__reduce__()
        # A stand-in's class is made at run time: pickle the recipe, which
        # keeps its type name and message (not other arguments or attributes).
        return _stand_in, (self.type_name, str(self))


#: Where stand-in classes say they come from, so a traceback shows one for what it is.
_STAND_IN_MODULE = "au.stored"
#: Distinct stand-in classes kept; past that a type name gets a fresh class.
_STAND_IN_CACHE_SIZE = 1024


def _error_text(error: BaseException) -> str:
    """``str(error)``, or the name of its class when that is empty (a bare
    ``KeyboardInterrupt`` or ``CancelledError``) or raises.

    >>> _error_text(ValueError("no")), _error_text(ValueError())
    ('no', 'ValueError')
    """
    try:
        text = str(error)
    except Exception:
        text = ""
    return text or type(error).__name__


def _error_identity(error: BaseException | None) -> dict[str, Any]:
    """What a store keeps, besides the message, to rebuild ``error``: its
    class's full name, and its arguments when they survive JSON."""
    if error is None:
        return {}
    cls = type(error)
    identity: dict[str, Any] = {"error_type": f"{cls.__module__}.{cls.__qualname__}"}
    try:
        json.dumps(error.args)
    except (TypeError, ValueError):
        return identity
    return {**identity, "error_args": list(error.args)}


def _rebuilt_error(message: str, type_name: Any, args: Any) -> BaseException:
    """The error a stored record describes (i2mint/au#24 item 4).

    A builtin ``Exception`` class (``ValueError``, ``KeyError``...) is rebuilt
    as itself, from its arguments or else its message, when that gives back
    the stored message; anything else is a :class:`StoredError` named after it
    (importing a class a stored record names is not safe, and rebuilding a
    ``SystemExit`` would make ``raise result.error`` exit). A record from before
    ``error_type`` was kept, or a malformed one, reads as ``Exception(message)``.
    """
    if not isinstance(type_name, str) or not type_name:
        return Exception(message)
    module, _, name = type_name.rpartition(".")
    cls = getattr(builtins, name, None) if module == "builtins" else None
    if isinstance(cls, type) and issubclass(cls, Exception):
        attempts = ([args] if isinstance(args, list) else []) + [[message]]
        for attempt in attempts:
            try:
                error = cls(*attempt)
            except Exception:
                continue
            if _error_text(error) == message:
                return error
    return _stand_in(type_name, message)


def _stand_in(type_name: str, message: str) -> StoredError:
    return _stand_in_class(type_name)(message)


@functools.lru_cache(maxsize=_STAND_IN_CACHE_SIZE)
def _stand_in_class(type_name: str) -> type[StoredError]:
    return type(
        type_name.rpartition(".")[2],
        (StoredError,),
        {
            "type_name": type_name,
            "__module__": _STAND_IN_MODULE,
            "__qualname__": type_name,
        },
    )


class _InvalidStoreKey(ValueError, KeyError):
    """A key the store cannot hold: a KeyError too, so ``in`` and ``get`` answer."""

    __str__ = Exception.__str__  # KeyError's shows the repr of the message


class FileSystemStore(ComputationStore):
    """
    Store computation results in the filesystem with automatic cleanup.

    A key, followed by ``suffix``, is the name of its file: one that cannot be a file
    name (with a ``/``, say) is refused with a ``ValueError`` that is a ``KeyError`` too.

    >>> import tempfile
    >>> with tempfile.TemporaryDirectory() as tmpdir:
    ...     store = FileSystemStore(tmpdir, ttl_seconds=3600)
    ...     key = store.create_key()
    ...     store[key] = ComputationResult(42, ComputationStatus.COMPLETED)
    ...     store[key].value
    42
    """

    def __init__(
        self,
        base_path: str | Path,
        *,
        suffix: str = ".json",
        ttl_seconds: int | None = None,
        serialization: SerializationFormat = SerializationFormat.JSON,
        auto_cleanup: bool = True,
        cleanup_probability: float = 0.1,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        super().__init__(ttl_seconds=ttl_seconds)
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)
        self.suffix = suffix
        self.serialization = serialization
        self.auto_cleanup = auto_cleanup
        self.cleanup_probability = cleanup_probability

    def create_key(self) -> str:
        """Generate a unique filename."""
        return str(uuid.uuid4())

    @property
    def compare_and_set_spans_writers(self) -> bool:
        """Yes, where record locks work in this directory (POSIX, and not a
        filesystem found to refuse them). It is this process's finding: it
        assumes the other writers' locks work too, which a filesystem whose
        lock service fails for some processes only would belie."""
        return fcntl is not None and self._lock_identity() not in _UNLOCKABLE_DIRS

    def _lock_identity(self) -> Hashable:
        """The directory: two instances over one directory share a lock."""
        return self.base_path.resolve()

    @contextmanager
    def exclusive(self, key: str):
        """Exclude every au writer of this directory, in any process, where
        POSIX record locks exist; elsewhere (Windows, or a filesystem without
        locks), the writers in this process.

        A record lock (``lockf``), not ``flock``: a forked child does not
        inherit it, where it shares an ``flock`` held by the parent at the fork
        and then blocks on it for good. Record locks do not exclude the threads
        of one process, hence the in-process lock around it, which also keeps
        one thread's close of the lock file from releasing another's lock. The
        lock file, one per directory, sits in the writing subdirectory so it
        never looks like a key; a process killed holding it releases it.
        """
        with super().exclusive(key), self._locked_file() or nullcontext():
            yield

    def _locked_file(self):
        """The directory's lock file, opened and locked; None where it cannot
        be (no ``fcntl``, or a filesystem that refuses record locks: NFS without
        lockd, some FUSE mounts), which is logged once per directory."""
        if fcntl is None:
            return None
        lock_dir = self.base_path / _WRITING_DIR
        try:
            lock_dir.mkdir(exist_ok=True)
            handle = open(lock_dir / _LOCK_FILE, "a")
        except OSError as error:
            return self._unlocked(error)
        try:
            fcntl.lockf(handle, fcntl.LOCK_EX)
        except OSError as error:
            handle.close()
            return self._unlocked(error)
        return handle

    def _unlocked(self, error: OSError) -> None:
        """Warn, once per directory, that its writers in other processes are
        not held off (called under the directory's in-process lock)."""
        directory = self._lock_identity()
        if directory not in _UNLOCKABLE_DIRS:
            _UNLOCKABLE_DIRS.add(directory)
            logger.warning(
                f"No file lock in {directory} ({error}): au writes there exclude "
                "the writers of this process only"
            )
        return None

    def get_reconstruction_info(self) -> dict[str, Any]:
        """Get information needed to reconstruct this FileSystemStore in a worker process."""
        return {
            "class": "FileSystemStore",
            "base_path": str(self.base_path),
            "suffix": self.suffix,
            "ttl_seconds": self.ttl_seconds,
            "serialization": self.serialization.value,
            "auto_cleanup": self.auto_cleanup,
            "cleanup_probability": self.cleanup_probability,
        }

    def _get_path(self, key: str) -> Path:
        """Get the full path for a key: a file directly in the store's folder."""
        name = f"{key}{self.suffix}"
        if (
            name in ("", ".", "..")
            or any(char in name for char in "/\\\0")
            or Path(name).name != name  # on Windows, a drive
        ):
            raise _InvalidStoreKey(f"Not a file name, so not a key: {key!r}")
        return self.base_path / name

    def _maybe_cleanup(self) -> None:
        """Randomly trigger cleanup based on probability."""
        if self.auto_cleanup and self.ttl_seconds:
            import random

            if random.random() < self.cleanup_probability:
                self.cleanup_expired()

    def _serialize(self, result: ComputationResult) -> bytes:
        """Serialize result based on configured format."""
        data = {
            "value": result.value,
            "status": result.status.value,
            "error": _error_text(result.error) if result.error else None,
            **_stamp("created_at", result.created_at),
            **_stamp("completed_at", result.completed_at),
            "metadata": result.metadata,
            "terminal_reason": result.terminal_reason,
            **_stamp("started_at", result.started_at),
            **_error_identity(result.error),
        }

        if self.serialization == SerializationFormat.JSON:
            return json.dumps(data).encode()
        else:  # PICKLE
            return pickle.dumps(data)

    def _deserialize(self, data: bytes) -> ComputationResult:
        """Deserialize result based on configured format."""
        if self.serialization == SerializationFormat.JSON:
            obj = json.loads(data.decode())
        else:  # PICKLE
            obj = pickle.loads(data)

        result = ComputationResult(
            value=obj.get("value"),
            status=ComputationStatus(obj["status"]),
            error=(
                _rebuilt_error(
                    obj["error"], obj.get("error_type"), obj.get("error_args")
                )
                if obj.get("error")
                else None
            ),
            created_at=_read_stamp(obj, "created_at") or _missing("created_at"),
            metadata=obj.get("metadata", {}),
            terminal_reason=obj.get("terminal_reason"),
            started_at=_read_stamp(obj, "started_at"),
        )
        # What was stored, not the read time __post_init__ would stamp.
        result.completed_at = _read_stamp(obj, "completed_at")
        return result

    def __getitem__(self, key: str) -> ComputationResult:
        """The stored result for ``key`` (``KeyError`` if absent); may trigger an automatic cleanup."""
        self._maybe_cleanup()
        return self._read(key)

    def _read(self, key: str) -> ComputationResult:
        """Read ``key`` without the chance of an automatic cleanup."""
        path = self._get_path(key)

        if not path.exists():
            return ComputationResult(None, ComputationStatus.PENDING)

        try:
            with _retrying_on_windows(lambda: open(path, "rb")) as f:
                data = f.read()
                if not data:
                    # Empty file: treat as failed
                    return ComputationResult(
                        None,
                        ComputationStatus.FAILED,
                        error=Exception(
                            f"Result file for key {key} is empty or incomplete."
                        ),
                    )
                return self._deserialize(data)
        except Exception as e:
            logger.error(f"Failed to read result for key {key}: {e}")
            return ComputationResult(None, ComputationStatus.FAILED, error=e)

    def __setitem__(self, key: str, result: ComputationResult) -> None:
        """Store ``result`` under ``key``.

        A value the serialization format cannot hold raises (a ``TypeError`` from
        JSON, say), and the stored record stays as it was. A write the filesystem
        refuses is logged, not raised.
        """
        path = self._get_path(key)
        data = self._serialize(result)

        # A temp file of its own per write, on the same filesystem so the rename
        # is atomic. A shared ``<key>.json.tmp`` let two writers of one key (the
        # worker's RUNNING and the caller's CANCELLED) interleave bytes into one
        # file, which a reader saw as ``Extra data`` (i2mint/au#6). It lives in a
        # subdirectory so no suffix can make it look like a key to ``__iter__``,
        # and its name does not grow the key's.
        tmp_dir = self.base_path / _WRITING_DIR
        tmp_path = tmp_dir / f"{uuid.uuid4().hex}.tmp"
        try:
            tmp_dir.mkdir(exist_ok=True)
            with open(tmp_path, "wb") as f:
                f.write(data)
            _retrying_on_windows(lambda: tmp_path.replace(path))
        except Exception as e:
            logger.error(f"Failed to write result for key {key}: {e}")
            tmp_path.unlink(missing_ok=True)

    def __delitem__(self, key: str) -> None:
        """Delete the result stored under ``key``."""
        self._get_path(key).unlink(missing_ok=True)

    def __iter__(self):
        """Iterate over the stored keys."""
        return (p.stem for p in self.base_path.glob(f"*{self.suffix}"))

    def __len__(self) -> int:
        """Number of stored results."""
        return sum(1 for _ in self)

    def get_reconstruction_info(self) -> dict[str, Any]:
        """Get information needed to reconstruct this FileSystemStore in a worker process."""
        return {
            "class": "FileSystemStore",
            "base_path": str(self.base_path),
            "suffix": self.suffix,
            "ttl_seconds": self.ttl_seconds,
            "serialization": self.serialization.value,
            "auto_cleanup": self.auto_cleanup,
            "cleanup_probability": self.cleanup_probability,
        }

    def cleanup_expired(self) -> int:
        """Remove expired results from filesystem."""
        removed = 0
        for key in list(self):  # Create list to avoid modification during iteration
            try:
                # Not `self[key]`: that may start an automatic cleanup of its
                # own, which removes the very items this call is counting
                # (a 10% flake in `test_cleanup_expired`, i2mint/au#6).
                result = self._read(key)
                if self.is_expired(result):
                    del self[key]
                    removed += 1
                    logger.debug(f"Cleaned up expired result: {key}")
            except Exception as e:
                logger.error(f"Error during cleanup of {key}: {e}")

        if removed > 0:
            logger.info(f"Cleaned up {removed} expired results")

        return removed


class Middleware(ABC):
    """Base class for middleware components."""

    @abstractmethod
    def before_compute(
        self, func: Callable, args: tuple, kwargs: dict, key: str
    ) -> None:
        """Called before computation starts."""
        pass

    @abstractmethod
    def after_compute(self, key: str, result: ComputationResult) -> None:
        """Called after computation completes."""
        pass

    @abstractmethod
    def on_error(self, key: str, error: BaseException) -> None:
        """Called when computation fails (``error`` may be a BaseException)."""
        pass


class LoggingMiddleware(Middleware):
    """
    Middleware for logging computation lifecycle.

    >>> LoggingMiddleware(level=logging.INFO).level
    20
    >>> LoggingMiddleware(level="INFO").level
    20
    """

    def __init__(
        self, *, level: int | str = logging.DEBUG, logger_name: str | None = None
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        if isinstance(level, str):  # a level name: exact, else case-insensitive
            resolved = logging.getLevelName(level)
            if not isinstance(resolved, int):
                resolved = logging.getLevelName(level.upper())
            if not isinstance(resolved, int):
                raise ValueError(f"Unknown logging level name: {level!r}")
            level = resolved
        elif not isinstance(level, int):
            raise TypeError(f"level must be an int or a level name, not {level!r}")
        self.level = level
        self.logger = logging.getLogger(logger_name or __name__)

    def before_compute(
        self, func: Callable, args: tuple, kwargs: dict, key: str
    ) -> None:
        """Log computation start."""
        self.logger.log(self.level, f"Starting computation {key} for {func.__name__}")

    def after_compute(self, key: str, result: ComputationResult) -> None:
        """Log computation completion."""
        duration = result.duration
        duration_str = f" in {duration.total_seconds():.2f}s" if duration else ""
        self.logger.log(self.level, f"Completed computation {key}{duration_str}")

    def on_error(self, key: str, error: BaseException) -> None:
        """Log computation error."""
        self.logger.error(
            f"Computation {key} failed: {_error_text(error)}", exc_info=True
        )


class MetricsMiddleware(Middleware):
    """
    Middleware for collecting computation metrics, in the copy that runs the
    computation.

    Every backend but ThreadBackend runs a copy (a child process's, or one a
    queue worker unpickled), so there the instance you hold counts nothing. Use
    :class:`SharedMetricsMiddleware` with ProcessBackend to count across
    processes.

    >>> metrics = MetricsMiddleware()
    >>> metrics.get_stats()
    {'total': 0, 'completed': 0, 'failed': 0, 'avg_duration': 0.0}
    """

    def __init__(self) -> None:
        """Create the object; the arguments are described in the class docstring."""
        self.total_computations = 0
        self.completed_computations = 0
        self.failed_computations = 0
        self.total_duration = 0.0
        self._lock = multiprocessing.Lock()

    def __getstate__(self) -> dict[str, Any]:
        """Pickle the counts, not the lock, which only crosses by inheritance."""
        return {k: v for k, v in self.__dict__.items() if k != "_lock"}

    def __setstate__(self, state: dict[str, Any]) -> None:
        """Restore the counts and make a fresh lock."""
        self.__dict__.update(state)
        self._lock = multiprocessing.Lock()

    def before_compute(
        self, func: Callable, args: tuple, kwargs: dict, key: str
    ) -> None:
        """Increment total computations."""
        with self._lock:
            self.total_computations += 1

    def after_compute(self, key: str, result: ComputationResult) -> None:
        """Update completion metrics."""
        with self._lock:
            self.completed_computations += 1
            if result.duration:
                self.total_duration += result.duration.total_seconds()

    def on_error(self, key: str, error: BaseException) -> None:
        """Update failure metrics."""
        with self._lock:
            self.failed_computations += 1

    def get_stats(self) -> dict[str, Any]:
        """Get current metrics."""
        with self._lock:
            avg_duration = (
                self.total_duration / self.completed_computations
                if self.completed_computations > 0
                else 0.0
            )
            return {
                "total": self.total_computations,
                "completed": self.completed_computations,
                "failed": self.failed_computations,
                "avg_duration": avg_duration,
            }


class SharedMetricsMiddleware(Middleware):
    """Metrics middleware using shared memory for multiprocessing."""

    def __init__(
        self,
        total_computations=None,
        completed_computations=None,
        failed_computations=None,
        total_duration=None,
        lock=None,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        import multiprocessing

        self.total_computations = total_computations or multiprocessing.Value("i", 0)
        self.completed_computations = completed_computations or multiprocessing.Value(
            "i", 0
        )
        self.failed_computations = failed_computations or multiprocessing.Value("i", 0)
        self.total_duration = total_duration or multiprocessing.Value("d", 0.0)
        self._lock = lock or multiprocessing.Lock()

    def before_compute(self, func, args, kwargs, key) -> None:
        """Count one more computation."""
        with self._lock:
            self.total_computations.value += 1

    def after_compute(self, key, result) -> None:
        """Count one more completion and add its duration."""
        with self._lock:
            self.completed_computations.value += 1
            if result.duration:
                self.total_duration.value += result.duration.total_seconds()

    def on_error(self, key, error) -> None:
        """Count one more failure."""
        with self._lock:
            self.failed_computations.value += 1

    def get_stats(self) -> dict:
        """Totals so far: ``total``, ``completed``, ``failed`` and ``avg_duration`` (seconds)."""
        with self._lock:
            completed = self.completed_computations.value
            avg_duration = (
                self.total_duration.value / completed if completed > 0 else 0.0
            )
            return {
                "total": self.total_computations.value,
                "completed": completed,
                "failed": self.failed_computations.value,
                "avg_duration": avg_duration,
            }

    def get_shared_state(self):
        """The shared counters and lock, to pass to another process's middleware."""
        return dict(
            total_computations=self.total_computations,
            completed_computations=self.completed_computations,
            failed_computations=self.failed_computations,
            total_duration=self.total_duration,
            lock=self._lock,
        )


class ComputationBackend(ABC):
    """Abstract base for computation execution backends."""

    def __init__(self, middleware: list[Middleware] | None = None) -> None:
        """Create the object; the arguments are described in the class docstring."""
        self.middleware = middleware or []

    @abstractmethod
    def launch(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        key: str,
        store: "ComputationStore | None" = None,
    ) -> None:
        """
        Launch the computation asynchronously.

        The backend should execute ``func(*args, **kwargs)`` and store the result
        under ``key``. The result store is resolved by :meth:`_resolve_store`:
        ``store`` (passed per-launch by the simple ``au.api`` surface) takes
        precedence, falling back to the backend's own ``self.store`` (set at
        construction by the ``async_compute`` decorator path).
        """
        pass

    def _resolve_store(
        self, store: "ComputationStore | None" = None
    ) -> "ComputationStore":
        """Resolve the effective result store for a launch.

        Prefers the per-launch ``store`` argument, then the backend's own
        ``self.store``. Raises if neither is available so the failure is
        immediate and legible rather than a later ``AttributeError``.
        """
        store = store if store is not None else getattr(self, "store", None)
        if store is None:
            raise ValueError(
                f"{type(self).__name__}.launch requires a result store: pass one "
                f"to launch(..., store=...) or construct the backend with a store."
            )
        return store

    def terminate(self, key: str) -> None:
        """Attempt to terminate the computation. Default: do nothing."""
        pass

    def _settle(self, key: str) -> bool:
        """Record the end of a computation that ended without recording it, if this
        backend can tell. Return whether this wrote something. Default: it cannot."""
        return False


def _settled(backend: Any, key: str) -> bool:
    """:meth:`ComputationBackend._settle` of any backend, or of none."""
    settle = getattr(backend, "_settle", None)
    return settle is not None and settle(key)


def call_hooks(middleware: list["Middleware"], hook: str, *args) -> None:
    """Call ``hook`` on every middleware, whatever the others raise.

    A failing hook is logged. A ``BaseException`` from one is re-raised once all
    have run, so one hook cannot leave another middleware's key registered.
    """
    interrupt = None
    for mw in middleware:
        try:
            getattr(mw, hook)(*args)
        except Exception:
            logger.exception(f"Middleware {mw.__class__.__name__} {hook} failed")
        except BaseException as e:
            if interrupt is None:
                interrupt = e
            else:
                logger.exception(f"Middleware {mw.__class__.__name__} {hook} failed")
    if interrupt is not None:
        raise interrupt


def compute_and_record(
    func: Callable,
    args: tuple,
    kwargs: dict,
    *,
    key: str,
    store: "ComputationStore",
    middleware: list["Middleware"],
    launch: str | None = None,
) -> None:
    """Run ``func``, record its outcome under ``key``, and drive the middleware.

    The body the thread and queue workers run, and ProcessBackend's child. Once
    ``before_compute`` has run, exactly one of ``after_compute`` / ``on_error``
    runs too, whatever fails (a hook, the RUNNING write, the COMPLETED write, the
    FAILED write), so middleware that registers a key in one can always release
    it in the other. A ``BaseException`` (``asyncio.CancelledError``,
    ``SystemExit``, even ``sys.exit(0)``) is recorded as FAILED like any error,
    then re-raised (i2mint/au#12). A cancellation already recorded is final.
    ``launch`` names this run in its RUNNING record's metadata, for a backend that has
    to tell it from another run under the same key.
    """
    started = None
    try:
        call_hooks(middleware, "before_compute", func, args, kwargs, key)
        started = datetime.now()  # on RUNNING too, so a running job shows it
        _mark_running(store, key, started_at=started, launch=launch)
        value = func(*args, **kwargs)
        result = _record_unless_cancelled(
            store,
            key,
            ComputationResult(value, ComputationStatus.COMPLETED, started_at=started),
        )
    except BaseException as error:
        failure = ComputationResult(
            None, ComputationStatus.FAILED, error=error, started_at=started
        )
        unrecorded = None
        try:
            _record_unless_cancelled(store, key, failure)
        except Exception as e:
            unrecorded = e
        call_hooks(middleware, "on_error", key, error)
        if unrecorded is not None:
            logger.error(f"Could not record the failure of {key}: {unrecorded!r}")
        if not isinstance(error, Exception):
            raise
        if unrecorded is not None:
            # The store holds RUNNING for good: fail loudly, so the worker's
            # failure shows and a synchronous caller can record it itself.
            raise unrecorded from error
    else:
        call_hooks(middleware, "after_compute", key, result)


def _record_unless_cancelled(
    store: "ComputationStore", key: str, result: ComputationResult
) -> ComputationResult:
    """Record a worker's outcome unless the caller cancelled meanwhile, and
    return what the store now holds.

    A thread cannot be killed, so a cancelled one runs on; its outcome must not
    turn the cancellation back into COMPLETED or FAILED. A read that fails means
    "not known to be cancelled": the outcome is written rather than lost.
    """
    try:
        return _write_unless(store, key, result, keep=_CANCELLED)[1]
    except Exception as error:
        logger.warning(
            f"Compare-and-set of {key} failed ({error!r}); trying a plain write"
        )
    store[key] = result
    return result


def _mark_running(
    store: "ComputationStore",
    key: str,
    *,
    started_at: datetime | None = None,
    launch: str | None = None,
) -> None:
    """Record RUNNING, unless the computation was already cancelled or finished.

    A worker starts after the caller may have cancelled it; writing RUNNING over
    that CANCELLED makes the cancellation disappear (i2mint/au#6), and so does a
    CANCELLED written between this read and this write (i2mint/au#28).
    """
    running = ComputationResult(
        None,
        ComputationStatus.RUNNING,
        started_at=started_at,
        metadata={} if launch is None else {"launch": launch},
    )
    _write_unless(store, key, running, keep=_FINISHED)


def _explained_start_failure(error: Exception) -> Exception:
    """The error to raise when a process could not be started.

    Where processes are spawned (Windows; macOS and Python 3.14 by default if
    the start method is changed) the work crosses by pickle at ``start()``: a
    lambda, a local function, or a name rebound by a decorator fails there with
    an error that does not say so, and so does middleware holding a lock or a
    handle. Starting is the only honest test of what a spawned process accepts
    (a ``multiprocessing.Queue`` pickles only then).
    """
    # Pickling failures surface as PicklingError, TypeError ("cannot pickle ...")
    # or AttributeError ("Can't get local object ...").
    pickling = isinstance(error, (pickle.PicklingError, TypeError, AttributeError))
    if multiprocessing.get_start_method() == "fork" or not pickling:
        return error
    return ValueError(
        f"The work cannot be sent to a spawned process ({type(error).__name__}: "
        f"{error}). The start method is {multiprocessing.get_start_method()!r}, "
        "which pickles the function, its arguments and the middleware: use a "
        "module-level function and middleware that pickles (e.g. give it a "
        "__getstate__ that drops a lock or a handle), or ThreadBackend."
    )


class ProcessBackend(ComputationBackend):
    """Execute computations in separate processes with middleware support.

    A process that is killed leaves its task RUNNING until that is noticed, which
    nothing does by itself: the task is recorded as FAILED when it is next asked about
    through this backend (a handle, the simple API, a workflow, the HTTP interfaces),
    submitted again, at the next launch, or at a ``terminate``. The middleware ran in
    that process, and hears nothing of it.

    Not noticed: a process that ends by itself, with an exit code, before it wrote
    anything for a key without a reservation (a launch by ``async_compute``), since that
    reads as a deleted record; and, in a store that does not keep ``metadata``, a run
    that had started.
    """

    def __init__(
        self,
        store: ComputationStore | None = None,
        middleware: list[Middleware] | None = None,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        super().__init__(middleware)
        self.store = store
        self._ensure_fork_method()
        self._processes = {}

    def _ensure_fork_method(self) -> None:
        """Prefer ``fork`` for better pickling compatibility, where it exists.

        ``fork`` does not exist on Windows, where asking for it raises
        ``ValueError`` (i2mint/au#7): there the platform default (``spawn``) is
        kept, and ``launch`` checks that the function can be pickled.
        """
        if "fork" not in multiprocessing.get_all_start_methods():
            return
        try:
            current_method = multiprocessing.get_start_method()
            if current_method != "fork":
                multiprocessing.set_start_method("fork", force=True)
        except RuntimeError:
            # Start method already set, which is fine
            pass

    def launch(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        key: str,
        store: ComputationStore | None = None,
    ) -> None:
        """Launch computation in a new process.

        The middleware goes to the child with the work and runs there only, so
        each ``before_compute`` is released by an ``after_compute`` or
        ``on_error`` in the same process (i2mint/au#14). Count across processes
        with :class:`SharedMetricsMiddleware`; a plain one counts in the child.
        """
        store = self._resolve_store(store)
        self._forget_ended_processes(relaunched=key)
        launch = _Launch(store, uuid.uuid4().hex, datetime.now())
        process = multiprocessing.Process(
            target=compute_and_record,
            args=(func, args, kwargs),
            kwargs=dict(
                key=key, store=store, middleware=self.middleware, launch=launch.token
            ),
        )
        process.launch = launch
        with self._lock():
            self._processes[key] = process
        try:
            process.start()
        except Exception as e:
            with self._lock():
                if self._processes.get(key) is process:
                    del self._processes[key]
            raise _explained_start_failure(e) from e

    def _lock(self) -> threading.Lock:
        """Held for each look at the processes; anew in a forked child, as the
        stores' locks are."""
        return _in_process_lock((ProcessBackend, id(self)))

    def _forget_ended_processes(self, *, relaunched: str) -> None:
        """Drop the processes that have ended: each one kept holds open files.

        That of the key being ``relaunched`` is replaced by the caller: the record
        under the key is the new launch's by now.
        """
        for key in list(self._processes):
            if key != relaunched:
                self._settle(key)

    def _settle(self, key: str) -> bool:
        """Drop the process of ``key`` if it has ended, and record its end if it did
        not. Return whether this was recorded.

        By ``exitcode``, not ``is_alive()``, which is also False for a process
        another thread has registered but not started yet.
        """
        with self._lock():
            process = self._processes.get(key)
            if process is None or (exitcode := process.exitcode) is None:
                return False
            del self._processes[key]
        launch = getattr(process, "launch", None)  # a subclass may launch otherwise
        if launch is None:
            return False
        try:
            return _record_end(launch, key, exitcode)
        except Exception as e:
            logger.error(f"Could not record the end of {key}, will try again: {e!r}")
            with self._lock():
                self._processes.setdefault(key, process)  # unless launched again
            return False

    def terminate(self, key: str) -> None:
        """Terminate the process computing ``key``, if it is still running."""
        proc = self._processes.get(key)
        if proc and proc.is_alive():
            proc.terminate()
            proc.join()
        self._settle(key)


def _read_or_pending(store: "ComputationStore", key: str) -> ComputationResult:
    """The record under ``key``, or a PENDING one, as FileSystemStore gives, if the
    store has none."""
    try:
        return store[key]
    except KeyError:
        return ComputationResult(None, ComputationStatus.PENDING)


class _Launch(NamedTuple):
    """What tells a launch of a ProcessBackend from others under the same key."""

    store: "ComputationStore"
    token: str
    launched_at: datetime


def _is_unfinished(
    launch: _Launch, record: ComputationResult | None, exitcode: int
) -> bool:
    """Whether ``record`` is of ``launch``, whose process has ended, without an outcome.

    Another run may hold the key by now, from this process or another one.
    """
    if record is None or record.status == ComputationStatus.PENDING:
        # Nothing was written, or it is deleted: only a process that was killed
        # cannot have recorded its outcome first.
        return exitcode < 0
    if record.status != ComputationStatus.RUNNING:
        return False
    if (record.metadata or {}).get("launch") == launch.token:
        return True
    # The reservation made for this launch, if the process never wrote
    return (
        exitcode != 0
        and record.started_at is None
        and _as_utc(record.created_at) <= _as_utc(launch.launched_at)
    )


def _record_end(launch: _Launch, key: str, exitcode: int) -> bool:
    """Record a launch whose process ended with ``exitcode`` as FAILED if it has no
    outcome. Return whether it was written; an ``OSError`` if the store did not keep it
    (FileSystemStore only logs a write that fails)."""
    store = launch.store

    def write(read: Callable, set_: Callable) -> bool:
        record = read(key)
        if not _is_unfinished(launch, record, exitcode):
            return False
        how = f"by signal {-exitcode}" if exitcode < 0 else f"with exit code {exitcode}"
        error = RuntimeError(f"The task's process ended {how}, without an outcome")
        started_at = None if record is None else record.started_at
        failure = ComputationResult(
            None, ComputationStatus.FAILED, error=error, started_at=started_at
        )
        wrote = set_(key, failure)
        if wrote and _is_unfinished(launch, read(key), exitcode):
            raise OSError("the store did not keep the record")
        return wrote

    def set_item(key: str, result: ComputationResult) -> bool:
        store[key] = result
        return True

    if not isinstance(store, ComputationStore):
        with _in_process_lock(id(store)):
            return write(store.get, set_item)
    if type(store).write_unless is not ComputationStore.write_unless:
        # Its compare-and-set is its own, and has no such condition: checked before. So
        # a run submitted again elsewhere between the two reads as FAILED until it ends.
        return write(
            store._read,
            lambda key, result: store.write_unless(key, result, keep=_FINISHED)[0],
        )
    with store.exclusive(key):
        return write(store._read, set_item)


class StdLibQueueBackend(ComputationBackend):
    """
    Execute computations using Python's standard library concurrent.futures.

    This backend uses ThreadPoolExecutor or ProcessPoolExecutor for in-memory
    task queuing. Not persistent across application restarts.
    """

    def __init__(
        self,
        store: ComputationStore | None = None,
        max_workers: int = 5,
        use_processes: bool = True,
        middleware: list[Middleware] | None = None,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        super().__init__(middleware)
        self.store = store
        self.max_workers = max_workers
        self.use_processes = use_processes
        self.executor_cls = (
            concurrent.futures.ProcessPoolExecutor
            if use_processes
            else concurrent.futures.ThreadPoolExecutor
        )
        self._executor: None | (
            concurrent.futures.ThreadPoolExecutor
            | concurrent.futures.ProcessPoolExecutor
        ) = None
        self._futures: dict[str, concurrent.futures.Future] = {}
        self._started = False

    def _ensure_started(self) -> None:
        """Lazy initialization of the executor."""
        if not self._started:
            self._executor = self.executor_cls(max_workers=self.max_workers)
            self._started = True

    def launch(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        key: str,
        store: ComputationStore | None = None,
    ) -> None:
        """Launch computation using executor."""
        store = self._resolve_store(store)
        self._ensure_started()

        # Serialize task data
        serialized_data = _queue_payload(
            func, args, kwargs, key=key, store=store, middleware=self.middleware
        )

        # Submit to executor
        future = self._executor.submit(_au_worker_entrypoint, serialized_data)
        self._futures[key] = future

    def terminate(self, key: str) -> None:
        """Attempt to cancel a running task."""
        future = self._futures.get(key)
        if future:
            future.cancel()
            self._futures.pop(key, None)

    def shutdown(self) -> None:
        """Shutdown the executor."""
        if self._executor:
            self._executor.shutdown(wait=True)
            self._started = False

    def __enter__(self):
        """Context manager entry."""
        self._ensure_started()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.shutdown()


def _value_of(result: ComputationResult) -> Any:
    """The value of a computation that ended, or its error or cancellation raised."""
    if result.status == ComputationStatus.FAILED:
        error = result.error
        error_msg = _error_text(error) if error else None
        cause = error if isinstance(error, BaseException) else None
        raise RuntimeError(error_msg or "Computation failed") from cause
    if result.status == ComputationStatus.CANCELLED:
        reason = result.terminal_reason or "Computation cancelled"
        raise ComputationCancelledError(reason)
    return result.value


@dataclass
class ComputationHandle(Generic[T]):
    """
    Handle to check status and retrieve results of async computation.

    >>> handle = ComputationHandle("test-key", FileSystemStore("/tmp"))
    >>> handle.is_ready()
    False
    """

    key: str
    store: ComputationStore
    backend: ComputationBackend | None = None  # Add this

    def _current(self) -> ComputationResult:
        """The stored result; PENDING while the worker has written nothing yet
        (a store such as InMemoryStore raises KeyError for an unwritten key).

        Like FileSystemStore's reads, a key that will never be written (a typo)
        reads PENDING too: ``get_result`` then waits for its timeout.
        """
        result = _read_or_pending(self.store, self.key)
        if not result.is_ready and _settled(self.backend, self.key):
            return _read_or_pending(self.store, self.key)
        return result

    def is_ready(self) -> bool:
        """Check if the computation is complete."""
        return self._current().is_ready

    def get_status(self) -> ComputationStatus:
        """Get the current status of the computation."""
        return self._current().status

    def get_result(self, *, timeout: float | None = None) -> T:
        """
        Get the computation result, optionally waiting for completion.

        Args:
            timeout: Maximum seconds to wait. None means no waiting.

        Raises:
            TimeoutError: If timeout expires before completion.
            Exception: If the computation failed.
        """

        def _poll_interval(elapsed: float) -> float:
            """Adaptive polling interval that increases with time."""
            if elapsed < 1:
                return 0.01
            elif elapsed < 10:
                return 0.1
            else:
                return 0.5

        start_time = time.time()

        while True:
            result = self._current()

            if result.is_ready:
                return _value_of(result)

            if timeout is None:
                break

            elapsed = time.time() - start_time
            if elapsed > timeout:
                raise TimeoutError(f"Computation not ready after {timeout}s")

            time.sleep(_poll_interval(elapsed))

        raise RuntimeError("Result not ready and no timeout specified")

    def cancel(self, *, reason: str = "Computation cancelled") -> bool:
        """
        Attempt to cancel the computation.

        A computation nothing has written yet (the worker has not started) is
        cancelled too: the worker will find CANCELLED and not run it over.

        Writes a first-class :attr:`ComputationStatus.CANCELLED` result (not a
        ``FAILED`` one), so callers can tell a deliberate cancellation apart from
        a genuine failure via :meth:`get_status` without inspecting error text.

        Args:
            reason: Human-readable reason stored on the result's
                ``terminal_reason`` (surfaced by
                :class:`ComputationCancelledError` from :meth:`get_result`).

        Returns:
            True if cancelled, False if already in a terminal state.

        Note:
            A thread, or a pool task that is already running, cannot be
            stopped; the au workers keep CANCELLED final anyway by not writing
            their outcome over it. ``after_compute`` then receives the CANCELLED
            result. Each of those writes is a compare-and-set
            (:meth:`ComputationStore.write_unless`), as is this one: across
            processes that holds only for a store whose compare-and-set spans
            them (``FileSystemStore`` where the filesystem has record locks).
        """
        cancelled = ComputationResult(
            None, ComputationStatus.CANCELLED, terminal_reason=reason
        )
        wrote, _ = _write_unless(self.store, self.key, cancelled, keep=_FINISHED)
        if not wrote:
            return False
        if self.backend:
            self.backend.terminate(self.key)
            # Only where the compare-and-set does not span processes: a worker
            # process may then have written over the CANCELLED, and once a
            # terminate that waits for it (ProcessBackend) returns, nothing of
            # it writes again. Elsewhere this write could only clobber a job
            # resubmitted under the key meanwhile (i2mint/au#30).
            if not getattr(self.store, "compare_and_set_spans_writers", False):
                self.store[self.key] = cancelled
        return True

    @property
    def metadata(self) -> dict[str, Any]:
        """Get computation metadata."""
        return self.store[self.key].metadata


BackendFactory = Callable[
    [Optional["ComputationStore"], list["Middleware"]], "ComputationBackend"
]
"""``(store, middleware) -> backend``: how a surface given no backend builds one."""

_backend_factory: BackendFactory | None = None
"""A test seam: when set, :func:`async_compute` (per call) and the simple API
(``au.submit_task``, ...; per call, uncached) build their backend with it, in
place of their own default, passing the middleware they were given and, from
``async_compute``, its store. One seam for both (i2mint/au#24):
:func:`au.testing.mock_async` sets it. Workflows and HTTP apps resolve their
backend when built, so only those built while it is set use it. As the simple
API rebuilds per call (a cancel gets another instance), what it builds must
hold no per-task state."""


def async_compute(
    backend: ComputationBackend | Callable | None = None,
    store: ComputationStore | None = None,
    *,
    base_path: str = "/tmp/computations",
    ttl_seconds: int | None = 3600,
    serialization: SerializationFormat = SerializationFormat.JSON,
    middleware: list[Middleware] | None = None,
) -> Callable:
    """
    Decorator to make functions asynchronous with status tracking.

    It does not read the au settings (``AU_RETRY_*`` and the like): those
    configure the simple API (:func:`au.submit_task`).

    Args:
        backend: Backend to execute computations (default: a ProcessBackend,
            or what ``_backend_factory`` builds when one is set).
            ``@async_compute`` may also be used bare, without parentheses.
        store: Store for results (default: FileSystemStore)
        base_path: Path for FileSystemStore if no store provided
        ttl_seconds: Time-to-live for results (default: 1 hour)
        serialization: Format for storing results
        middleware: List of middleware components

    The default backend runs each call with a copy of its middleware, in a
    child process: a plain :class:`MetricsMiddleware` counts there, not in the
    instance you hold. Use :class:`SharedMetricsMiddleware` to count across
    processes.

    Example:
        >>> metrics = SharedMetricsMiddleware()
        >>> @async_compute(
        ...     ttl_seconds=7200,
        ...     middleware=[LoggingMiddleware(), metrics]
        ... )
        ... def slow_computation(x: int) -> int:
        ...     return x * x
        >>> handle = slow_computation(5)  # Returns immediately
        >>> result = handle.get_result(timeout=10)
    """
    if callable(backend) and not hasattr(backend, "launch"):
        decorate = async_compute(
            store=store,
            base_path=base_path,
            ttl_seconds=ttl_seconds,
            serialization=serialization,
            middleware=middleware,
        )
        return decorate(backend)  # used bare: @async_compute

    if store is None:
        store = FileSystemStore(
            base_path,
            ttl_seconds=ttl_seconds,
            serialization=serialization,  # This was missing - use the passed serialization
        )

    backend_given = backend is not None
    if not backend_given:
        backend = ProcessBackend(store, middleware=middleware)

    def _active_backend() -> ComputationBackend:
        """Looked up per call, so that a factory set later
        (:func:`au.testing.mock_async`) also reaches functions decorated
        before, at import time."""
        if backend_given or _backend_factory is None:
            return backend
        built = _backend_factory(store, list(middleware or []))
        runs = getattr(built, "middleware", ())
        if any(mw not in runs for mw in middleware or []):
            warnings.warn(  # once per call site, not once per call
                f"{type(built).__name__} replaces the default backend: "
                "the middleware given to async_compute does not run",
                stacklevel=3,
            )
        return built

    def decorator(func: Callable[..., T]) -> Callable[..., ComputationHandle[T]]:
        @wraps(func)
        def wrapper(*args, **kwargs) -> ComputationHandle[T]:
            key = store.create_key()
            active = _active_backend()
            active.launch(func, args, kwargs, key, store)
            return ComputationHandle(key, store, active)

        # Attach utility methods
        wrapper.cleanup_expired = lambda: store.cleanup_expired()
        wrapper.store = store
        wrapper.backend = backend  # as decorated; a call may use _backend_factory

        return wrapper

    return decorator


# Example implementations for other backends
class ThreadBackend(ComputationBackend):
    """
    Execute computations in separate threads (good for I/O-bound tasks).

    >>> import threading
    >>> store = FileSystemStore("/tmp/thread_computations")
    >>> backend = ThreadBackend(store)
    """

    def __init__(
        self,
        store: ComputationStore | None = None,
        middleware: list[Middleware] | None = None,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        super().__init__(middleware)
        self.store = store

    def launch(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        key: str,
        store: ComputationStore | None = None,
    ) -> None:
        """Launch computation in a new thread."""
        import threading

        store = self._resolve_store(store)

        def _worker() -> None:
            compute_and_record(
                func, args, kwargs, key=key, store=store, middleware=self.middleware
            )

        thread = threading.Thread(target=_worker)
        thread.start()


class RemoteAPIBackend(ComputationBackend):
    """
    Example backend for remote computation services.

    This integrates with external APIs that have their own
    job tracking mechanisms.
    """

    def __init__(
        self,
        store: ComputationStore,
        *,
        api_url: str,
        api_key: str = "",
        middleware: list[Middleware] | None = None,
    ) -> None:
        """Create the object; the arguments are described in the class docstring."""
        super().__init__(middleware)
        self.store = store
        self.api_url = api_url
        self.api_key = api_key

    def launch(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        key: str,
        store: ComputationStore | None = None,
    ) -> None:
        """
        Launch computation via remote API.

        In a real implementation, this would:
        1. Serialize the function and arguments
        2. Submit to the remote API
        3. Poll for status updates
        4. Store results when complete
        """
        # This is a skeleton - actual implementation would depend on the API
        raise NotImplementedError("Implement based on your specific API")


# Context manager for temporary async computations
@contextmanager
def temporary_async_compute(**kwargs):
    """
    Context manager for temporary async computations with automatic cleanup.

    Example:
        >>> with temporary_async_compute(ttl_seconds=60) as async_func:
        ...     @async_func
        ...     def compute(x):
        ...         return x * 2
        ...     handle = compute(5)
        ...     result = handle.get_result(timeout=5)
    """
    import tempfile
    import shutil

    temp_dir = tempfile.mkdtemp()
    kwargs["base_path"] = temp_dir

    try:
        yield async_compute(**kwargs)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


# Example usage patterns
if __name__ == "__main__":
    # Configure logging
    logging.basicConfig(level=logging.INFO)

    # Clean up any old files first
    import shutil
    import tempfile

    base_dir = "/tmp/computations_clean"
    if Path(base_dir).exists():
        shutil.rmtree(base_dir)

    # Create middleware
    logging_mw = LoggingMiddleware(level=logging.INFO)
    metrics_mw = MetricsMiddleware()

    # Example with middleware and TTL
    @async_compute(
        base_path=base_dir,
        ttl_seconds=300,  # 5 minutes
        middleware=[logging_mw, metrics_mw],
        serialization=SerializationFormat.PICKLE,  # For complex objects
    )
    def expensive_calculation(n: int) -> dict[str, Any]:
        """Calculate factorial with metadata."""
        result = 1
        for i in range(1, n + 1):
            result *= i
            time.sleep(0.1)  # Simulate slow computation

        return {
            "factorial": result,
            "input": n,
            "timestamp": datetime.now().isoformat(),
        }

    # Launch computation
    handle = expensive_calculation(5)
    print(f"Computation launched with key: {handle.key}")

    # Check status
    print(f"Initial status: {handle.get_status()}")

    # Wait for result
    try:
        result = handle.get_result(timeout=10.0)  # Increased timeout
        print(f"Result: {result}")
    except TimeoutError:
        print("Computation still running...")

    # Check metrics (note: metrics won't be shared between processes)
    print(f"Main process metrics: {metrics_mw.get_stats()}")

    # Manual cleanup
    cleaned = expensive_calculation.cleanup_expired()
    print(f"Cleaned up {cleaned} expired results")
