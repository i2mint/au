> built 2026-12-24 08:53 UTC from 0ac5e64 (master) · au 0.1.28. Details: build_info.json

# index.html.md

# AU - Async Utils

**A lightweight, convention-over-configuration async framework for Python.**

AU turns any Python function into an async task with a single decorator (or a plain function call), and runs it on threads, processes, Redis Queue or Supabase, with results stored in the filesystem, memory or a database.

`pip install au`, then jump to the [quick start]().

## 📦 Installation

```bash
# Core (no dependencies)
pip install au

# With HTTP support (FastAPI)
pip install au[http]

# With Redis backend
pip install au[redis]

# All features
pip install au[all]
```

## 🚀 Quick Start

### Simple Decorator Pattern

```python
from au import async_compute


@async_compute
def expensive_task(n: int) -> int:
    """This runs asynchronously!"""
    return sum(i * i for i in range(n))


# Launch task (returns immediately)
handle = expensive_task(1000000)

# Get result (blocks until complete)
result = handle.get_result(timeout=30)
print(f"Result: {result}")
```

### Simplified API (No Decorator Required)

```python
from au import submit_task, get_result


def my_function(x, y):
    return x + y


# Submit task
task_id = submit_task(my_function, 10, y=20)

# Get result
result = get_result(task_id, timeout=10)
print(f"Result: {result}")  # 30
```

### Context Manager Pattern

```python
from au import async_task

with async_task(my_function, 10, y=20) as handle:
    # Do other work while task runs
    print("Working...")

# The exit waits for the task to end (at most `timeout` seconds, if given).
# A task that failed or timed out has handle.error instead of handle.result.
print(f"Result: {handle.result}")
```

## ✨ Features

- 🎯 **Convention Over Configuration** - Works out of the box with smart defaults
- 🚀 **Simple APIs** - Decorator pattern or direct function calls
- 💾 **Pluggable Storage** - Filesystem, in-memory, Redis, databases
- 🔄 **Multiple Backends** - Threads, processes, Redis Queue, Supabase
- 🌐 **HTTP Interface** - Built-in REST API with FastAPI or Flask
- 🔁 **Retry Logic** - Configurable retry policies with backoff
- 🔗 **Task Dependencies** - DAG-based workflow orchestration
- 🧪 **Testing Utilities** - Synchronous test backends and mocks
- 📊 **Observability** - Logging, metrics, tracing, and hooks
- 🛡️ **Zero Dependencies** - Core uses only Python stdlib

## 🎛️ Configuration

AU supports multiple configuration layers:

### 1. Environment Variables

```bash
export AU_BACKEND=redis
export AU_REDIS_URL=redis://localhost:6379
export AU_STORAGE_PATH=/var/au/tasks
export AU_TTL_SECONDS=7200
export AU_MAX_WORKERS=8
export AU_RETRY_ENABLED=true        # submit_task retries on any error when given no retry_policy (so do async_task, submit_many, the HTTP endpoints and workflows); @async_compute does not read it
export AU_RETRY_MAX_ATTEMPTS=3      # with AU_RETRY_BACKOFF, AU_RETRY_INITIAL_DELAY
export AU_HTTP_PORT=8080            # what au.http.serve defaults to (with AU_HTTP_HOST, AU_HTTP_FRAMEWORK)
```

Results are stored as JSON by default. A task whose result JSON cannot hold (a date, a set, an array) ends as failed: return something JSON holds, or store results as pickle (`AU_SERIALIZATION=pickle`, or `@async_compute(serialization=SerializationFormat.PICKLE)`).

### 2. Config File (au.toml)

```toml
[au]
backend = "redis"
redis_url = "redis://localhost:6379"
storage_path = "/var/au/tasks"
ttl_seconds = 7200
max_workers = 8
```

### 3. Explicit Configuration

```python
from au import get_config, set_global_config

config = get_config(backend="redis", redis_url="redis://localhost:6379", max_workers=16)
set_global_config(config)
```

## 🔄 Backends

`@async_compute` runs each call in a process unless given a backend; `submit_task` (and the rest of the simple API) in a thread unless configured otherwise (`AU_BACKEND`, `au.toml`, `set_default_backend`).

### Thread Backend

```python
from au import async_compute, ThreadBackend


@async_compute(backend=ThreadBackend())
def io_bound_task(url):
    return requests.get(url).text
```

### Process Backend

```python
from au import async_compute


@async_compute  # Uses ProcessBackend by default
def cpu_bound_task(n):
    return sum(i * i for i in range(n))
```

### Redis Queue Backend

```python
from au import submit_task
from au.backends.rq_backend import RQBackend
from redis import Redis
from rq import Queue

backend = RQBackend(rq_queue=Queue(connection=Redis.from_url("redis://localhost:6379")))


def distributed_task(data):
    return process(data)


task_id = submit_task(distributed_task, data, backend=backend)
```

A queue backend pickles the function for its workers, so give it a plain function of an importable module, through `submit_task`. A function decorated with `@async_compute` does not work there: its name now means the wrapper, not the function to run. The workers must also see the result store (here, the same folder).

### Standard Library Queue Backend

```python
from au import StdLibQueueBackend, submit_task

backend = StdLibQueueBackend(max_workers=4, use_processes=False)  # threads


def task(x):
    return x * 2


task_id = submit_task(task, 21, backend=backend)
```

## 🌐 HTTP Interface

Create a REST API for your tasks with one line:

```python
from au.http import mk_http_interface


# A plain function, not one decorated with @async_compute
def process_data(data: dict) -> dict:
    # Process data
    return {"result": data["value"] * 2}


# Create FastAPI app
app = mk_http_interface([process_data])

# Run with: uvicorn main:app
```

Or serve it directly, on the `AU_HTTP_HOST` / `AU_HTTP_PORT` / `AU_HTTP_FRAMEWORK` settings unless you pass `host`, `port` or `framework` (`fastapi` or `flask`):

```python
from au.http import serve

serve([process_data], port=8080)
```

### API Endpoints

```bash
# Submit task
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{"function_name": "process_data", "args": [], "kwargs": {"data": {"value": 5}}}'

# Get status
curl http://localhost:8000/tasks/{task_id}/status

# Get result (wait for completion, for at most `timeout` seconds; 30 if not given)
curl "http://localhost:8000/tasks/{task_id}/result?wait=true&timeout=30"

# List all tasks
curl http://localhost:8000/tasks

# Cancel task
curl -X DELETE http://localhost:8000/tasks/{task_id}
```

## 🔁 Retry Logic

Add automatic retry with backoff:

```python
from au import async_compute, RetryPolicy, BackoffStrategy

retry_policy = RetryPolicy(
    max_attempts=5,
    backoff=BackoffStrategy.EXPONENTIAL,
    initial_delay=1.0,
    retry_on=[ConnectionError, TimeoutError],
)

from au.api import submit_task

task_id = submit_task(flaky_function, retry_policy=retry_policy)
```

### Predefined Policies

```python
from au.retry import (
    DEFAULT_RETRY_POLICY,  # 3 attempts, exponential
    AGGRESSIVE_RETRY_POLICY,  # 5 attempts, fast
    CONSERVATIVE_RETRY_POLICY,  # 2 attempts, slow
    NETWORK_RETRY_POLICY,  # Retries network errors only
)
```

## 🔗 Task Dependencies & Workflows

Build complex workflows with dependencies. `depends_on` gives the order only: a task is not handed the results of the tasks it depends on, so pass data on through something they share (a file, a database).

```python
from au import TaskGraph

graph = TaskGraph()

# Define tasks
t1 = graph.add_task(fetch_data, "source1")
t2 = graph.add_task(fetch_data, "source2")
t3 = graph.add_task(merge_data, depends_on=[t1, t2])
t4 = graph.add_task(analyze, depends_on=[t3])

# Execute workflow
results = graph.execute()
print(results[t4])
```

### Fluent Builder API

```python
from au import WorkflowBuilder

workflow = (
    WorkflowBuilder()
    .add_task("fetch1", fetch_data, "source1")
    .add_task("fetch2", fetch_data, "source2")
    .add_task("merge", merge_data, depends_on=["fetch1", "fetch2"])
    .add_task("analyze", analyze, depends_on=["merge"])
    .build()
)

results = workflow.execute()
```

## 📊 Observability

### Logging & Metrics

```python
from au import async_compute, LoggingMiddleware, MetricsMiddleware


@async_compute(
    middleware=[
        LoggingMiddleware(level="INFO"),
        MetricsMiddleware(),
    ]
)
def monitored_task(x):
    return x * 2
```

`MetricsMiddleware` counts in the process that runs the task. With the default backend each call runs in a child process, so the instance you hold counts nothing: use `SharedMetricsMiddleware` to count across processes.

### Custom Hooks

```python
from au.hooks import create_observability_middleware

middleware = create_observability_middleware(
    logging_level="INFO",
    enable_metrics=True,
    enable_tracing=True,
    on_start=lambda task_id, **kw: print(f"Task {task_id} started"),
    on_complete=lambda task_id, **kw: print(f"Task {task_id} completed"),
    on_error=lambda task_id, error, **kw: print(f"Task {task_id} failed: {error}"),
)
```

## 🧪 Testing

AU provides synchronous test backends for easy testing:

```python
from au.testing import SyncTestBackend, InMemoryStore, mock_async


def test_my_task():
    backend = SyncTestBackend()
    store = InMemoryStore()

    # Tasks execute synchronously for testing
    from au import async_compute

    @async_compute(backend=backend, store=store)
    def task(x):
        return x * 2

    handle = task(5)
    assert handle.get_result() == 10
```

### Mocking Context Manager

```python
from au.testing import mock_async


def test_with_mock():
    with mock_async() as mock:

        @async_compute
        def task(x):
            return x * 2

        handle = task(5)

        assert mock.task_count == 1
        assert handle.get_result() == 10
```

## 📚 API Reference

### Core Functions

- `async_compute(backend=None, store=None, ...)` - Decorator for async tasks
- `submit_task(func, *args, **kwargs)` - Submit task without decorator
- `get_result(task_id, timeout=None)` - Get task result
- `get_status(task_id)` - Get task status
- `is_ready(task_id)` - Check if task is complete
- `cancel_task(task_id)` - Cancel running task
- `async_task(func, *args, **kwargs)` - Context manager for tasks

### Configuration

- `get_config(**overrides)` - Get configuration
- `get_global_config()` - Get global configuration
- `set_global_config(config)` - Set global configuration
- `AUConfig` - Configuration dataclass

### Retry

- `RetryPolicy(max_attempts, backoff, ...)` - Retry configuration
- `retry_with_policy(func, args, kwargs, policy)` - Execute with retry
- `BackoffStrategy` - EXPONENTIAL, LINEAR, CONSTANT

### Workflow

- `TaskGraph()` - Create task graph
- `WorkflowBuilder()` - Fluent workflow builder
- `depends_on(*funcs)` - Decorator for dependencies

### Testing

- `SyncTestBackend()` - Synchronous test backend
- `InMemoryStore()` - In-memory result store
- `mock_async()` - Context manager for testing
- `create_test_backend()` - Create test backend
- `create_test_store()` - Create test store

### HTTP

- `mk_http_interface(functions, ...)` - Create FastAPI app
- `mk_flask_interface(functions, ...)` - Create Flask app

## 🎯 Use Cases

### Web Application Background Tasks

```python
from flask import Flask, request, jsonify
from au import submit_task, get_status, get_result

app = Flask(__name__)


def process_upload(file_path):
    # Heavy processing
    return analyze_file(file_path)


@app.route("/upload", methods=["POST"])
def upload():
    file_path = save_uploaded_file(request.files["file"])
    return jsonify({"task_id": submit_task(process_upload, file_path)})


@app.route("/status/<task_id>")
def status(task_id):
    return jsonify({"status": get_status(task_id).value})


@app.route("/result/<task_id>")
def result(task_id):
    try:
        result = get_result(task_id, timeout=0.1)
        return jsonify({"result": result})
    except TimeoutError:
        return jsonify({"status": "pending"}), 202
```

### Distributed Data Processing

```python
from au import get_result, submit_task
from au.backends.rq_backend import RQBackend
from redis import Redis
from rq import Queue

backend = RQBackend(rq_queue=Queue(connection=Redis.from_url("redis://queue:6379")))


def process_chunk(data_chunk):
    return [transform(item) for item in data_chunk]


# Submit many tasks
chunks = split_data(large_dataset, chunk_size=1000)
task_ids = [submit_task(process_chunk, chunk, backend=backend) for chunk in chunks]

# Collect results
results = [get_result(task_id, timeout=3600) for task_id in task_ids]
final_result = merge_results(results)
```

### ML Model Training Pipeline

```python
from au import TaskGraph


# Each step reads what the previous one saved (load and save are yours: files, a store...)
def load_data():
    save("raw", load_dataset())


def preprocess():
    save("clean", clean_and_transform(load("raw")))


def train_model():
    save("model", fit_model(load("clean")))


def evaluate():
    return compute_metrics(load("model"))


# Build pipeline
graph = TaskGraph()
t1 = graph.add_task(load_data)
t2 = graph.add_task(preprocess, depends_on=[t1])
t3 = graph.add_task(train_model, depends_on=[t2])
t4 = graph.add_task(evaluate, depends_on=[t3])

results = graph.execute(timeout=3600)
metrics = results[t4]
```

## 🏗️ Architecture

AU follows a clean, modular architecture:

```default
┌─────────────────────────────────────────┐
│          User Application               │
└─────────────────┬───────────────────────┘
                  │
      ┌───────────┴──────────┐
      │   Decorator/API       │
      │   (async_compute)     │
      └───────────┬───────────┘
                  │
      ┌───────────┴──────────┐
      │   ComputationHandle   │
      │   (Result tracking)   │
      └───────────┬───────────┘
                  │
      ┌───────────┴──────────┐
      │   Backend Layer       │
      │   (Execution)         │
      └───────────┬───────────┘
                  │
      ┌───────────┴──────────┐
      │   Storage Layer       │
      │   (Persistence)       │
      └───────────────────────┘
```

## 🤝 Contributing

Contributions are welcome! Please check out the [GitHub repository](https://github.com/i2mint/au).

## 📄 License

MIT License - see LICENSE file for details.

## 🔗 Related Projects

- **[qh](https://github.com/i2mint/qh)** - HTTP services built on AU
- **[i2mint](https://github.com/i2mint)** - Ecosystem of Python tools

## 📖 Documentation

For more detailed documentation, see the [docs folder]() or visit our [documentation site](https://github.com/i2mint/au).

## 🎓 Examples

Check out the [examples folder]() for more use cases:

- Simple tasks
- Web API integration
- Distributed processing
- Workflow orchestration
- Testing strategies

---

**Made with ❤️ by the i2mint team**


# api.html.md

# API reference

| [`au`](_autosummary/au.html.md#module-au)   | AU - Asynchronous Utilities   |
|-----------------------------------------------------------------|-------------------------------|


# _autosummary/au.html.md

# au

AU - Asynchronous Utilities

A lightweight, convention-over-configuration async framework for Python.

### Functions

| [`async_compute`](_autosummary/au.html.md#au.async_compute)([backend, store, base_path, ...])   | Decorator to make functions asynchronous with status tracking.                 |
|----------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------|
| [`temporary_async_compute`](_autosummary/au.html.md#au.temporary_async_compute)(\*\*kwargs)               | Context manager for temporary async computations with automatic cleanup.       |
| [`submit_task`](_autosummary/au.html.md#au.submit_task)(func, \*args[, key, backend, ...])    | Submit a task for async execution without decorator.                           |
| [`get_result`](_autosummary/au.html.md#au.get_result)(task_id[, timeout, store])             | Get result for a task ID.                                                      |
| [`get_status`](_autosummary/au.html.md#au.get_status)(task_id[, store])                      | Get status for a task ID.                                                      |
| [`is_ready`](_autosummary/au.html.md#au.is_ready)(task_id[, store])                        | Check if task is ready (completed or failed).                                  |
| [`cancel_task`](_autosummary/au.html.md#au.cancel_task)(task_id[, backend, store])            | Cancel a running task.                                                         |
| [`async_task`](_autosummary/au.html.md#au.async_task)(func, \*args[, backend, store, ...])   | Context manager for async task execution.                                      |
| [`get_handle`](_autosummary/au.html.md#au.get_handle)(task_id[, backend, store])             | Get a handle for a task ID.                                                    |
| [`submit_many`](_autosummary/au.html.md#au.submit_many)(tasks[, backend, store])              | Submit multiple tasks at once.                                                 |
| [`get_many`](_autosummary/au.html.md#au.get_many)(task_ids[, timeout, store])              | Get results for multiple tasks.                                                |
| [`set_default_backend`](_autosummary/au.html.md#au.set_default_backend)(backend)                      | Set the default backend for simple API calls.                                  |
| [`set_default_store`](_autosummary/au.html.md#au.set_default_store)(store)                          | Set the default store for simple API calls.                                    |
| [`get_config`](_autosummary/au.html.md#au.get_config)([config_file])                         | Get configuration with cascade: env vars → config file → defaults → overrides. |
| [`get_global_config`](_autosummary/au.html.md#au.get_global_config)()                               | Get the global configuration instance.                                         |
| [`set_global_config`](_autosummary/au.html.md#au.set_global_config)(config)                         | Set the global configuration instance.                                         |
| [`reset_global_config`](_autosummary/au.html.md#au.reset_global_config)()                             | Reset the global configuration to None.                                        |
| [`retry_with_policy`](_autosummary/au.html.md#au.retry_with_policy)(func[, args, kwargs, policy])   | Execute a function with retry policy.                                          |
| [`mock_async`](_autosummary/au.html.md#au.mock_async)([backend, store])                      | Run every task launched inside the block on a synchronous test backend.        |
| [`create_test_backend`](_autosummary/au.html.md#au.create_test_backend)(\*\*kwargs)                   | Create a test backend with optional configuration.                             |
| [`create_test_store`](_autosummary/au.html.md#au.create_test_store)(\*\*kwargs)                     | Create a test store with optional configuration.                               |
| [`depends_on`](_autosummary/au.html.md#au.depends_on)(\*dependency_funcs)                    | Decorator to specify task dependencies.                                        |
| [`create_observability_middleware`](_autosummary/au.html.md#au.create_observability_middleware)([...])            | Create a complete observability middleware stack.                              |
| [`mk_http_interface`](_autosummary/au.html.md#au.mk_http_interface)([functions, backend, ...])      | Create a FastAPI application for task management.                              |
| [`create_app_from_decorator`](_autosummary/au.html.md#au.create_app_from_decorator)([title, description])   | Create a FastAPI app that auto-discovers @async_compute decorated functions.   |
| [`mk_flask_interface`](_autosummary/au.html.md#au.mk_flask_interface)([functions, backend, store])   | Create a Flask application for task management.                                |

### Classes

| [`ComputationHandle`](_autosummary/au.html.md#au.ComputationHandle)(key, store[, backend])          | Handle to check status and retrieve results of async computation.                     |
|----------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------|
| [`ComputationStore`](_autosummary/au.html.md#au.ComputationStore)(\*[, ttl_seconds])               | Abstract base for storing computation results with TTL support.                       |
| [`ComputationResult`](_autosummary/au.html.md#au.ComputationResult)(value, status[, error, ...])    | Result of a computation with metadata.                                                |
| [`ComputationStatus`](_autosummary/au.html.md#au.ComputationStatus)(\*values)                       | Status of a computation task.                                                         |
| [`SerializationFormat`](_autosummary/au.html.md#au.SerializationFormat)(\*values)                     | Supported serialization formats.                                                      |
| [`FileSystemStore`](_autosummary/au.html.md#au.FileSystemStore)(base_path, \*[, suffix, ...])     | Store computation results in the filesystem with automatic cleanup.                   |
| [`ProcessBackend`](_autosummary/au.html.md#au.ProcessBackend)([store, middleware])               | Execute computations in separate processes with middleware support.                   |
| [`ThreadBackend`](_autosummary/au.html.md#au.ThreadBackend)([store, middleware])                | Execute computations in separate threads (good for I/O-bound tasks).                  |
| [`StdLibQueueBackend`](_autosummary/au.html.md#au.StdLibQueueBackend)([store, max_workers, ...])     | Execute computations using Python's standard library concurrent.futures.              |
| [`Middleware`](_autosummary/au.html.md#au.Middleware)()                                      | Base class for middleware components.                                                 |
| [`LoggingMiddleware`](_autosummary/au.html.md#au.LoggingMiddleware)(\*[, level, logger_name])       | Middleware for logging computation lifecycle.                                         |
| [`MetricsMiddleware`](_autosummary/au.html.md#au.MetricsMiddleware)()                               | Middleware for collecting computation metrics, in the copy that runs the computation. |
| [`SharedMetricsMiddleware`](_autosummary/au.html.md#au.SharedMetricsMiddleware)([...])                    | Metrics middleware using shared memory for multiprocessing.                           |
| [`AUConfig`](_autosummary/au.html.md#au.AUConfig)([backend, redis_url, supabase_url, ...]) | Configuration for AU with smart defaults.                                             |
| [`RetryPolicy`](_autosummary/au.html.md#au.RetryPolicy)([max_attempts, backoff, ...])         | Configuration for retry behavior.                                                     |
| [`BackoffStrategy`](_autosummary/au.html.md#au.BackoffStrategy)(\*values)                         | Backoff strategy for retries.                                                         |
| [`RetryState`](_autosummary/au.html.md#au.RetryState)([attempt_count, last_error, ...])      | State tracking for retries.                                                           |
| [`InMemoryStore`](_autosummary/au.html.md#au.InMemoryStore)([ttl_seconds])                      | In-memory store for testing.                                                          |
| [`SyncTestBackend`](_autosummary/au.html.md#au.SyncTestBackend)([middleware])                     | Synchronous test backend that executes immediately.                                   |
| [`TrackingTestBackend`](_autosummary/au.html.md#au.TrackingTestBackend)([middleware, tracker])        | Test backend that tracks all executions.                                              |
| [`MockTaskTracker`](_autosummary/au.html.md#au.MockTaskTracker)([task_count, tasks_by_name, ...]) | Tracks task executions for testing.                                                   |
| [`TaskGraph`](_autosummary/au.html.md#au.TaskGraph)([backend, store])                       | Directed Acyclic Graph (DAG) for task execution.                                      |
| [`WorkflowTask`](_autosummary/au.html.md#au.WorkflowTask)(func[, args, kwargs, ...])           | A task in a workflow with dependencies.                                               |
| [`WorkflowBuilder`](_autosummary/au.html.md#au.WorkflowBuilder)([backend, store])                 | Fluent interface for building workflows.                                              |
| [`TaskState`](_autosummary/au.html.md#au.TaskState)(\*values)                               | State of a task in a workflow.                                                        |
| [`HooksMiddleware`](_autosummary/au.html.md#au.HooksMiddleware)([on_start, on_complete, ...])     | Middleware that provides lifecycle hooks.                                             |
| [`TracingMiddleware`](_autosummary/au.html.md#au.TracingMiddleware)([service_name, trace_backend])  | Middleware for distributed tracing (OpenTelemetry compatible).                        |
| [`MetricsCollectorMiddleware`](_autosummary/au.html.md#au.MetricsCollectorMiddleware)([metrics_backend])     | Enhanced metrics middleware with histogram support.                                   |
| [`CompositeMiddleware`](_autosummary/au.html.md#au.CompositeMiddleware)(middlewares)                  | Combines multiple middleware into one.                                                |
| [`TaskEvent`](_autosummary/au.html.md#au.TaskEvent)(task_id, event_type[, timestamp, data]) | Event fired during task lifecycle.                                                    |

### Exceptions

| [`ComputationCancelledError`](_autosummary/au.html.md#au.ComputationCancelledError)   | Raised by [`ComputationHandle.get_result()`](_autosummary/au.html.md#au.ComputationHandle.get_result) when a computation was cancelled.                                            |
|------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`StoredError`](_autosummary/au.html.md#au.StoredError)                 | Stands in, after a store's round trip, for an error au does not rebuild as itself: any class but a builtin `Exception` one, or one whose rebuilt message would differ. |
| [`RetryableError`](_autosummary/au.html.md#au.RetryableError)              | Base class for errors that should be retried.                                                                                                                          |
| [`NonRetryableError`](_autosummary/au.html.md#au.NonRetryableError)           | Base class for errors that should not be retried.                                                                                                                      |

### *class* au.AUConfig(backend='thread', redis_url=None, supabase_url=None, supabase_key=None, max_workers=4, storage='filesystem', storage_path='/tmp/au_tasks', ttl_seconds=3600, serialization='json', retry_enabled=False, retry_max_attempts=3, retry_backoff='exponential', retry_initial_delay=1.0, reservation_lease_seconds=None, logging_enabled=True, logging_level='INFO', http_host='127.0.0.1', http_port=8000, http_framework='fastapi')

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Configuration for AU with smart defaults.

### *class* au.BackoffStrategy(\*values)

Bases: [`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Backoff strategy for retries.

### *class* au.CompositeMiddleware(middlewares)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Combines multiple middleware into one.

Allows using multiple middleware together.

#### after_compute(key, result)

Call after_compute on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Call before_compute on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Call on_error on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.ComputationCancelledError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Raised by [`ComputationHandle.get_result()`](_autosummary/au.html.md#au.ComputationHandle.get_result) when a computation was cancelled.

This lets callers distinguish a deliberate user cancellation (a first-class
`ComputationStatus.CANCELLED`) from a genuine computation failure
(`ComputationStatus.FAILED`) without string-sniffing the error message.

### *class* au.ComputationHandle`T`(key, store, backend=None)

Bases: [`Generic`](https://docs.python.org/3/library/typing.html#typing.Generic)[`T`]

Handle to check status and retrieve results of async computation.

```pycon
>>> handle = ComputationHandle("test-key", FileSystemStore("/tmp"))
>>> handle.is_ready()
False
```

#### cancel(`*`, reason='Computation cancelled')

Attempt to cancel the computation.

A computation nothing has written yet (the worker has not started) is
cancelled too: the worker will find CANCELLED and not run it over.

Writes a first-class `ComputationStatus.CANCELLED` result (not a
`FAILED` one), so callers can tell a deliberate cancellation apart from
a genuine failure via [`get_status()`](_autosummary/au.html.md#au.get_status) without inspecting error text.

* **Parameters:**
  **reason** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Human-readable reason stored on the result’s
  `terminal_reason` (surfaced by
  [`ComputationCancelledError`](_autosummary/au.html.md#au.ComputationCancelledError) from [`get_result()`](_autosummary/au.html.md#au.get_result)).
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if cancelled, False if already in a terminal state.

#### NOTE
A thread, or a pool task that is already running, cannot be
stopped; the au workers keep CANCELLED final anyway by not writing
their outcome over it. `after_compute` then receives the CANCELLED
result. Each of those writes is a compare-and-set
([`ComputationStore.write_unless()`](_autosummary/au.html.md#au.ComputationStore.write_unless)), as is this one: across
processes that holds only for a store whose compare-and-set spans
them (`FileSystemStore` where the filesystem has record locks).

#### get_result(`*`, timeout=None)

Get the computation result, optionally waiting for completion.

* **Parameters:**
  **timeout** ([`float`](https://docs.python.org/3/builtins/functions.html#float) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Maximum seconds to wait. None means no waiting.
* **Raises:**
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If timeout expires before completion.
  * [**Exception**](https://docs.python.org/3/builtins/exceptions.html#Exception) – If the computation failed.
* **Return type:**
  `T`

#### get_status()

Get the current status of the computation.

* **Return type:**
  [`ComputationStatus`](_autosummary/au.base.html.md#au.base.ComputationStatus)

#### is_ready()

Check if the computation is complete.

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### *property* metadata *: [dict](https://docs.python.org/3/builtins/stdtypes.html#dict)[[str](https://docs.python.org/3/builtins/stdtypes.html#str), [Any](https://docs.python.org/3/library/typing.html#typing.Any)]*

Get computation metadata.

### *class* au.ComputationResult(value, status, error=None, created_at=datetime.now(), completed_at=None, metadata=dict(), terminal_reason=None, started_at=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Result of a computation with metadata.

```pycon
>>> result = ComputationResult("done", ComputationStatus.COMPLETED)
>>> result.is_ready
True
```

#### *property* duration *: [timedelta](https://docs.python.org/3/library/datetime.html#datetime.timedelta) | [None](https://docs.python.org/3/builtins/constants.html#None)*

How long the run took (from the record’s creation, if no start).

#### *property* is_ready *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Check if computation reached a terminal state (success, failure, or cancellation).

### *class* au.ComputationStatus(\*values)

Bases: [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Status of a computation task.

### *class* au.ComputationStore(`*`, ttl_seconds=None)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`ComputationResult`](_autosummary/au.base.html.md#au.base.ComputationResult)], [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

Abstract base for storing computation results with TTL support.

Stores should implement cleanup of expired results.

#### *abstractmethod* cleanup_expired()

Remove expired results. Returns count of removed items.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Whether every compare-and-set write to this store, from whatever
process or machine, goes through this [`write_unless()`](_autosummary/au.html.md#au.ComputationStore.write_unless) (default:
no, its lock holds off this process only). A store that can say yes (one living in a single
process, or whose compare-and-set is atomic where the data lives) lets
[`ComputationHandle.cancel()`](_autosummary/au.html.md#au.ComputationHandle.cancel) trust it rather than restate itself.

#### *abstractmethod* create_key()

Generate a unique key for a new computation.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### exclusive(key)

Hold off every other au writer of `key` while the block runs.

The default excludes writers in this process only, which covers a store
living in one process. A store written from several processes, or
several machines, overrides this with a lock they all share
([`FileSystemStore`](_autosummary/au.html.md#au.FileSystemStore) does). Not reentrant.

#### *abstractmethod* get_reconstruction_info()

Get information needed to reconstruct this store in a worker process.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

#### is_expired(result)

Check if a result has expired based on TTL.

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### write_unless(key, result, `*`, keep, stale_after=None)

Write `result` under `key` unless the status stored there is in
`keep`; return whether it wrote, and what the store now holds.

With `stale_after`, a record whose status is in `keep` is still
overwritten once it began (`started_at`, else `created_at`) at least
that long ago, compared in UTC (a naive time is taken as local): a
lease. For a reservation not yet started, it counts from the
reservation, so time spent queued counts too. Nothing fences the old
record’s writer: one still running past the lease may later write over
the new record (no per-submission token yet: i2mint/au#30).

A compare-and-set: au’s conditional writes (a worker’s RUNNING and
outcome, a caller’s CANCELLED) go through it, so none lands between
another’s read and write (i2mint/au#28). This default reads (with
`_read()`) and writes under [`exclusive()`](_autosummary/au.html.md#au.ComputationStore.exclusive). A store with an
atomic conditional write of its own overrides this method whole
instead, and answers True to [`compare_and_set_spans_writers`](_autosummary/au.html.md#au.ComputationStore.compare_and_set_spans_writers): on
a database, one `UPDATE ... WHERE status NOT IN (:keep) OR
coalesce(started_at, created_at) <= now() - :stale_after` (the `OR`
only with `stale_after`). A read that fails raises.

```pycon
>>> from au.testing import InMemoryStore
>>> store = InMemoryStore()
>>> done = ComputationResult(1, ComputationStatus.COMPLETED)
>>> store.write_unless("k", done, keep=_CANCELLED)[0]
True
>>> store["k"] = ComputationResult(None, ComputationStatus.CANCELLED)
>>> wrote, held = store.write_unless("k", done, keep=_CANCELLED)
>>> wrote, held.status.value
(False, 'cancelled')
```

* **Return type:**
  [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`bool`](https://docs.python.org/3/builtins/functions.html#bool), [`ComputationResult`](_autosummary/au.base.html.md#au.base.ComputationResult)]

### *class* au.FileSystemStore(base_path, `*`, suffix='.json', ttl_seconds=None, serialization=SerializationFormat.JSON, auto_cleanup=True, cleanup_probability=0.1)

Bases: [`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)

Store computation results in the filesystem with automatic cleanup.

A key, followed by `suffix`, is the name of its file: one that cannot be a file
name (with a `/`, say) is refused with a `ValueError` that is a `KeyError` too.

```pycon
>>> import tempfile
>>> with tempfile.TemporaryDirectory() as tmpdir:
...     store = FileSystemStore(tmpdir, ttl_seconds=3600)
...     key = store.create_key()
...     store[key] = ComputationResult(42, ComputationStatus.COMPLETED)
...     store[key].value
42
```

#### cleanup_expired()

Remove expired results from filesystem.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Yes, where record locks work in this directory (POSIX, and not a
filesystem found to refuse them). It is this process’s finding: it
assumes the other writers’ locks work too, which a filesystem whose
lock service fails for some processes only would belie.

#### create_key()

Generate a unique filename.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### exclusive(key)

Exclude every au writer of this directory, in any process, where
POSIX record locks exist; elsewhere (Windows, or a filesystem without
locks), the writers in this process.

A record lock (`lockf`), not `flock`: a forked child does not
inherit it, where it shares an `flock` held by the parent at the fork
and then blocks on it for good. Record locks do not exclude the threads
of one process, hence the in-process lock around it, which also keeps
one thread’s close of the lock file from releasing another’s lock. The
lock file, one per directory, sits in the writing subdirectory so it
never looks like a key; a process killed holding it releases it.

#### get_reconstruction_info()

Get information needed to reconstruct this FileSystemStore in a worker process.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

### *class* au.HooksMiddleware(on_start=None, on_complete=None, on_error=None, on_retry=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware that provides lifecycle hooks.

Allows registering callbacks for different task events.

#### after_compute(key, result)

Called after successful computation (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Called before computation starts (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_events()

Get all recorded events.

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskEvent`](_autosummary/au.hooks.html.md#au.hooks.TaskEvent)]
* **Returns:**
  List of task events

#### on_error(key, error)

Called when computation fails (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.InMemoryStore(ttl_seconds=3600)

Bases: [`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)

In-memory store for testing.

Stores results in a dictionary without any persistence.
Useful for testing without filesystem dependencies.

#### cleanup_expired()

No-op for in-memory store (no automatic expiration).

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)
* **Returns:**
  0 (nothing cleaned up)

#### clear()

Clear all stored results.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

nothing in another process can write to this memory.

* **Type:**
  Yes

#### create_key()

Create a unique key for a computation.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### get_reconstruction_info()

Get info needed to reconstruct this store.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)
* **Returns:**
  Dictionary with store type and parameters

### *class* au.LoggingMiddleware(`*`, level=10, logger_name=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for logging computation lifecycle.

```pycon
>>> LoggingMiddleware(level=logging.INFO).level
20
>>> LoggingMiddleware(level="INFO").level
20
```

#### after_compute(key, result)

Log computation completion.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Log computation start.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Log computation error.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.MetricsCollectorMiddleware(metrics_backend=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Enhanced metrics middleware with histogram support.

Collects detailed metrics about task execution.

#### after_compute(key, result)

Record successful completion metrics (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Track function invocation (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_metrics()

Get collected metrics.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary of metrics

#### on_error(key, error)

Record error metrics (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.MetricsMiddleware

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for collecting computation metrics, in the copy that runs the
computation.

Every backend but ThreadBackend runs a copy (a child process’s, or one a
queue worker unpickled), so there the instance you hold counts nothing. Use
[`SharedMetricsMiddleware`](_autosummary/au.html.md#au.SharedMetricsMiddleware) with ProcessBackend to count across
processes.

```pycon
>>> metrics = MetricsMiddleware()
>>> metrics.get_stats()
{'total': 0, 'completed': 0, 'failed': 0, 'avg_duration': 0.0}
```

#### after_compute(key, result)

Update completion metrics.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Increment total computations.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_stats()

Get current metrics.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

#### on_error(key, error)

Update failure metrics.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.Middleware

Bases: [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

Base class for middleware components.

#### *abstractmethod* after_compute(key, result)

Called after computation completes.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *abstractmethod* before_compute(func, args, kwargs, key)

Called before computation starts.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *abstractmethod* on_error(key, error)

Called when computation fails (`error` may be a BaseException).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.MockTaskTracker(task_count=0, tasks_by_name=dict(), all_tasks=list())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Tracks task executions for testing.

#### task_count

Total number of tasks executed

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### tasks_by_name

Dictionary mapping function names to call records

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]]

#### all_tasks

List of all task call records

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]

#### call_count(func_name)

Get call count for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)
* **Returns:**
  Number of calls

#### get_calls(func_name)

Get all calls for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]
* **Returns:**
  List of call records

#### last_call(func_name)

Get last call for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]
* **Returns:**
  Last call record or None

#### record_call(func_name, args, kwargs)

Record a task call.

* **Parameters:**
  * **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.NonRetryableError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Base class for errors that should not be retried.

### *class* au.ProcessBackend(store=None, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations in separate processes with middleware support.

A process that is killed leaves its task RUNNING until that is noticed, which
nothing does by itself: the task is recorded as FAILED when it is next asked about
through this backend (a handle, the simple API, a workflow, the HTTP interfaces),
submitted again, at the next launch, or at a `terminate`. The middleware ran in
that process, and hears nothing of it.

Not noticed: a process that ends by itself, with an exit code, before it wrote
anything for a key without a reservation (a launch by `async_compute`), since that
reads as a deleted record; and, in a store that does not keep `metadata`, a run
that had started.

#### launch(func, args, kwargs, key, store=None)

Launch computation in a new process.

The middleware goes to the child with the work and runs there only, so
each `before_compute` is released by an `after_compute` or
`on_error` in the same process (i2mint/au#14). Count across processes
with [`SharedMetricsMiddleware`](_autosummary/au.html.md#au.SharedMetricsMiddleware); a plain one counts in the child.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Terminate the process computing `key`, if it is still running.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.RetryPolicy(max_attempts=3, backoff=BackoffStrategy.EXPONENTIAL, initial_delay=1.0, max_delay=60.0, retry_on=list(), dont_retry_on=list(), on_retry=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Configuration for retry behavior.

#### max_attempts

Maximum number of retry attempts (including initial try)

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### backoff

Backoff strategy (exponential, linear, constant)

* **Type:**
  [`BackoffStrategy`](_autosummary/au.retry.html.md#au.retry.BackoffStrategy)

#### initial_delay

Initial delay in seconds before first retry

* **Type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)

#### max_delay

Maximum delay between retries

* **Type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)

#### retry_on

List of exception types to retry on (empty means retry all)

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Type`](https://docs.python.org/3/library/typing.html#typing.Type)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]]

#### dont_retry_on

List of exception types to never retry

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Type`](https://docs.python.org/3/library/typing.html#typing.Type)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]]

#### on_retry

Optional callback called before each retry

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)[[[`int`](https://docs.python.org/3/builtins/functions.html#int), [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)], [`None`](https://docs.python.org/3/builtins/constants.html#None)]]

#### get_delay(attempt)

Calculate delay before next retry.

* **Parameters:**
  **attempt** ([`int`](https://docs.python.org/3/builtins/functions.html#int)) – Current attempt number (1-indexed)
* **Return type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)
* **Returns:**
  Delay in seconds

#### should_retry(attempt, error)

Determine if we should retry given an attempt number and error.

* **Parameters:**
  * **attempt** ([`int`](https://docs.python.org/3/builtins/functions.html#int)) – Current attempt number (1-indexed)
  * **error** ([`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)) – Exception that occurred
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if should retry, False otherwise

### *class* au.RetryState(attempt_count=0, last_error=None, will_retry=False, next_retry_at=None, retry_history=list())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

State tracking for retries.

#### attempt_count

Number of attempts made

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### last_error

Last exception encountered

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]

#### will_retry

Whether another retry will be attempted

* **Type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### next_retry_at

Timestamp of next retry attempt

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]

#### retry_history

List of (timestamp, exception) tuples

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`float`](https://docs.python.org/3/builtins/functions.html#float), [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]

#### add_attempt(error, will_retry, next_retry_at=None)

Record a retry attempt.

* **Parameters:**
  * **error** ([`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)) – Exception that occurred
  * **will_retry** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Whether another retry will happen
  * **next_retry_at** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Timestamp of next retry
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.RetryableError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Base class for errors that should be retried.

### *class* au.SerializationFormat(\*values)

Bases: [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Supported serialization formats.

### *class* au.SharedMetricsMiddleware(total_computations=None, completed_computations=None, failed_computations=None, total_duration=None, lock=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Metrics middleware using shared memory for multiprocessing.

#### after_compute(key, result)

Count one more completion and add its duration.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Count one more computation.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_shared_state()

The shared counters and lock, to pass to another process’s middleware.

#### get_stats()

Totals so far: `total`, `completed`, `failed` and `avg_duration` (seconds).

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)

#### on_error(key, error)

Count one more failure.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.StdLibQueueBackend(store=None, max_workers=5, use_processes=True, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations using Python’s standard library concurrent.futures.

This backend uses ThreadPoolExecutor or ProcessPoolExecutor for in-memory
task queuing. Not persistent across application restarts.

#### launch(func, args, kwargs, key, store=None)

Launch computation using executor.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### shutdown()

Shutdown the executor.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Attempt to cancel a running task.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.StoredError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Stands in, after a store’s round trip, for an error au does not rebuild
as itself: any class but a builtin `Exception` one, or one whose rebuilt
message would differ. Its class is named after the original and shown as
`au.stored.<module>.<name>` (`type_name` holds the original’s full
name); its message is the original’s. `except` the original class does
not match it: test `isinstance(error.__cause__, au.StoredError)` on what
`get_result` raises.

### *class* au.SyncTestBackend(middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Synchronous test backend that executes immediately.

This backend runs computations synchronously in the current process/thread,
making it ideal for testing without the complexity of actual async execution.

#### get_execution(key)

Get recorded execution for a key.

* **Parameters:**
  **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Computation key
* **Return type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable), [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple), [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)]]
* **Returns:**
  Tuple of (function, args, kwargs) or None

#### launch(func, args, kwargs, key, store=None)

Execute function synchronously and store result immediately.

Runs the body every au worker runs, so it records results as they do:
`result.error` is the exception itself, and a `BaseException` is
recorded FAILED, then re-raised to the caller.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
  * **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Result key
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (falls back to the backend’s own store)
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

No-op for synchronous backend (already completed).

* **Parameters:**
  **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Computation key
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.TaskEvent(task_id, event_type, timestamp=datetime.now(), data=dict())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Event fired during task lifecycle.

#### task_id

Task identifier

* **Type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### event_type

Type of event (start, complete, error, retry)

* **Type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### timestamp

When event occurred

* **Type:**
  [`datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime)

#### data

Event-specific data

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

### *class* au.TaskGraph(backend=None, store=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Directed Acyclic Graph (DAG) for task execution.

Manages task dependencies and orchestrates execution.

#### add_task(func, \*args, depends_on=None, task_id=None, \*\*kwargs)

Add a task to the graph.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **depends_on** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – Optional list of task IDs this depends on
  * **task_id** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Optional custom task ID
  * **\*\*kwargs** – Keyword arguments
* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)
* **Returns:**
  Task ID

Example::
: graph = TaskGraph()
  t1 = graph.add_task(step1, 5)
  t2 = graph.add_task(step2, 10)
  t3 = graph.add_task(step3, depends_on=[t1, t2])

#### execute(timeout=None)

Execute all tasks in dependency order.

* **Parameters:**
  **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional overall timeout in seconds
* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary mapping task IDs to results
* **Raises:**
  * [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – If circular dependencies detected
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If overall timeout exceeded

Example::
: graph = TaskGraph()
  t1 = graph.add_task(step1, 5)
  t2 = graph.add_task(step2, depends_on=[t1])
  results = graph.execute()
  print(results[t2])

#### get_task(task_id)

Get a task by ID.

* **Parameters:**
  **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
* **Return type:**
  [`WorkflowTask`](_autosummary/au.workflow.html.md#au.workflow.WorkflowTask)
* **Returns:**
  WorkflowTask instance
* **Raises:**
  [**KeyError**](https://docs.python.org/3/builtins/exceptions.html#KeyError) – If task ID not found

#### get_task_result(task_id)

Get result for a task.

* **Parameters:**
  **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Task result
* **Raises:**
  [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – If task not completed or failed

### *class* au.TaskState(\*values)

Bases: [`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

State of a task in a workflow.

### *class* au.ThreadBackend(store=None, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations in separate threads (good for I/O-bound tasks).

```pycon
>>> import threading
>>> store = FileSystemStore("/tmp/thread_computations")
>>> backend = ThreadBackend(store)
```

#### launch(func, args, kwargs, key, store=None)

Launch computation in a new thread.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.TracingMiddleware(service_name='au-tasks', trace_backend=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for distributed tracing (OpenTelemetry compatible).

Provides trace IDs and span information for task execution.

#### after_compute(key, result)

Complete the trace span (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Start a new trace span (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Mark span as failed (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.TrackingTestBackend(middleware=None, `*`, tracker=None)

Bases: [`SyncTestBackend`](_autosummary/au.testing.html.md#au.testing.SyncTestBackend)

Test backend that tracks all executions.

Extends SyncTestBackend with detailed tracking for testing/debugging.

#### launch(func, args, kwargs, key, store=None)

Execute and track function call.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
  * **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Result key
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (falls back to the backend’s own store)
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.WorkflowBuilder(backend=None, store=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Fluent interface for building workflows.

Example::
: workflow = (WorkflowBuilder()
  : .add_task(‘step1’, process_data, data)
    .add_task(‘step2’, transform, depends_on=[‘step1’])
    .add_task(‘step3’, aggregate, depends_on=[‘step2’])
    .build())
  <br/>
  results = workflow.execute()

#### add_task(task_id, func, \*args, depends_on=None, \*\*kwargs)

Add a task to the workflow.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **depends_on** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – Optional dependencies
  * **\*\*kwargs** – Keyword arguments
* **Return type:**
  [`WorkflowBuilder`](_autosummary/au.workflow.html.md#au.workflow.WorkflowBuilder)
* **Returns:**
  Self for chaining

#### build()

Build and return the task graph.

* **Return type:**
  [`TaskGraph`](_autosummary/au.workflow.html.md#au.workflow.TaskGraph)
* **Returns:**
  TaskGraph instance

### *class* au.WorkflowTask(func, args=tuple(), kwargs=dict(), depends_on=list(), task_id=None, state=TaskState.PENDING, result=None, error=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

A task in a workflow with dependencies.

#### func

Function to execute

* **Type:**
  [`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)

#### args

Positional arguments

* **Type:**
  [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)

#### kwargs

Keyword arguments

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)

#### depends_on

List of task IDs this task depends on

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### task_id

Unique task ID

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### state

Current state

* **Type:**
  [`TaskState`](_autosummary/au.workflow.html.md#au.workflow.TaskState)

#### result

Result value (when completed)

* **Type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)

#### error

Error message (when failed)

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### is_ready_to_run(completed_tasks)

Check if all dependencies are completed.

* **Parameters:**
  **completed_tasks** ([`set`](https://docs.python.org/3/builtins/stdtypes.html#set)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Set of completed task IDs
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if ready to run

### au.async_compute(backend=None, store=None, `*`, base_path='/tmp/computations', ttl_seconds=3600, serialization=SerializationFormat.JSON, middleware=None)

Decorator to make functions asynchronous with status tracking.

It does not read the au settings (`AU_RETRY_*` and the like): those
configure the simple API ([`au.submit_task()`](_autosummary/au.html.md#au.submit_task)).

* **Parameters:**
  * **backend** ([`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend) | [`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Backend to execute computations (default: a ProcessBackend,
    or what `_backend_factory` builds when one is set).
    `@async_compute` may also be used bare, without parentheses.
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (default: FileSystemStore)
  * **base_path** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Path for FileSystemStore if no store provided
  * **ttl_seconds** ([`int`](https://docs.python.org/3/builtins/functions.html#int) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Time-to-live for results (default: 1 hour)
  * **serialization** ([`SerializationFormat`](_autosummary/au.base.html.md#au.base.SerializationFormat)) – Format for storing results
  * **middleware** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)] | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – List of middleware components
* **Return type:**
  [`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable)

The default backend runs each call with a copy of its middleware, in a
child process: a plain [`MetricsMiddleware`](_autosummary/au.html.md#au.MetricsMiddleware) counts there, not in the
instance you hold. Use [`SharedMetricsMiddleware`](_autosummary/au.html.md#au.SharedMetricsMiddleware) to count across
processes.

### Example

```pycon
>>> metrics = SharedMetricsMiddleware()
>>> @async_compute(
...     ttl_seconds=7200,
...     middleware=[LoggingMiddleware(), metrics]
... )
... def slow_computation(x: int) -> int:
...     return x * x
>>> handle = slow_computation(5)  # Returns immediately
>>> result = handle.get_result(timeout=10)
```

### au.async_task(func, \*args, backend=None, store=None, timeout=None, \*\*kwargs)

Context manager for async task execution.

The task is submitted on enter and its result retrieved on exit, as
`handle.result` (or `handle.error`, if it failed or the timeout passed).

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Seconds to wait for the result on exit. None: until the task ends, so
    give one where its outcome may be missing (a worker that is killed, a
    result that the disk refuses, a record that has expired). When the body of
    the `with` raises, the exit waits only if a timeout is given.
  * **\*\*kwargs** – Keyword arguments
* **Yields:**
  ComputationHandle for the task

Example::
: with async_task(my_func, 5, multiplier=2) as handle:
  : # Do other work while task runs
    print(“Working…”)
  <br/>
  # Result is ready here
  print(f”Result: {handle.result}”)

### au.cancel_task(task_id, backend=None, store=None)

Cancel a running task.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID to cancel
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend (uses default if not provided)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if cancellation was attempted, False otherwise

Example::
: task_id = submit_task(long_running_func)
  cancel_task(task_id)

### au.create_app_from_decorator(title='AU Task API', description='Async task management API')

Create a FastAPI app that auto-discovers @async_compute decorated functions.

#### NOTE
This requires functions to be imported/registered before app creation.

* **Parameters:**
  * **title** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API title
  * **description** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API description
* **Return type:**
  [`FastAPI`](_autosummary/au.http.html.md#au.http.FastAPI)
* **Returns:**
  FastAPI application instance

### au.create_observability_middleware(logging_level='INFO', enable_metrics=True, enable_tracing=False, on_start=None, on_complete=None, on_error=None)

Create a complete observability middleware stack.

* **Parameters:**
  * **logging_level** ([`int`](https://docs.python.org/3/builtins/functions.html#int) | [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Logging level
  * **enable_metrics** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Enable metrics collection
  * **enable_tracing** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Enable distributed tracing
  * **on_start** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional start hook
  * **on_complete** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional completion hook
  * **on_error** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional error hook
* **Return type:**
  [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)
* **Returns:**
  Composite middleware with all observability features

### au.create_test_backend(\*\*kwargs)

Create a test backend with optional configuration.

* **Parameters:**
  **\*\*kwargs** – Configuration options (currently accepts ‘middleware’)
* **Return type:**
  [`SyncTestBackend`](_autosummary/au.testing.html.md#au.testing.SyncTestBackend)
* **Returns:**
  SyncTestBackend instance

### au.create_test_store(\*\*kwargs)

Create a test store with optional configuration.

* **Parameters:**
  **\*\*kwargs** – Configuration options (accepts ‘ttl_seconds’)
* **Return type:**
  [`InMemoryStore`](_autosummary/au.testing.html.md#au.testing.InMemoryStore)
* **Returns:**
  InMemoryStore instance

### au.depends_on(\*dependency_funcs)

Decorator to specify task dependencies.

Usage:

```default
@async_compute
def step1(n): return n * 2

@async_compute
def step2(n): return n + 10

@async_compute
@depends_on(step1, step2)
def step3(result1, result2):
    return result1 + result2
```

#### NOTE
This is a simplified version. Full implementation would
require integration with the async_compute decorator.

* **Parameters:**
  **\*dependency_funcs** – Functions this task depends on
* **Returns:**
  Decorator function

### au.get_config(config_file=None, \*\*overrides)

Get configuration with cascade: env vars → config file → defaults → overrides.

* **Parameters:**
  * **config_file** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Path`](https://docs.python.org/3/library/pathlib.html#pathlib.Path)]) – Optional path to configuration file
  * **\*\*overrides** – Explicit configuration overrides
* **Return type:**
  [`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)
* **Returns:**
  AUConfig instance with resolved configuration

### Example

```pycon
>>> config = get_config()  # Uses environment and defaults
>>> config = get_config(backend='redis', redis_url='redis://localhost')
>>> config = get_config(config_file=Path('custom.toml'))
```

### au.get_global_config()

Get the global configuration instance.

If not set, creates one from environment and config files.

* **Return type:**
  [`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)
* **Returns:**
  Global AUConfig instance

### au.get_handle(task_id, backend=None, store=None)

Get a handle for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`ComputationHandle`](_autosummary/au.base.html.md#au.base.ComputationHandle)
* **Returns:**
  ComputationHandle instance

Example::
: task_id = submit_task(my_func, 5)
  handle = get_handle(task_id)
  result = handle.get_result(timeout=10)

### au.get_many(task_ids, timeout=None, store=None)

Get results for multiple tasks.

* **Parameters:**
  * **task_ids** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – List of task IDs
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional timeout (applies to each task)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  List of results

Example::
: task_ids = submit_many(tasks)
  results = get_many(task_ids, timeout=10)

### au.get_result(task_id, timeout=None, store=None)

Get result for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional timeout in seconds
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Task result
* **Raises:**
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If timeout exceeded
  * [**Exception**](https://docs.python.org/3/builtins/exceptions.html#Exception) – If task failed

Example::
: task_id = submit_task(my_func, 5)
  result = get_result(task_id, timeout=10)

### au.get_status(task_id, store=None)

Get status for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`ComputationStatus`](_autosummary/au.base.html.md#au.base.ComputationStatus)
* **Returns:**
  Task status (PENDING, RUNNING, COMPLETED, FAILED)

Example::
: task_id = submit_task(my_func, 5)
  status = get_status(task_id)
  if status == ComputationStatus.COMPLETED:
  <br/>
  > result = get_result(task_id)

### au.is_ready(task_id, store=None)

Check if task is ready (completed or failed).

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if task is complete, False otherwise

Example::
: task_id = submit_task(my_func, 5)
  while not is_ready(task_id):
  <br/>
  > time.sleep(0.1)
  <br/>
  result = get_result(task_id)

### au.mk_flask_interface(functions=None, backend=None, store=None)

Create a Flask application for task management.

* **Parameters:**
  * **functions** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)]]) – Optional list of functions to register
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  Flask
* **Returns:**
  Flask application instance
* **Raises:**
  [**ImportError**](https://docs.python.org/3/builtins/exceptions.html#ImportError) – If Flask is not installed

### au.mk_http_interface(functions=None, backend=None, store=None, title='AU Task API', description='Async task management API', version='0.1.0')

Create a FastAPI application for task management.

* **Parameters:**
  * **functions** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)]]) – Optional list of functions to register
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend for task execution
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store for results
  * **title** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API title
  * **description** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API description
  * **version** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API version
* **Return type:**
  [`FastAPI`](_autosummary/au.http.html.md#au.http.FastAPI)
* **Returns:**
  FastAPI application instance
* **Raises:**
  [**ImportError**](https://docs.python.org/3/builtins/exceptions.html#ImportError) – If FastAPI is not installed

Example::
: def my_func(n: int) -> int:  # a plain function: the interface launches it
  : return n \* 2
  <br/>
  app = mk_http_interface([my_func])
  # Run with: uvicorn main:app –reload

### au.mock_async(backend=None, `*`, store=None)

Run every task launched inside the block on a synchronous test backend.

It becomes the default backend of [`au.async_compute()`](_autosummary/au.html.md#au.async_compute) and of the
simple API (`au.submit_task`, …), and wins over a
`set_default_backend` made inside the block, which is undone on exit.
The default mock runs the middleware each surface was given (the simple
API’s comes from the settings); a `backend` you pass runs as you built
it, and the decorator’s middleware is then dropped, with a warning. The simple API’s results go to
`store` (a fresh InMemoryStore by default), which is restored on exit:
read them inside the block, or pass a store you keep.

Usage:

```default
with mock_async() as mock:
    @async_compute
    def my_func(n: int) -> int:
        return n * 2

    handle = my_func(5)
    assert mock.task_count == 1
    assert handle.get_result() == 10
```

* **Parameters:**
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional custom backend (defaults to TrackingTestBackend)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – The simple API’s store inside the block (default: in memory)
* **Yields:**
  MockTaskTracker instance

### au.reset_global_config()

Reset the global configuration to None.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.retry_with_policy(func, args=(), kwargs=None, policy=None)

Execute a function with retry policy.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments for function
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments for function
  * **policy** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`RetryPolicy`](_autosummary/au.retry.html.md#au.retry.RetryPolicy)]) – Retry policy (None means no retry)
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Function return value
* **Raises:**
  **Last exception if all retries exhausted** – 

### au.set_default_backend(backend)

Set the default backend for simple API calls.

* **Parameters:**
  **backend** ([`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)) – Backend to use by default
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.set_default_store(store)

Set the default store for simple API calls.

* **Parameters:**
  **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)) – Store to use by default
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.set_global_config(config)

Set the global configuration instance.

* **Parameters:**
  **config** ([`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)) – AUConfig instance to use globally
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.submit_many(tasks, backend=None, store=None)

Submit multiple tasks at once.

* **Parameters:**
  * **tasks** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable), [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple), [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)]]) – List of (func, args, kwargs) tuples
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]
* **Returns:**
  List of task IDs

Example::
: tasks = [
  : (func1, (1,), {}),
    (func2, (2,), {‘multiplier’: 3}),
  <br/>
  ]
  task_ids = submit_many(tasks)

### au.submit_task(func, \*args, key=None, backend=None, store=None, retry_policy=None, \*\*kwargs)

Submit a task for async execution without decorator.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments for function
  * **key** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Optional caller-supplied idempotency key. When omitted, a fresh key
    is minted per call. When supplied and a live (in-flight) computation
    already exists for that key, the existing task is returned instead of
    launching a duplicate — so a resubmit runs the work at most once while
    it is in flight. A terminal (completed/failed/cancelled) or expired
    key re-runs.
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend (uses default if not provided)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
  * **retry_policy** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`RetryPolicy`](_autosummary/au.retry.html.md#au.retry.RetryPolicy)]) – Optional retry policy. When omitted, the configured one
    applies (`AU_RETRY_ENABLED` and the `AU_RETRY_*` settings);
    pass `RetryPolicy(max_attempts=1)` to run once regardless.
  * **\*\*kwargs** – Keyword arguments for function
* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)
* **Returns:**
  Task ID (key) for retrieving results

Example::
: task_id = submit_task(my_func, 5, multiplier=2)
  result = get_result(task_id, timeout=10)
  <br/>
  # Idempotent submission: resubmitting the same key while in flight
  # returns the running task rather than launching a duplicate.
  >>> task_id = submit_task(my_func, 5, key=”my-job”)  # doctest: +SKIP
  >>> same_id = submit_task(my_func, 5, key=”my-job”)  # doctest: +SKIP

### au.temporary_async_compute(\*\*kwargs)

Context manager for temporary async computations with automatic cleanup.

### Example

```pycon
>>> with temporary_async_compute(ttl_seconds=60) as async_func:
...     @async_func
...     def compute(x):
...         return x * 2
...     handle = compute(5)
...     result = handle.get_result(timeout=5)
```

### Modules

| [`api`](_autosummary/au.api.html.md#module-au.api)           | Simplified API for AU - direct task submission without decorators.          |
|------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| [`backends`](_autosummary/au.backends.html.md#module-au.backends) | \_\_init_\_.py for au.backends package                                      |
| [`base`](_autosummary/au.base.html.md#module-au.base)         | Asynchronous computation framework with pluggable backends.                 |
| [`config`](_autosummary/au.config.html.md#module-au.config)     | Configuration management for AU with convention-over-configuration support. |
| [`hooks`](_autosummary/au.hooks.html.md#module-au.hooks)       | Enhanced hooks and observability for AU.                                    |
| [`http`](_autosummary/au.http.html.md#module-au.http)         | HTTP interface for AU task management.                                      |
| [`retry`](_autosummary/au.retry.html.md#module-au.retry)       | Retry policies and error handling for AU.                                   |
| [`testing`](_autosummary/au.testing.html.md#module-au.testing)   | Testing utilities for AU.                                                   |
| [`workflow`](_autosummary/au.workflow.html.md#module-au.workflow) | Workflow and task dependency management for AU.                             |


# _autosummary/au.api.html.md

# au.api

Simplified API for AU - direct task submission without decorators.

Provides simple functions for submitting and retrieving async tasks
without requiring decorator patterns.

### Module Attributes

| [`TASKS_LOGGER`](_autosummary/au.api.html.md#au.api.TASKS_LOGGER)   | like any library log, it shows only once the app configures logging (au's own warnings and errors, on `au.base`, still reach stderr by default).   |
|-----------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|

### Functions

| [`async_task`](_autosummary/au.api.html.md#au.api.async_task)(func, \*args[, backend, store, ...])   | Context manager for async task execution.            |
|----------------------------------------------------------------------------------------------------|------------------------------------------------------|
| [`cancel_task`](_autosummary/au.api.html.md#au.api.cancel_task)(task_id[, backend, store])            | Cancel a running task.                               |
| [`get_handle`](_autosummary/au.api.html.md#au.api.get_handle)(task_id[, backend, store])             | Get a handle for a task ID.                          |
| [`get_many`](_autosummary/au.api.html.md#au.api.get_many)(task_ids[, timeout, store])              | Get results for multiple tasks.                      |
| [`get_result`](_autosummary/au.api.html.md#au.api.get_result)(task_id[, timeout, store])             | Get result for a task ID.                            |
| [`get_status`](_autosummary/au.api.html.md#au.api.get_status)(task_id[, store])                      | Get status for a task ID.                            |
| [`is_ready`](_autosummary/au.api.html.md#au.api.is_ready)(task_id[, store])                        | Check if task is ready (completed or failed).        |
| [`set_default_backend`](_autosummary/au.api.html.md#au.api.set_default_backend)(backend)                      | Set the default backend for simple API calls.        |
| [`set_default_store`](_autosummary/au.api.html.md#au.api.set_default_store)(store)                          | Set the default store for simple API calls.          |
| [`submit_many`](_autosummary/au.api.html.md#au.api.submit_many)(tasks[, backend, store])              | Submit multiple tasks at once.                       |
| [`submit_task`](_autosummary/au.api.html.md#au.api.submit_task)(func, \*args[, key, backend, ...])    | Submit a task for async execution without decorator. |

### au.api.TASKS_LOGGER *= 'au.tasks'*

like
any library log, it shows only once the app configures logging (au’s own
warnings and errors, on `au.base`, still reach stderr by default).

* **Type:**
  Where the simple API logs each task’s lifecycle. It has a NullHandler

### au.api.async_task(func, \*args, backend=None, store=None, timeout=None, \*\*kwargs)

Context manager for async task execution.

The task is submitted on enter and its result retrieved on exit, as
`handle.result` (or `handle.error`, if it failed or the timeout passed).

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Seconds to wait for the result on exit. None: until the task ends, so
    give one where its outcome may be missing (a worker that is killed, a
    result that the disk refuses, a record that has expired). When the body of
    the `with` raises, the exit waits only if a timeout is given.
  * **\*\*kwargs** – Keyword arguments
* **Yields:**
  ComputationHandle for the task

Example::
: with async_task(my_func, 5, multiplier=2) as handle:
  : # Do other work while task runs
    print(“Working…”)
  <br/>
  # Result is ready here
  print(f”Result: {handle.result}”)

### au.api.cancel_task(task_id, backend=None, store=None)

Cancel a running task.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID to cancel
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend (uses default if not provided)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if cancellation was attempted, False otherwise

Example::
: task_id = submit_task(long_running_func)
  cancel_task(task_id)

### au.api.get_handle(task_id, backend=None, store=None)

Get a handle for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`ComputationHandle`](_autosummary/au.base.html.md#au.base.ComputationHandle)
* **Returns:**
  ComputationHandle instance

Example::
: task_id = submit_task(my_func, 5)
  handle = get_handle(task_id)
  result = handle.get_result(timeout=10)

### au.api.get_many(task_ids, timeout=None, store=None)

Get results for multiple tasks.

* **Parameters:**
  * **task_ids** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – List of task IDs
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional timeout (applies to each task)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  List of results

Example::
: task_ids = submit_many(tasks)
  results = get_many(task_ids, timeout=10)

### au.api.get_result(task_id, timeout=None, store=None)

Get result for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional timeout in seconds
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Task result
* **Raises:**
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If timeout exceeded
  * [**Exception**](https://docs.python.org/3/builtins/exceptions.html#Exception) – If task failed

Example::
: task_id = submit_task(my_func, 5)
  result = get_result(task_id, timeout=10)

### au.api.get_status(task_id, store=None)

Get status for a task ID.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`ComputationStatus`](_autosummary/au.base.html.md#au.base.ComputationStatus)
* **Returns:**
  Task status (PENDING, RUNNING, COMPLETED, FAILED)

Example::
: task_id = submit_task(my_func, 5)
  status = get_status(task_id)
  if status == ComputationStatus.COMPLETED:
  <br/>
  > result = get_result(task_id)

### au.api.is_ready(task_id, store=None)

Check if task is ready (completed or failed).

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID returned from submit_task
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if task is complete, False otherwise

Example::
: task_id = submit_task(my_func, 5)
  while not is_ready(task_id):
  <br/>
  > time.sleep(0.1)
  <br/>
  result = get_result(task_id)

### au.api.set_default_backend(backend)

Set the default backend for simple API calls.

* **Parameters:**
  **backend** ([`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)) – Backend to use by default
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.api.set_default_store(store)

Set the default store for simple API calls.

* **Parameters:**
  **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)) – Store to use by default
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.api.submit_many(tasks, backend=None, store=None)

Submit multiple tasks at once.

* **Parameters:**
  * **tasks** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable), [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple), [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)]]) – List of (func, args, kwargs) tuples
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]
* **Returns:**
  List of task IDs

Example::
: tasks = [
  : (func1, (1,), {}),
    (func2, (2,), {‘multiplier’: 3}),
  <br/>
  ]
  task_ids = submit_many(tasks)

### au.api.submit_task(func, \*args, key=None, backend=None, store=None, retry_policy=None, \*\*kwargs)

Submit a task for async execution without decorator.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments for function
  * **key** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Optional caller-supplied idempotency key. When omitted, a fresh key
    is minted per call. When supplied and a live (in-flight) computation
    already exists for that key, the existing task is returned instead of
    launching a duplicate — so a resubmit runs the work at most once while
    it is in flight. A terminal (completed/failed/cancelled) or expired
    key re-runs.
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend (uses default if not provided)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store (uses default if not provided)
  * **retry_policy** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`RetryPolicy`](_autosummary/au.retry.html.md#au.retry.RetryPolicy)]) – Optional retry policy. When omitted, the configured one
    applies (`AU_RETRY_ENABLED` and the `AU_RETRY_*` settings);
    pass `RetryPolicy(max_attempts=1)` to run once regardless.
  * **\*\*kwargs** – Keyword arguments for function
* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)
* **Returns:**
  Task ID (key) for retrieving results

Example::
: task_id = submit_task(my_func, 5, multiplier=2)
  result = get_result(task_id, timeout=10)
  <br/>
  # Idempotent submission: resubmitting the same key while in flight
  # returns the running task rather than launching a duplicate.
  >>> task_id = submit_task(my_func, 5, key=”my-job”)  # doctest: +SKIP
  >>> same_id = submit_task(my_func, 5, key=”my-job”)  # doctest: +SKIP


# _autosummary/au.backends.html.md

# au.backends

\_\_init_\_.py for au.backends package

### Modules

| [`rq_backend`](_autosummary/au.backends.rq_backend.html.md#module-au.backends.rq_backend)             | RQ (Redis Queue) backend for au framework.          |
|-------------------------------------------------------------------------------------------------------|-----------------------------------------------------|
| [`supabase_backend`](_autosummary/au.backends.supabase_backend.html.md#module-au.backends.supabase_backend) | Supabase PostgreSQL queue backend for au framework. |


# _autosummary/au.backends.rq_backend.html.md

# au.backends.rq_backend

RQ (Redis Queue) backend for au framework.

This module provides RQBackend for distributed task queuing using Redis.
It requires the ‘rq’ and ‘redis’ packages to be installed.

### Classes

| [`RQBackend`](_autosummary/au.backends.rq_backend.html.md#au.backends.rq_backend.RQBackend)([store, rq_queue, middleware])   | Backend that uses RQ (Redis Queue) for distributed task processing.   |
|---------------------------------------------------------------------------------------------|-----------------------------------------------------------------------|

### *class* au.backends.rq_backend.RQBackend(store=None, rq_queue=None, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Backend that uses RQ (Redis Queue) for distributed task processing.

This backend enqueues tasks to Redis and relies on RQ workers to process them.

### Example

```pycon
>>> import redis
>>> from rq import Queue
>>> redis_conn = redis.Redis()
>>> queue = Queue(connection=redis_conn)
>>> backend = RQBackend(store, queue)
```

#### launch(func, args, kwargs, key, store=None)

Enqueue computation task to RQ.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Attempt to cancel RQ job by key.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)


# _autosummary/au.backends.supabase_backend.html.md

# au.backends.supabase_backend

Supabase PostgreSQL queue backend for au framework.

This module provides SupabaseQueueBackend for distributed task queuing using
Supabase PostgreSQL as a simulated queue. It requires the ‘supabase’ package.

### Classes

| [`SupabaseQueueBackend`](_autosummary/au.backends.supabase_backend.html.md#au.backends.supabase_backend.SupabaseQueueBackend)([store, ...])   | Backend that uses Supabase PostgreSQL as a simulated task queue.   |
|---------------------------------------------------------------------------------------|--------------------------------------------------------------------|

### *class* au.backends.supabase_backend.SupabaseQueueBackend(store=None, supabase_client=None, queue_table_name='au_task_queue', max_concurrent_tasks=2, polling_interval_seconds=1.0, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Backend that uses Supabase PostgreSQL as a simulated task queue.

This backend stores tasks in a PostgreSQL table and uses an internal polling
worker to process them. This is a simulated queue and may have different
performance characteristics than dedicated message brokers.

Required table schema:
: CREATE TABLE au_task_queue (
  : task_id UUID PRIMARY KEY,
    func_data BYTEA NOT NULL,
    status TEXT NOT NULL DEFAULT ‘pending’,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    worker_id TEXT
  <br/>
  );

### Example

```pycon
>>> from supabase import create_client
>>> supabase = create_client(url, key)
>>> backend = SupabaseQueueBackend(store, supabase)
```

#### launch(func, args, kwargs, key, store=None)

Enqueue task to Supabase PostgreSQL table.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### shutdown()

Shutdown the polling workers.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Attempt to terminate a task by marking it as failed.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)


# _autosummary/au.base.html.md

# au.base

Asynchronous computation framework with pluggable backends.

This module provides a decorator-based approach to transform synchronous functions
into asynchronous ones that return immediately with a handle to check status
and retrieve results later.

## Architecture Overview:

1. Storage abstraction (ComputationStore): Implements MutableMapping interface
2. Execution abstraction (ComputationBackend): Handles computation launching
3. Result handling (ComputationHandle): Clean API for status/result retrieval
4. Middleware system: For cross-cutting concerns like logging and metrics
5. Cleanup mechanisms: Automatic expiration of old results

## Usage Patterns:

Simple file-based async:

```pycon
>>> @async_compute()
... def my_function(x):
...     return x * 2
```

Custom configuration (example setup):

```pycon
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
```

Shared infrastructure:

```pycon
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
```

### Module Attributes

| [`BackendFactory`](_autosummary/au.base.html.md#au.base.BackendFactory)   | how a surface given no backend builds one.   |
|-------------------------------------------------------------------|----------------------------------------------|

### Functions

| [`async_compute`](_autosummary/au.base.html.md#au.base.async_compute)([backend, store, base_path, ...])   | Decorator to make functions asynchronous with status tracking.                                                             |
|----------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------|
| [`call_hooks`](_autosummary/au.base.html.md#au.base.call_hooks)(middleware, hook, \*args)              | Call `hook` on every middleware, whatever the others raise.                                                                |
| [`compute_and_record`](_autosummary/au.base.html.md#au.base.compute_and_record)(func, args, kwargs, \*, ...)   | Run `func`, record its outcome under `key`, and drive the middleware.                                                      |
| [`moment_iso`](_autosummary/au.base.html.md#au.base.moment_iso)(moment)                                | ISO 8601 with its UTC offset (a naive moment read as local time), so a reader in another time zone reads the same instant. |
| [`temporary_async_compute`](_autosummary/au.base.html.md#au.base.temporary_async_compute)(\*\*kwargs)               | Context manager for temporary async computations with automatic cleanup.                                                   |

### Classes

| [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)([middleware])               | Abstract base for computation execution backends.                                     |
|-------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------|
| [`ComputationHandle`](_autosummary/au.base.html.md#au.base.ComputationHandle)(key, store[, backend])       | Handle to check status and retrieve results of async computation.                     |
| [`ComputationResult`](_autosummary/au.base.html.md#au.base.ComputationResult)(value, status[, error, ...]) | Result of a computation with metadata.                                                |
| [`ComputationStatus`](_autosummary/au.base.html.md#au.base.ComputationStatus)(\*values)                    | Status of a computation task.                                                         |
| [`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)(\*[, ttl_seconds])            | Abstract base for storing computation results with TTL support.                       |
| [`FileSystemStore`](_autosummary/au.base.html.md#au.base.FileSystemStore)(base_path, \*[, suffix, ...])  | Store computation results in the filesystem with automatic cleanup.                   |
| [`LoggingMiddleware`](_autosummary/au.base.html.md#au.base.LoggingMiddleware)(\*[, level, logger_name])    | Middleware for logging computation lifecycle.                                         |
| [`MetricsMiddleware`](_autosummary/au.base.html.md#au.base.MetricsMiddleware)()                            | Middleware for collecting computation metrics, in the copy that runs the computation. |
| [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)()                                   | Base class for middleware components.                                                 |
| [`ProcessBackend`](_autosummary/au.base.html.md#au.base.ProcessBackend)([store, middleware])            | Execute computations in separate processes with middleware support.                   |
| [`RemoteAPIBackend`](_autosummary/au.base.html.md#au.base.RemoteAPIBackend)(store, \*, api_url[, ...])    | Example backend for remote computation services.                                      |
| [`SerializationFormat`](_autosummary/au.base.html.md#au.base.SerializationFormat)(\*values)                  | Supported serialization formats.                                                      |
| [`SharedMetricsMiddleware`](_autosummary/au.base.html.md#au.base.SharedMetricsMiddleware)([...])                 | Metrics middleware using shared memory for multiprocessing.                           |
| [`StdLibQueueBackend`](_autosummary/au.base.html.md#au.base.StdLibQueueBackend)([store, max_workers, ...])  | Execute computations using Python's standard library concurrent.futures.              |
| [`ThreadBackend`](_autosummary/au.base.html.md#au.base.ThreadBackend)([store, middleware])             | Execute computations in separate threads (good for I/O-bound tasks).                  |

### Exceptions

| [`ComputationCancelledError`](_autosummary/au.base.html.md#au.base.ComputationCancelledError)   | Raised by [`ComputationHandle.get_result()`](_autosummary/au.base.html.md#au.base.ComputationHandle.get_result) when a computation was cancelled.                                            |
|------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`StoredError`](_autosummary/au.base.html.md#au.base.StoredError)                 | Stands in, after a store's round trip, for an error au does not rebuild as itself: any class but a builtin `Exception` one, or one whose rebuilt message would differ. |

### au.base.BackendFactory

how a surface given no backend builds one.

* **Type:**
  `(store, middleware) -> backend`

alias of [`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable)[[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None), [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[Middleware]], ComputationBackend]

### *class* au.base.ComputationBackend(middleware=None)

Bases: [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

Abstract base for computation execution backends.

#### *abstractmethod* launch(func, args, kwargs, key, store=None)

Launch the computation asynchronously.

The backend should execute `func(*args, **kwargs)` and store the result
under `key`. The result store is resolved by `_resolve_store()`:
`store` (passed per-launch by the simple `au.api` surface) takes
precedence, falling back to the backend’s own `self.store` (set at
construction by the `async_compute` decorator path).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Attempt to terminate the computation. Default: do nothing.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.base.ComputationCancelledError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Raised by [`ComputationHandle.get_result()`](_autosummary/au.base.html.md#au.base.ComputationHandle.get_result) when a computation was cancelled.

This lets callers distinguish a deliberate user cancellation (a first-class
`ComputationStatus.CANCELLED`) from a genuine computation failure
(`ComputationStatus.FAILED`) without string-sniffing the error message.

### *class* au.base.ComputationHandle`T`(key, store, backend=None)

Bases: [`Generic`](https://docs.python.org/3/library/typing.html#typing.Generic)[`T`]

Handle to check status and retrieve results of async computation.

```pycon
>>> handle = ComputationHandle("test-key", FileSystemStore("/tmp"))
>>> handle.is_ready()
False
```

#### cancel(`*`, reason='Computation cancelled')

Attempt to cancel the computation.

A computation nothing has written yet (the worker has not started) is
cancelled too: the worker will find CANCELLED and not run it over.

Writes a first-class `ComputationStatus.CANCELLED` result (not a
`FAILED` one), so callers can tell a deliberate cancellation apart from
a genuine failure via [`get_status()`](_autosummary/au.base.html.md#au.base.ComputationHandle.get_status) without inspecting error text.

* **Parameters:**
  **reason** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Human-readable reason stored on the result’s
  `terminal_reason` (surfaced by
  [`ComputationCancelledError`](_autosummary/au.base.html.md#au.base.ComputationCancelledError) from [`get_result()`](_autosummary/au.base.html.md#au.base.ComputationHandle.get_result)).
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if cancelled, False if already in a terminal state.

#### NOTE
A thread, or a pool task that is already running, cannot be
stopped; the au workers keep CANCELLED final anyway by not writing
their outcome over it. `after_compute` then receives the CANCELLED
result. Each of those writes is a compare-and-set
([`ComputationStore.write_unless()`](_autosummary/au.base.html.md#au.base.ComputationStore.write_unless)), as is this one: across
processes that holds only for a store whose compare-and-set spans
them (`FileSystemStore` where the filesystem has record locks).

#### get_result(`*`, timeout=None)

Get the computation result, optionally waiting for completion.

* **Parameters:**
  **timeout** ([`float`](https://docs.python.org/3/builtins/functions.html#float) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Maximum seconds to wait. None means no waiting.
* **Raises:**
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If timeout expires before completion.
  * [**Exception**](https://docs.python.org/3/builtins/exceptions.html#Exception) – If the computation failed.
* **Return type:**
  `T`

#### get_status()

Get the current status of the computation.

* **Return type:**
  [`ComputationStatus`](_autosummary/au.base.html.md#au.base.ComputationStatus)

#### is_ready()

Check if the computation is complete.

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### *property* metadata *: [dict](https://docs.python.org/3/builtins/stdtypes.html#dict)[[str](https://docs.python.org/3/builtins/stdtypes.html#str), [Any](https://docs.python.org/3/library/typing.html#typing.Any)]*

Get computation metadata.

### *class* au.base.ComputationResult(value, status, error=None, created_at=datetime.now(), completed_at=None, metadata=dict(), terminal_reason=None, started_at=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Result of a computation with metadata.

```pycon
>>> result = ComputationResult("done", ComputationStatus.COMPLETED)
>>> result.is_ready
True
```

#### *property* duration *: [timedelta](https://docs.python.org/3/library/datetime.html#datetime.timedelta) | [None](https://docs.python.org/3/builtins/constants.html#None)*

How long the run took (from the record’s creation, if no start).

#### *property* is_ready *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Check if computation reached a terminal state (success, failure, or cancellation).

### *class* au.base.ComputationStatus(\*values)

Bases: [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Status of a computation task.

### *class* au.base.ComputationStore(`*`, ttl_seconds=None)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`ComputationResult`](_autosummary/au.base.html.md#au.base.ComputationResult)], [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

Abstract base for storing computation results with TTL support.

Stores should implement cleanup of expired results.

#### *abstractmethod* cleanup_expired()

Remove expired results. Returns count of removed items.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Whether every compare-and-set write to this store, from whatever
process or machine, goes through this [`write_unless()`](_autosummary/au.base.html.md#au.base.ComputationStore.write_unless) (default:
no, its lock holds off this process only). A store that can say yes (one living in a single
process, or whose compare-and-set is atomic where the data lives) lets
[`ComputationHandle.cancel()`](_autosummary/au.base.html.md#au.base.ComputationHandle.cancel) trust it rather than restate itself.

#### *abstractmethod* create_key()

Generate a unique key for a new computation.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### exclusive(key)

Hold off every other au writer of `key` while the block runs.

The default excludes writers in this process only, which covers a store
living in one process. A store written from several processes, or
several machines, overrides this with a lock they all share
([`FileSystemStore`](_autosummary/au.base.html.md#au.base.FileSystemStore) does). Not reentrant.

#### *abstractmethod* get_reconstruction_info()

Get information needed to reconstruct this store in a worker process.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

#### is_expired(result)

Check if a result has expired based on TTL.

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### write_unless(key, result, `*`, keep, stale_after=None)

Write `result` under `key` unless the status stored there is in
`keep`; return whether it wrote, and what the store now holds.

With `stale_after`, a record whose status is in `keep` is still
overwritten once it began (`started_at`, else `created_at`) at least
that long ago, compared in UTC (a naive time is taken as local): a
lease. For a reservation not yet started, it counts from the
reservation, so time spent queued counts too. Nothing fences the old
record’s writer: one still running past the lease may later write over
the new record (no per-submission token yet: i2mint/au#30).

A compare-and-set: au’s conditional writes (a worker’s RUNNING and
outcome, a caller’s CANCELLED) go through it, so none lands between
another’s read and write (i2mint/au#28). This default reads (with
`_read()`) and writes under [`exclusive()`](_autosummary/au.base.html.md#au.base.ComputationStore.exclusive). A store with an
atomic conditional write of its own overrides this method whole
instead, and answers True to [`compare_and_set_spans_writers`](_autosummary/au.base.html.md#au.base.ComputationStore.compare_and_set_spans_writers): on
a database, one `UPDATE ... WHERE status NOT IN (:keep) OR
coalesce(started_at, created_at) <= now() - :stale_after` (the `OR`
only with `stale_after`). A read that fails raises.

```pycon
>>> from au.testing import InMemoryStore
>>> store = InMemoryStore()
>>> done = ComputationResult(1, ComputationStatus.COMPLETED)
>>> store.write_unless("k", done, keep=_CANCELLED)[0]
True
>>> store["k"] = ComputationResult(None, ComputationStatus.CANCELLED)
>>> wrote, held = store.write_unless("k", done, keep=_CANCELLED)
>>> wrote, held.status.value
(False, 'cancelled')
```

* **Return type:**
  [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`bool`](https://docs.python.org/3/builtins/functions.html#bool), [`ComputationResult`](_autosummary/au.base.html.md#au.base.ComputationResult)]

### *class* au.base.FileSystemStore(base_path, `*`, suffix='.json', ttl_seconds=None, serialization=SerializationFormat.JSON, auto_cleanup=True, cleanup_probability=0.1)

Bases: [`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)

Store computation results in the filesystem with automatic cleanup.

A key, followed by `suffix`, is the name of its file: one that cannot be a file
name (with a `/`, say) is refused with a `ValueError` that is a `KeyError` too.

```pycon
>>> import tempfile
>>> with tempfile.TemporaryDirectory() as tmpdir:
...     store = FileSystemStore(tmpdir, ttl_seconds=3600)
...     key = store.create_key()
...     store[key] = ComputationResult(42, ComputationStatus.COMPLETED)
...     store[key].value
42
```

#### cleanup_expired()

Remove expired results from filesystem.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

Yes, where record locks work in this directory (POSIX, and not a
filesystem found to refuse them). It is this process’s finding: it
assumes the other writers’ locks work too, which a filesystem whose
lock service fails for some processes only would belie.

#### create_key()

Generate a unique filename.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### exclusive(key)

Exclude every au writer of this directory, in any process, where
POSIX record locks exist; elsewhere (Windows, or a filesystem without
locks), the writers in this process.

A record lock (`lockf`), not `flock`: a forked child does not
inherit it, where it shares an `flock` held by the parent at the fork
and then blocks on it for good. Record locks do not exclude the threads
of one process, hence the in-process lock around it, which also keeps
one thread’s close of the lock file from releasing another’s lock. The
lock file, one per directory, sits in the writing subdirectory so it
never looks like a key; a process killed holding it releases it.

#### get_reconstruction_info()

Get information needed to reconstruct this FileSystemStore in a worker process.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

### *class* au.base.LoggingMiddleware(`*`, level=10, logger_name=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for logging computation lifecycle.

```pycon
>>> LoggingMiddleware(level=logging.INFO).level
20
>>> LoggingMiddleware(level="INFO").level
20
```

#### after_compute(key, result)

Log computation completion.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Log computation start.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Log computation error.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.MetricsMiddleware

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for collecting computation metrics, in the copy that runs the
computation.

Every backend but ThreadBackend runs a copy (a child process’s, or one a
queue worker unpickled), so there the instance you hold counts nothing. Use
[`SharedMetricsMiddleware`](_autosummary/au.base.html.md#au.base.SharedMetricsMiddleware) with ProcessBackend to count across
processes.

```pycon
>>> metrics = MetricsMiddleware()
>>> metrics.get_stats()
{'total': 0, 'completed': 0, 'failed': 0, 'avg_duration': 0.0}
```

#### after_compute(key, result)

Update completion metrics.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Increment total computations.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_stats()

Get current metrics.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

#### on_error(key, error)

Update failure metrics.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.Middleware

Bases: [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

Base class for middleware components.

#### *abstractmethod* after_compute(key, result)

Called after computation completes.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *abstractmethod* before_compute(func, args, kwargs, key)

Called before computation starts.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *abstractmethod* on_error(key, error)

Called when computation fails (`error` may be a BaseException).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.ProcessBackend(store=None, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations in separate processes with middleware support.

A process that is killed leaves its task RUNNING until that is noticed, which
nothing does by itself: the task is recorded as FAILED when it is next asked about
through this backend (a handle, the simple API, a workflow, the HTTP interfaces),
submitted again, at the next launch, or at a `terminate`. The middleware ran in
that process, and hears nothing of it.

Not noticed: a process that ends by itself, with an exit code, before it wrote
anything for a key without a reservation (a launch by `async_compute`), since that
reads as a deleted record; and, in a store that does not keep `metadata`, a run
that had started.

#### launch(func, args, kwargs, key, store=None)

Launch computation in a new process.

The middleware goes to the child with the work and runs there only, so
each `before_compute` is released by an `after_compute` or
`on_error` in the same process (i2mint/au#14). Count across processes
with [`SharedMetricsMiddleware`](_autosummary/au.base.html.md#au.base.SharedMetricsMiddleware); a plain one counts in the child.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Terminate the process computing `key`, if it is still running.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.RemoteAPIBackend(store, `*`, api_url, api_key='', middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Example backend for remote computation services.

This integrates with external APIs that have their own
job tracking mechanisms.

#### launch(func, args, kwargs, key, store=None)

Launch computation via remote API.

In a real implementation, this would:

1. Serialize the function and arguments
2. Submit to the remote API
3. Poll for status updates
4. Store results when complete

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.SerializationFormat(\*values)

Bases: [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Supported serialization formats.

### *class* au.base.SharedMetricsMiddleware(total_computations=None, completed_computations=None, failed_computations=None, total_duration=None, lock=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Metrics middleware using shared memory for multiprocessing.

#### after_compute(key, result)

Count one more completion and add its duration.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Count one more computation.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_shared_state()

The shared counters and lock, to pass to another process’s middleware.

#### get_stats()

Totals so far: `total`, `completed`, `failed` and `avg_duration` (seconds).

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)

#### on_error(key, error)

Count one more failure.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.base.StdLibQueueBackend(store=None, max_workers=5, use_processes=True, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations using Python’s standard library concurrent.futures.

This backend uses ThreadPoolExecutor or ProcessPoolExecutor for in-memory
task queuing. Not persistent across application restarts.

#### launch(func, args, kwargs, key, store=None)

Launch computation using executor.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### shutdown()

Shutdown the executor.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

Attempt to cancel a running task.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.base.StoredError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Stands in, after a store’s round trip, for an error au does not rebuild
as itself: any class but a builtin `Exception` one, or one whose rebuilt
message would differ. Its class is named after the original and shown as
`au.stored.<module>.<name>` (`type_name` holds the original’s full
name); its message is the original’s. `except` the original class does
not match it: test `isinstance(error.__cause__, au.StoredError)` on what
`get_result` raises.

### *class* au.base.ThreadBackend(store=None, middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Execute computations in separate threads (good for I/O-bound tasks).

```pycon
>>> import threading
>>> store = FileSystemStore("/tmp/thread_computations")
>>> backend = ThreadBackend(store)
```

#### launch(func, args, kwargs, key, store=None)

Launch computation in a new thread.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.base.async_compute(backend=None, store=None, `*`, base_path='/tmp/computations', ttl_seconds=3600, serialization=SerializationFormat.JSON, middleware=None)

Decorator to make functions asynchronous with status tracking.

It does not read the au settings (`AU_RETRY_*` and the like): those
configure the simple API ([`au.submit_task()`](_autosummary/au.html.md#au.submit_task)).

* **Parameters:**
  * **backend** ([`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend) | [`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Backend to execute computations (default: a ProcessBackend,
    or what `_backend_factory` builds when one is set).
    `@async_compute` may also be used bare, without parentheses.
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (default: FileSystemStore)
  * **base_path** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Path for FileSystemStore if no store provided
  * **ttl_seconds** ([`int`](https://docs.python.org/3/builtins/functions.html#int) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Time-to-live for results (default: 1 hour)
  * **serialization** ([`SerializationFormat`](_autosummary/au.base.html.md#au.base.SerializationFormat)) – Format for storing results
  * **middleware** ([`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)] | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – List of middleware components
* **Return type:**
  [`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable)

The default backend runs each call with a copy of its middleware, in a
child process: a plain [`MetricsMiddleware`](_autosummary/au.base.html.md#au.base.MetricsMiddleware) counts there, not in the
instance you hold. Use [`SharedMetricsMiddleware`](_autosummary/au.base.html.md#au.base.SharedMetricsMiddleware) to count across
processes.

### Example

```pycon
>>> metrics = SharedMetricsMiddleware()
>>> @async_compute(
...     ttl_seconds=7200,
...     middleware=[LoggingMiddleware(), metrics]
... )
... def slow_computation(x: int) -> int:
...     return x * x
>>> handle = slow_computation(5)  # Returns immediately
>>> result = handle.get_result(timeout=10)
```

### au.base.call_hooks(middleware, hook, \*args)

Call `hook` on every middleware, whatever the others raise.

A failing hook is logged. A `BaseException` from one is re-raised once all
have run, so one hook cannot leave another middleware’s key registered.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.base.compute_and_record(func, args, kwargs, `*`, key, store, middleware, launch=None)

Run `func`, record its outcome under `key`, and drive the middleware.

The body the thread and queue workers run, and ProcessBackend’s child. Once
`before_compute` has run, exactly one of `after_compute` / `on_error`
runs too, whatever fails (a hook, the RUNNING write, the COMPLETED write, the
FAILED write), so middleware that registers a key in one can always release
it in the other. A `BaseException` (`asyncio.CancelledError`,
`SystemExit`, even `sys.exit(0)`) is recorded as FAILED like any error,
then re-raised (i2mint/au#12). A cancellation already recorded is final.
`launch` names this run in its RUNNING record’s metadata, for a backend that has
to tell it from another run under the same key.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.base.moment_iso(moment)

ISO 8601 with its UTC offset (a naive moment read as local time), so a
reader in another time zone reads the same instant.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str) | [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.base.temporary_async_compute(\*\*kwargs)

Context manager for temporary async computations with automatic cleanup.

### Example

```pycon
>>> with temporary_async_compute(ttl_seconds=60) as async_func:
...     @async_func
...     def compute(x):
...         return x * 2
...     handle = compute(5)
...     result = handle.get_result(timeout=5)
```


# _autosummary/au.config.html.md

# au.config

Configuration management for AU with convention-over-configuration support.

Supports configuration cascade:

1. Environment variables (AU_\*)
2. Config file (au.toml, au.yaml, .au.toml)
3. Explicit parameters

### Functions

| [`get_config`](_autosummary/au.config.html.md#au.config.get_config)([config_file])     | Get configuration with cascade: env vars → config file → defaults → overrides.      |
|--------------------------------------------------------------------------------|-------------------------------------------------------------------------------------|
| [`get_global_config`](_autosummary/au.config.html.md#au.config.get_global_config)()           | Get the global configuration instance.                                              |
| [`load_config_from_env`](_autosummary/au.config.html.md#au.config.load_config_from_env)()        | Load configuration from environment variables.                                      |
| [`load_config_from_file`](_autosummary/au.config.html.md#au.config.load_config_from_file)([path]) | Load configuration from file.                                                       |
| [`reset_global_config`](_autosummary/au.config.html.md#au.config.reset_global_config)()         | Reset the global configuration to None.                                             |
| [`set_global_config`](_autosummary/au.config.html.md#au.config.set_global_config)(config)     | Set the global configuration instance.                                              |
| [`setting_error`](_autosummary/au.config.html.md#au.config.setting_error)(name, problem)  | An error naming a bad setting both ways it is set: `AU_<NAME>` and `config.<name>`. |

### Classes

| [`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)([backend, redis_url, supabase_url, ...])   | Configuration for AU with smart defaults.   |
|------------------------------------------------------------------------------------------------------|---------------------------------------------|

### *class* au.config.AUConfig(backend='thread', redis_url=None, supabase_url=None, supabase_key=None, max_workers=4, storage='filesystem', storage_path='/tmp/au_tasks', ttl_seconds=3600, serialization='json', retry_enabled=False, retry_max_attempts=3, retry_backoff='exponential', retry_initial_delay=1.0, reservation_lease_seconds=None, logging_enabled=True, logging_level='INFO', http_host='127.0.0.1', http_port=8000, http_framework='fastapi')

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Configuration for AU with smart defaults.

### au.config.get_config(config_file=None, \*\*overrides)

Get configuration with cascade: env vars → config file → defaults → overrides.

* **Parameters:**
  * **config_file** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Path`](https://docs.python.org/3/library/pathlib.html#pathlib.Path)]) – Optional path to configuration file
  * **\*\*overrides** – Explicit configuration overrides
* **Return type:**
  [`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)
* **Returns:**
  AUConfig instance with resolved configuration

### Example

```pycon
>>> config = get_config()  # Uses environment and defaults
>>> config = get_config(backend='redis', redis_url='redis://localhost')
>>> config = get_config(config_file=Path('custom.toml'))
```

### au.config.get_global_config()

Get the global configuration instance.

If not set, creates one from environment and config files.

* **Return type:**
  [`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)
* **Returns:**
  Global AUConfig instance

### au.config.load_config_from_env()

Load configuration from environment variables.

Environment variables:

- AU_BACKEND: Backend type (thread, process, stdlib, redis, supabase)
- AU_REDIS_URL: Redis connection URL
- AU_SUPABASE_URL: Supabase project URL
- AU_SUPABASE_KEY: Supabase API key
- AU_MAX_WORKERS: Maximum number of workers
- AU_STORAGE: Storage type (filesystem, memory)
- AU_STORAGE_PATH: Path for filesystem storage
- AU_TTL_SECONDS: Time-to-live for results
- AU_SERIALIZATION: Serialization format (json, pickle)
- AU_RETRY_ENABLED: `submit_task` (so also `async_task`, `submit_many`,
  the HTTP endpoints and workflows) retries by the settings below when no
  `retry_policy` is passed (true/false)
- AU_RETRY_MAX_ATTEMPTS: Maximum attempts
- AU_RETRY_BACKOFF: exponential, linear or constant
- AU_RETRY_INITIAL_DELAY: Seconds before the first retry
- AU_RESERVATION_LEASE_SECONDS: How long a RUNNING record holds its
  idempotency key against a resubmit (unset: for good)
- AU_LOGGING_ENABLED: The simple API logs each task’s start and end
- AU_LOGGING_LEVEL: Level the simple API logs task start/completion at
  (a level name or number; not a filter: configure logging for that)
- AU_HTTP_HOST, AU_HTTP_PORT, AU_HTTP_FRAMEWORK (fastapi, flask): what
  `au.http.serve` defaults to
- AU_METRICS_ENABLED: removed; read only to warn that it does nothing

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary of configuration values from environment

### au.config.load_config_from_file(path=None)

Load configuration from file.

Searches for configuration files in order:

1. Explicit path if provided
2. au.toml in current directory
3. .au.toml in current directory
4. au.yaml in current directory
5. .au.yaml in current directory
6. ~/.au/config.toml

* **Parameters:**
  **path** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Path`](https://docs.python.org/3/library/pathlib.html#pathlib.Path)]) – Optional explicit path to config file
* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary of configuration values from file

### au.config.reset_global_config()

Reset the global configuration to None.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.config.set_global_config(config)

Set the global configuration instance.

* **Parameters:**
  **config** ([`AUConfig`](_autosummary/au.config.html.md#au.config.AUConfig)) – AUConfig instance to use globally
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.config.setting_error(name, problem)

An error naming a bad setting both ways it is set: `AU_<NAME>` and
`config.<name>`.

```pycon
>>> setting_error("retry_backoff", "is 'x'")
ValueError("AU_RETRY_BACKOFF (config.retry_backoff) is 'x'")
```

* **Return type:**
  [`ValueError`](https://docs.python.org/3/builtins/exceptions.html#ValueError)


# _autosummary/au.hooks.html.md

# au.hooks

Enhanced hooks and observability for AU.

Provides lifecycle hooks, event callbacks, and improved middleware.

### Functions

| [`create_observability_middleware`](_autosummary/au.hooks.html.md#au.hooks.create_observability_middleware)([...])   | Create a complete observability middleware stack.   |
|-------------------------------------------------------------------------------------------|-----------------------------------------------------|

### Classes

| [`CompositeMiddleware`](_autosummary/au.hooks.html.md#au.hooks.CompositeMiddleware)(middlewares)                  | Combines multiple middleware into one.                         |
|----------------------------------------------------------------------------------------------------|----------------------------------------------------------------|
| [`HooksMiddleware`](_autosummary/au.hooks.html.md#au.hooks.HooksMiddleware)([on_start, on_complete, ...])     | Middleware that provides lifecycle hooks.                      |
| [`MetricsCollectorMiddleware`](_autosummary/au.hooks.html.md#au.hooks.MetricsCollectorMiddleware)([metrics_backend])     | Enhanced metrics middleware with histogram support.            |
| [`TaskEvent`](_autosummary/au.hooks.html.md#au.hooks.TaskEvent)(task_id, event_type[, timestamp, data]) | Event fired during task lifecycle.                             |
| [`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)(\*args, \*\*kwargs)              | Protocol for task event handlers.                              |
| [`TracingMiddleware`](_autosummary/au.hooks.html.md#au.hooks.TracingMiddleware)([service_name, trace_backend])  | Middleware for distributed tracing (OpenTelemetry compatible). |

### *class* au.hooks.CompositeMiddleware(middlewares)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Combines multiple middleware into one.

Allows using multiple middleware together.

#### after_compute(key, result)

Call after_compute on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Call before_compute on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Call on_error on all middleware (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.hooks.HooksMiddleware(on_start=None, on_complete=None, on_error=None, on_retry=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware that provides lifecycle hooks.

Allows registering callbacks for different task events.

#### after_compute(key, result)

Called after successful computation (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Called before computation starts (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_events()

Get all recorded events.

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskEvent`](_autosummary/au.hooks.html.md#au.hooks.TaskEvent)]
* **Returns:**
  List of task events

#### on_error(key, error)

Called when computation fails (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.hooks.MetricsCollectorMiddleware(metrics_backend=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Enhanced metrics middleware with histogram support.

Collects detailed metrics about task execution.

#### after_compute(key, result)

Record successful completion metrics (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Track function invocation (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### get_metrics()

Get collected metrics.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary of metrics

#### on_error(key, error)

Record error metrics (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.hooks.TaskEvent(task_id, event_type, timestamp=datetime.now(), data=dict())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Event fired during task lifecycle.

#### task_id

Task identifier

* **Type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### event_type

Type of event (start, complete, error, retry)

* **Type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### timestamp

When event occurred

* **Type:**
  [`datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime)

#### data

Event-specific data

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]

### *class* au.hooks.TaskEventHandler(\*args, \*\*kwargs)

Bases: [`Protocol`](https://docs.python.org/3/library/typing.html#typing.Protocol)

Protocol for task event handlers.

### *class* au.hooks.TracingMiddleware(service_name='au-tasks', trace_backend=None)

Bases: [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)

Middleware for distributed tracing (OpenTelemetry compatible).

Provides trace IDs and span information for task execution.

#### after_compute(key, result)

Complete the trace span (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### before_compute(func, args, kwargs, key)

Start a new trace span (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### on_error(key, error)

Mark span as failed (base.Middleware protocol).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.hooks.create_observability_middleware(logging_level='INFO', enable_metrics=True, enable_tracing=False, on_start=None, on_complete=None, on_error=None)

Create a complete observability middleware stack.

* **Parameters:**
  * **logging_level** ([`int`](https://docs.python.org/3/builtins/functions.html#int) | [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Logging level
  * **enable_metrics** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Enable metrics collection
  * **enable_tracing** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Enable distributed tracing
  * **on_start** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional start hook
  * **on_complete** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional completion hook
  * **on_error** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskEventHandler`](_autosummary/au.hooks.html.md#au.hooks.TaskEventHandler)]) – Optional error hook
* **Return type:**
  [`Middleware`](_autosummary/au.base.html.md#au.base.Middleware)
* **Returns:**
  Composite middleware with all observability features


# _autosummary/au.http.html.md

# au.http

HTTP interface for AU task management.

Provides REST API endpoints for async task management using FastAPI.

### Functions

| [`Body`](_autosummary/au.http.html.md#au.http.Body)(\*args, \*\*kwargs)                        | Placeholder for `fastapi.Body` when it is not installed.                     |
|--------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------|
| [`Field`](_autosummary/au.http.html.md#au.http.Field)(\*args, \*\*kwargs)                       | Placeholder for `pydantic.Field` when it is not installed.                   |
| [`Query`](_autosummary/au.http.html.md#au.http.Query)(\*args, \*\*kwargs)                       | Placeholder for `fastapi.Query` when it is not installed.                    |
| [`create_app_from_decorator`](_autosummary/au.http.html.md#au.http.create_app_from_decorator)([title, description]) | Create a FastAPI app that auto-discovers @async_compute decorated functions. |
| [`mk_flask_interface`](_autosummary/au.http.html.md#au.http.mk_flask_interface)([functions, backend, store]) | Create a Flask application for task management.                              |
| [`mk_http_interface`](_autosummary/au.http.html.md#au.http.mk_http_interface)([functions, backend, ...])    | Create a FastAPI application for task management.                            |
| [`serve`](_autosummary/au.http.html.md#au.http.serve)([functions, host, port, framework, ...])  | Serve the task API for `functions`, blocking until the server stops.         |

### Classes

| [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)()          | Placeholder used when pydantic is not installed.   |
|-----------------------------------------------------------------------|----------------------------------------------------|
| [`FastAPI`](_autosummary/au.http.html.md#au.http.FastAPI)()            | Placeholder used when FastAPI is not installed.    |
| [`TaskCancelResponse`](_autosummary/au.http.html.md#au.http.TaskCancelResponse)() | Response model for task cancellation.              |
| [`TaskListResponse`](_autosummary/au.http.html.md#au.http.TaskListResponse)()   | Response model for task list.                      |
| [`TaskResultResponse`](_autosummary/au.http.html.md#au.http.TaskResultResponse)() | Response model for task result.                    |
| [`TaskStatusResponse`](_autosummary/au.http.html.md#au.http.TaskStatusResponse)() | Response model for task status.                    |
| [`TaskSubmitRequest`](_autosummary/au.http.html.md#au.http.TaskSubmitRequest)()  | Request model for task submission.                 |
| [`TaskSubmitResponse`](_autosummary/au.http.html.md#au.http.TaskSubmitResponse)() | Response model for task submission.                |

### Exceptions

| [`HTTPException`](_autosummary/au.http.html.md#au.http.HTTPException)   | Placeholder used when FastAPI is not installed.   |
|------------------------------------------------------------------|---------------------------------------------------|

### *class* au.http.BaseModel

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Placeholder used when pydantic is not installed.

### au.http.Body(\*args, \*\*kwargs)

Placeholder for `fastapi.Body` when it is not installed.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.http.FastAPI

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Placeholder used when FastAPI is not installed.

### au.http.Field(\*args, \*\*kwargs)

Placeholder for `pydantic.Field` when it is not installed.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.http.HTTPException

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Placeholder used when FastAPI is not installed.

### au.http.Query(\*args, \*\*kwargs)

Placeholder for `fastapi.Query` when it is not installed.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.http.TaskCancelResponse

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Response model for task cancellation.

### *class* au.http.TaskListResponse

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Response model for task list.

### *class* au.http.TaskResultResponse

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Response model for task result.

### *class* au.http.TaskStatusResponse

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Response model for task status.

### *class* au.http.TaskSubmitRequest

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Request model for task submission.

### *class* au.http.TaskSubmitResponse

Bases: [`BaseModel`](_autosummary/au.http.html.md#au.http.BaseModel)

Response model for task submission.

### au.http.create_app_from_decorator(title='AU Task API', description='Async task management API')

Create a FastAPI app that auto-discovers @async_compute decorated functions.

#### NOTE
This requires functions to be imported/registered before app creation.

* **Parameters:**
  * **title** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API title
  * **description** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API description
* **Return type:**
  [`FastAPI`](_autosummary/au.http.html.md#au.http.FastAPI)
* **Returns:**
  FastAPI application instance

### au.http.mk_flask_interface(functions=None, backend=None, store=None)

Create a Flask application for task management.

* **Parameters:**
  * **functions** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)]]) – Optional list of functions to register
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store
* **Return type:**
  Flask
* **Returns:**
  Flask application instance
* **Raises:**
  [**ImportError**](https://docs.python.org/3/builtins/exceptions.html#ImportError) – If Flask is not installed

### au.http.mk_http_interface(functions=None, backend=None, store=None, title='AU Task API', description='Async task management API', version='0.1.0')

Create a FastAPI application for task management.

* **Parameters:**
  * **functions** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)]]) – Optional list of functions to register
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional backend for task execution
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – Optional store for results
  * **title** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API title
  * **description** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API description
  * **version** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – API version
* **Return type:**
  [`FastAPI`](_autosummary/au.http.html.md#au.http.FastAPI)
* **Returns:**
  FastAPI application instance
* **Raises:**
  [**ImportError**](https://docs.python.org/3/builtins/exceptions.html#ImportError) – If FastAPI is not installed

Example::
: def my_func(n: int) -> int:  # a plain function: the interface launches it
  : return n \* 2
  <br/>
  app = mk_http_interface([my_func])
  # Run with: uvicorn main:app –reload

### au.http.serve(functions=None, `*`, host=None, port=None, framework=None, backend=None, store=None, run=None)

Serve the task API for `functions`, blocking until the server stops.

`host`, `port` and `framework` default to the `http_host`,
`http_port` and `http_framework` settings (`AU_HTTP_HOST`,
`AU_HTTP_PORT`, `AU_HTTP_FRAMEWORK`): `fastapi` (run with uvicorn) or
`flask`. `run(app, host=..., port=...)` replaces the framework’s own
runner, e.g. to serve with another ASGI server.

### Example

```pycon
>>> serve([process_data], port=8080)
```

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)


# _autosummary/au.retry.html.md

# au.retry

Retry policies and error handling for AU.

Provides configurable retry strategies with backoff policies.

### Functions

| [`retry_with_policy`](_autosummary/au.retry.html.md#au.retry.retry_with_policy)(func[, args, kwargs, policy])   | Execute a function with retry policy.   |
|----------------------------------------------------------------------------------------------------|-----------------------------------------|

### Classes

| [`BackoffStrategy`](_autosummary/au.retry.html.md#au.retry.BackoffStrategy)(\*values)                    | Backoff strategy for retries.     |
|-----------------------------------------------------------------------------------------------|-----------------------------------|
| [`RetryPolicy`](_autosummary/au.retry.html.md#au.retry.RetryPolicy)([max_attempts, backoff, ...])    | Configuration for retry behavior. |
| [`RetryState`](_autosummary/au.retry.html.md#au.retry.RetryState)([attempt_count, last_error, ...]) | State tracking for retries.       |

### Exceptions

| [`NonRetryableError`](_autosummary/au.retry.html.md#au.retry.NonRetryableError)   | Base class for errors that should not be retried.   |
|----------------------------------------------------------------------|-----------------------------------------------------|
| [`RetryableError`](_autosummary/au.retry.html.md#au.retry.RetryableError)      | Base class for errors that should be retried.       |

### *class* au.retry.BackoffStrategy(\*values)

Bases: [`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

Backoff strategy for retries.

### *exception* au.retry.NonRetryableError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Base class for errors that should not be retried.

### *class* au.retry.RetryPolicy(max_attempts=3, backoff=BackoffStrategy.EXPONENTIAL, initial_delay=1.0, max_delay=60.0, retry_on=list(), dont_retry_on=list(), on_retry=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Configuration for retry behavior.

#### max_attempts

Maximum number of retry attempts (including initial try)

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### backoff

Backoff strategy (exponential, linear, constant)

* **Type:**
  [`BackoffStrategy`](_autosummary/au.retry.html.md#au.retry.BackoffStrategy)

#### initial_delay

Initial delay in seconds before first retry

* **Type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)

#### max_delay

Maximum delay between retries

* **Type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)

#### retry_on

List of exception types to retry on (empty means retry all)

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Type`](https://docs.python.org/3/library/typing.html#typing.Type)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]]

#### dont_retry_on

List of exception types to never retry

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`Type`](https://docs.python.org/3/library/typing.html#typing.Type)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]]

#### on_retry

Optional callback called before each retry

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)[[[`int`](https://docs.python.org/3/builtins/functions.html#int), [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)], [`None`](https://docs.python.org/3/builtins/constants.html#None)]]

#### get_delay(attempt)

Calculate delay before next retry.

* **Parameters:**
  **attempt** ([`int`](https://docs.python.org/3/builtins/functions.html#int)) – Current attempt number (1-indexed)
* **Return type:**
  [`float`](https://docs.python.org/3/builtins/functions.html#float)
* **Returns:**
  Delay in seconds

#### should_retry(attempt, error)

Determine if we should retry given an attempt number and error.

* **Parameters:**
  * **attempt** ([`int`](https://docs.python.org/3/builtins/functions.html#int)) – Current attempt number (1-indexed)
  * **error** ([`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)) – Exception that occurred
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if should retry, False otherwise

### *class* au.retry.RetryState(attempt_count=0, last_error=None, will_retry=False, next_retry_at=None, retry_history=list())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

State tracking for retries.

#### attempt_count

Number of attempts made

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### last_error

Last exception encountered

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)]

#### will_retry

Whether another retry will be attempted

* **Type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

#### next_retry_at

Timestamp of next retry attempt

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]

#### retry_history

List of (timestamp, exception) tuples

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`float`](https://docs.python.org/3/builtins/functions.html#float), [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]

#### add_attempt(error, will_retry, next_retry_at=None)

Record a retry attempt.

* **Parameters:**
  * **error** ([`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)) – Exception that occurred
  * **will_retry** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – Whether another retry will happen
  * **next_retry_at** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Timestamp of next retry
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *exception* au.retry.RetryableError

Bases: [`Exception`](https://docs.python.org/3/builtins/exceptions.html#Exception)

Base class for errors that should be retried.

### au.retry.retry_with_policy(func, args=(), kwargs=None, policy=None)

Execute a function with retry policy.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments for function
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments for function
  * **policy** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`RetryPolicy`](_autosummary/au.retry.html.md#au.retry.RetryPolicy)]) – Retry policy (None means no retry)
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Function return value
* **Raises:**
  **Last exception if all retries exhausted** –


# _autosummary/au.testing.html.md

# au.testing

Testing utilities for AU.

Provides test backends, mocking utilities, and helpers for testing async code.

### Functions

| [`create_test_backend`](_autosummary/au.testing.html.md#au.testing.create_test_backend)(\*\*kwargs)   | Create a test backend with optional configuration.                      |
|------------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| [`create_test_store`](_autosummary/au.testing.html.md#au.testing.create_test_store)(\*\*kwargs)     | Create a test store with optional configuration.                        |
| [`mock_async`](_autosummary/au.testing.html.md#au.testing.mock_async)([backend, store])      | Run every task launched inside the block on a synchronous test backend. |

### Classes

| [`InMemoryStore`](_autosummary/au.testing.html.md#au.testing.InMemoryStore)([ttl_seconds])                      | In-memory store for testing.                        |
|----------------------------------------------------------------------------------------------------|-----------------------------------------------------|
| [`MockTaskTracker`](_autosummary/au.testing.html.md#au.testing.MockTaskTracker)([task_count, tasks_by_name, ...]) | Tracks task executions for testing.                 |
| [`SyncTestBackend`](_autosummary/au.testing.html.md#au.testing.SyncTestBackend)([middleware])                     | Synchronous test backend that executes immediately. |
| [`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)(func_name, args, kwargs[, ...])    | Record of a task call for testing/mocking.          |
| [`TrackingTestBackend`](_autosummary/au.testing.html.md#au.testing.TrackingTestBackend)([middleware, tracker])        | Test backend that tracks all executions.            |

### *class* au.testing.InMemoryStore(ttl_seconds=3600)

Bases: [`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)

In-memory store for testing.

Stores results in a dictionary without any persistence.
Useful for testing without filesystem dependencies.

#### cleanup_expired()

No-op for in-memory store (no automatic expiration).

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)
* **Returns:**
  0 (nothing cleaned up)

#### clear()

Clear all stored results.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *property* compare_and_set_spans_writers *: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

nothing in another process can write to this memory.

* **Type:**
  Yes

#### create_key()

Create a unique key for a computation.

* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)

#### get_reconstruction_info()

Get info needed to reconstruct this store.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)
* **Returns:**
  Dictionary with store type and parameters

### *class* au.testing.MockTaskTracker(task_count=0, tasks_by_name=dict(), all_tasks=list())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Tracks task executions for testing.

#### task_count

Total number of tasks executed

* **Type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### tasks_by_name

Dictionary mapping function names to call records

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]]

#### all_tasks

List of all task call records

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]

#### call_count(func_name)

Get call count for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)
* **Returns:**
  Number of calls

#### get_calls(func_name)

Get all calls for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]
* **Returns:**
  List of call records

#### last_call(func_name)

Get last call for a specific function.

* **Parameters:**
  **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
* **Return type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`TaskCallRecord`](_autosummary/au.testing.html.md#au.testing.TaskCallRecord)]
* **Returns:**
  Last call record or None

#### record_call(func_name, args, kwargs)

Record a task call.

* **Parameters:**
  * **func_name** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Name of the function
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.testing.SyncTestBackend(middleware=None)

Bases: [`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)

Synchronous test backend that executes immediately.

This backend runs computations synchronously in the current process/thread,
making it ideal for testing without the complexity of actual async execution.

#### get_execution(key)

Get recorded execution for a key.

* **Parameters:**
  **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Computation key
* **Return type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)[[`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable), [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple), [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)]]
* **Returns:**
  Tuple of (function, args, kwargs) or None

#### launch(func, args, kwargs, key, store=None)

Execute function synchronously and store result immediately.

Runs the body every au worker runs, so it records results as they do:
`result.error` is the exception itself, and a `BaseException` is
recorded FAILED, then re-raised to the caller.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
  * **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Result key
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (falls back to the backend’s own store)
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### terminate(key)

No-op for synchronous backend (already completed).

* **Parameters:**
  **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Computation key
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### *class* au.testing.TaskCallRecord(func_name, args, kwargs, timestamp=time())

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Record of a task call for testing/mocking.

### *class* au.testing.TrackingTestBackend(middleware=None, `*`, tracker=None)

Bases: [`SyncTestBackend`](_autosummary/au.testing.html.md#au.testing.SyncTestBackend)

Test backend that tracks all executions.

Extends SyncTestBackend with detailed tracking for testing/debugging.

#### launch(func, args, kwargs, key, store=None)

Execute and track function call.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **args** ([`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)) – Positional arguments
  * **kwargs** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – Keyword arguments
  * **key** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Result key
  * **store** ([`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore) | [`None`](https://docs.python.org/3/builtins/constants.html#None)) – Store for results (falls back to the backend’s own store)
* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### au.testing.create_test_backend(\*\*kwargs)

Create a test backend with optional configuration.

* **Parameters:**
  **\*\*kwargs** – Configuration options (currently accepts ‘middleware’)
* **Return type:**
  [`SyncTestBackend`](_autosummary/au.testing.html.md#au.testing.SyncTestBackend)
* **Returns:**
  SyncTestBackend instance

### au.testing.create_test_store(\*\*kwargs)

Create a test store with optional configuration.

* **Parameters:**
  **\*\*kwargs** – Configuration options (accepts ‘ttl_seconds’)
* **Return type:**
  [`InMemoryStore`](_autosummary/au.testing.html.md#au.testing.InMemoryStore)
* **Returns:**
  InMemoryStore instance

### au.testing.mock_async(backend=None, `*`, store=None)

Run every task launched inside the block on a synchronous test backend.

It becomes the default backend of [`au.async_compute()`](_autosummary/au.html.md#au.async_compute) and of the
simple API (`au.submit_task`, …), and wins over a
`set_default_backend` made inside the block, which is undone on exit.
The default mock runs the middleware each surface was given (the simple
API’s comes from the settings); a `backend` you pass runs as you built
it, and the decorator’s middleware is then dropped, with a warning. The simple API’s results go to
`store` (a fresh InMemoryStore by default), which is restored on exit:
read them inside the block, or pass a store you keep.

Usage:

```default
with mock_async() as mock:
    @async_compute
    def my_func(n: int) -> int:
        return n * 2

    handle = my_func(5)
    assert mock.task_count == 1
    assert handle.get_result() == 10
```

* **Parameters:**
  * **backend** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationBackend`](_autosummary/au.base.html.md#au.base.ComputationBackend)]) – Optional custom backend (defaults to TrackingTestBackend)
  * **store** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`ComputationStore`](_autosummary/au.base.html.md#au.base.ComputationStore)]) – The simple API’s store inside the block (default: in memory)
* **Yields:**
  MockTaskTracker instance


# _autosummary/au.workflow.html.md

# au.workflow

Workflow and task dependency management for AU.

Provides DAG-based task orchestration with dependency tracking.

### Functions

| [`depends_on`](_autosummary/au.workflow.html.md#au.workflow.depends_on)(\*dependency_funcs)   | Decorator to specify task dependencies.   |
|-----------------------------------------------------------------------------------|-------------------------------------------|

### Classes

| [`TaskGraph`](_autosummary/au.workflow.html.md#au.workflow.TaskGraph)([backend, store])             | Directed Acyclic Graph (DAG) for task execution.   |
|------------------------------------------------------------------------------------------|----------------------------------------------------|
| [`TaskState`](_autosummary/au.workflow.html.md#au.workflow.TaskState)(\*values)                     | State of a task in a workflow.                     |
| [`WorkflowBuilder`](_autosummary/au.workflow.html.md#au.workflow.WorkflowBuilder)([backend, store])       | Fluent interface for building workflows.           |
| [`WorkflowTask`](_autosummary/au.workflow.html.md#au.workflow.WorkflowTask)(func[, args, kwargs, ...]) | A task in a workflow with dependencies.            |

### *class* au.workflow.TaskGraph(backend=None, store=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Directed Acyclic Graph (DAG) for task execution.

Manages task dependencies and orchestrates execution.

#### add_task(func, \*args, depends_on=None, task_id=None, \*\*kwargs)

Add a task to the graph.

* **Parameters:**
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **depends_on** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – Optional list of task IDs this depends on
  * **task_id** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Optional custom task ID
  * **\*\*kwargs** – Keyword arguments
* **Return type:**
  [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)
* **Returns:**
  Task ID

Example::
: graph = TaskGraph()
  t1 = graph.add_task(step1, 5)
  t2 = graph.add_task(step2, 10)
  t3 = graph.add_task(step3, depends_on=[t1, t2])

#### execute(timeout=None)

Execute all tasks in dependency order.

* **Parameters:**
  **timeout** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`float`](https://docs.python.org/3/builtins/functions.html#float)]) – Optional overall timeout in seconds
* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)]
* **Returns:**
  Dictionary mapping task IDs to results
* **Raises:**
  * [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – If circular dependencies detected
  * [**TimeoutError**](https://docs.python.org/3/builtins/exceptions.html#TimeoutError) – If overall timeout exceeded

Example::
: graph = TaskGraph()
  t1 = graph.add_task(step1, 5)
  t2 = graph.add_task(step2, depends_on=[t1])
  results = graph.execute()
  print(results[t2])

#### get_task(task_id)

Get a task by ID.

* **Parameters:**
  **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
* **Return type:**
  [`WorkflowTask`](_autosummary/au.workflow.html.md#au.workflow.WorkflowTask)
* **Returns:**
  WorkflowTask instance
* **Raises:**
  [**KeyError**](https://docs.python.org/3/builtins/exceptions.html#KeyError) – If task ID not found

#### get_task_result(task_id)

Get result for a task.

* **Parameters:**
  **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)
* **Returns:**
  Task result
* **Raises:**
  [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – If task not completed or failed

### *class* au.workflow.TaskState(\*values)

Bases: [`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`Enum`](https://docs.python.org/3/library/enum.html#enum.Enum)

State of a task in a workflow.

### *class* au.workflow.WorkflowBuilder(backend=None, store=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Fluent interface for building workflows.

Example::
: workflow = (WorkflowBuilder()
  : .add_task(‘step1’, process_data, data)
    .add_task(‘step2’, transform, depends_on=[‘step1’])
    .add_task(‘step3’, aggregate, depends_on=[‘step2’])
    .build())
  <br/>
  results = workflow.execute()

#### add_task(task_id, func, \*args, depends_on=None, \*\*kwargs)

Add a task to the workflow.

* **Parameters:**
  * **task_id** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – Task ID
  * **func** ([`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)) – Function to execute
  * **\*args** – Positional arguments
  * **depends_on** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – Optional dependencies
  * **\*\*kwargs** – Keyword arguments
* **Return type:**
  [`WorkflowBuilder`](_autosummary/au.workflow.html.md#au.workflow.WorkflowBuilder)
* **Returns:**
  Self for chaining

#### build()

Build and return the task graph.

* **Return type:**
  [`TaskGraph`](_autosummary/au.workflow.html.md#au.workflow.TaskGraph)
* **Returns:**
  TaskGraph instance

### *class* au.workflow.WorkflowTask(func, args=tuple(), kwargs=dict(), depends_on=list(), task_id=None, state=TaskState.PENDING, result=None, error=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

A task in a workflow with dependencies.

#### func

Function to execute

* **Type:**
  [`Callable`](https://docs.python.org/3/library/typing.html#typing.Callable)

#### args

Positional arguments

* **Type:**
  [`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)

#### kwargs

Keyword arguments

* **Type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)

#### depends_on

List of task IDs this task depends on

* **Type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### task_id

Unique task ID

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### state

Current state

* **Type:**
  [`TaskState`](_autosummary/au.workflow.html.md#au.workflow.TaskState)

#### result

Result value (when completed)

* **Type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)

#### error

Error message (when failed)

* **Type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

#### is_ready_to_run(completed_tasks)

Check if all dependencies are completed.

* **Parameters:**
  **completed_tasks** ([`set`](https://docs.python.org/3/builtins/stdtypes.html#set)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – Set of completed task IDs
* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)
* **Returns:**
  True if ready to run

### au.workflow.depends_on(\*dependency_funcs)

Decorator to specify task dependencies.

Usage:

```default
@async_compute
def step1(n): return n * 2

@async_compute
def step2(n): return n + 10

@async_compute
@depends_on(step1, step2)
def step3(result1, result2):
    return result1 + result2
```

#### NOTE
This is a simplified version. Full implementation would
require integration with the async_compute decorator.

* **Parameters:**
  **\*dependency_funcs** – Functions this task depends on
* **Returns:**
  Decorator function


# about-this-build.html.md

# About this build

This documentation was built on **2026-12-24 08:53 UTC** from commit 0ac5e64 on branch master, for **au 0.1.28** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 0ac5e6409f45271f47c109764e0ab6682094b89f |
| Branch              | master                                   |
| Tags at this commit | 0.1.28                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51549565739                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 8c599e233764a5b23e6aab326069701260c54ac7 (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.32  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                             |
|---------------|-----------------------------|
| theme         | auto (Sphinx theme shibuya) |
| accent        | #92323d                     |
| api_generator | autosummary                 |
| ignore        | tests/, scrap/, examples/   |
| agent_outputs | true                        |
| aggregates    | md                          |
| ai_artifacts  | true                        |

## Package on PyPI

Latest release: 0.1.28, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout 0ac5e6409f45271f47c109764e0ab6682094b89f
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).


