"""Helpers loaded by Ray workers in tests.

Kept as a top-level module (not inside ``conftest.py``) so it is importable
inside Ray worker processes via ``runtime_env.worker_process_setup_hook``.
"""

from __future__ import annotations

import inspect
import json
import os
import threading
import time
from collections.abc import Callable
from typing import Any, Optional

from lance_namespace import (
    DescribeTableRequest,
    DescribeTableResponse,
    LanceNamespace,
)


class RelativeLocationNamespace(LanceNamespace):
    """A catalog that resolves a table relative to the driver's working directory."""

    def namespace_id(self) -> str:
        return "relative-location"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        return DescribeTableResponse(location="relative.lance")


class ProcessRecordingNamespace(LanceNamespace):
    """A namespace reconstructed from properties that records each process."""

    def __init__(self, dataset_uri: str, marker_dir: str) -> None:
        self.dataset_uri = dataset_uri
        self.marker_dir = marker_dir
        marker = os.path.join(
            self.marker_dir, f"{os.getpid()}.{time.time_ns()}.namespace-init"
        )
        with open(marker, "w"):
            pass

    def namespace_id(self) -> str:
        return "process-recording"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        return DescribeTableResponse(location=self.dataset_uri)


_DRIVER_CREDENTIAL_SENTINEL = "namespace-driver-credential-must-stay-out-of-ray"
_WORKER_CREDENTIAL_SENTINEL = "namespace-worker-vended-credential"
_active_worker_open_marker_dir: Optional[str] = None
_worker_open_recorder_installed = False


class CredentialVendingProcessRecordingNamespace(LanceNamespace):
    """Record namespace calls and vendor credentials only inside Ray workers."""

    def __init__(self, dataset_uri: str, marker_dir: str) -> None:
        self.dataset_uri = dataset_uri
        self.marker_dir = marker_dir

    def namespace_id(self) -> str:
        return "credential-vending-process-recording"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        if not request.vend_credentials:
            return DescribeTableResponse(
                location=self.dataset_uri,
                storage_options={
                    "AWS_ACCESS_KEY_ID": _DRIVER_CREDENTIAL_SENTINEL,
                },
            )

        record = {
            "pid": os.getpid(),
            "table_id": request.id,
            "vend_credentials": request.vend_credentials,
        }
        marker = os.path.join(
            self.marker_dir,
            f"{os.getpid()}.{time.time_ns()}.namespace-call.json",
        )
        with open(marker, "w", encoding="utf-8") as handle:
            json.dump(record, handle)

        global _active_worker_open_marker_dir
        _active_worker_open_marker_dir = self.marker_dir
        self._install_open_recorder()
        return DescribeTableResponse(
            location=self.dataset_uri,
            storage_options={
                "AWS_ACCESS_KEY_ID": _WORKER_CREDENTIAL_SENTINEL,
                "shared": "worker-vended-value",
            },
        )

    @classmethod
    def _install_open_recorder(cls) -> None:
        _install_worker_open_recorder()


def _install_worker_open_recorder() -> None:
    """Record resolved dataset-open options inside a Ray worker."""
    global _worker_open_recorder_installed
    if _worker_open_recorder_installed:
        return

    from lance_ray import index as index_mod

    original_open = index_mod._open_optimize_dataset

    def recording_open(*args: Any, **kwargs: Any) -> Any:
        def argument(name: str, position: int) -> Any:
            if name in kwargs:
                return kwargs[name]
            return args[position] if len(args) > position else None

        storage_options = argument("storage_options", 2)
        namespace_impl = argument("namespace_impl", 3)
        namespace_properties = argument("namespace_properties", 4)
        marker_dir = _active_worker_open_marker_dir

        operation = "unknown"
        frame = inspect.currentframe()
        while frame is not None:
            if frame.f_code.co_name in {"build", "merge"}:
                operation = frame.f_code.co_name
                break
            frame = frame.f_back

        is_expected_namespace = (
            marker_dir is not None
            and isinstance(namespace_impl, str)
            and namespace_impl.rsplit(".", 1)[-1]
            == "CredentialVendingProcessRecordingNamespace"
            and isinstance(namespace_properties, dict)
            and namespace_properties.get("marker_dir") == marker_dir
        )
        if is_expected_namespace:
            # Type narrowing for the marker directory is lost across the
            # compound boolean above.
            assert marker_dir is not None
            record = {
                "event": "open",
                "operation": operation,
                "pid": os.getpid(),
                "storage_options": storage_options,
            }
            marker = os.path.join(
                marker_dir,
                f"{os.getpid()}.{time.time_ns()}.worker-open.json",
            )
            with open(marker, "w", encoding="utf-8") as handle:
                json.dump(record, handle)

        return original_open(*args, **kwargs)

    index_mod._open_optimize_dataset = recording_open
    _worker_open_recorder_installed = True


def patch_memory_profiler() -> None:
    """Make Ray Data's ``MemoryProfiler`` resilient to sandboxed PID namespaces.

    In some containerized environments ``psutil.Process(os.getpid())`` raises
    ``NoSuchProcess`` even though the worker is alive (different PID namespace
    visibility). Ray Data instantiates ``MemoryProfiler`` inside every map task
    unconditionally, so we make construction non-fatal here.
    """
    try:
        from ray.data._internal import util as ray_data_util
    except ImportError:
        return

    original_init = ray_data_util.MemoryProfiler.__init__

    def safe_init(self: Any, poll_interval_s: Optional[float]) -> None:
        self._poll_interval_s = poll_interval_s
        try:
            original_init(self, poll_interval_s)
        except Exception:
            self._process = None
            self._max_uss = None
            self._max_uss_lock = threading.Lock()
            self._uss_poll_thread = None
            self._stop_uss_poll_event = None

    # Monkey-patching methods is the point of this module, so the
    # ``method-assign`` guard does not apply here.
    ray_data_util.MemoryProfiler.__init__ = safe_init  # type: ignore[method-assign]
    if hasattr(ray_data_util.MemoryProfiler, "_can_estimate_uss"):

        def _cannot_estimate_uss(self: Any) -> bool:
            return False

        ray_data_util.MemoryProfiler._can_estimate_uss = _cannot_estimate_uss  # type: ignore[method-assign,assignment]


def patch_psutil_for_containers() -> None:
    """Patch Ray's psutil usage so it does not crash in containerised
    environments where PID namespace isolation makes
    ``psutil.Process().parents()`` raise ``NoSuchProcess``.

    Affected call-sites in Ray 2.48+:

    * ``ray._private.runtime_env.uv_runtime_env_hook._get_uv_run_cmdline``
      — called during ``ray.init()`` when ``RAY_ENABLE_UV_RUN_RUNTIME_ENV``
      is truthy.

    * ``ray._private.worker._maybe_modify_runtime_env``
      — same call-chain as above.
    """
    try:
        from ray._private.runtime_env import uv_runtime_env_hook
    except ImportError:
        return

    original_fn = uv_runtime_env_hook._get_uv_run_cmdline

    def _safe_get_uv_run_cmdline() -> Any:
        try:
            return original_fn()
        except Exception:
            return None

    uv_runtime_env_hook._get_uv_run_cmdline = _safe_get_uv_run_cmdline

    _patch_uv_runtime_env_for_tests()
    _patch_worker_log_offset()


def _patch_uv_runtime_env_for_tests() -> None:
    """Use Ray's normal worker environment for uv-managed test runs."""
    os.environ["RAY_ENABLE_UV_RUN_RUNTIME_ENV"] = "0"
    os.environ.pop("UV_PROJECT_ENVIRONMENT", None)
    os.environ.pop("VIRTUAL_ENV", None)


def _patch_worker_log_offset() -> None:
    """Make ``Worker.get_current_out_offset`` / ``get_current_err_offset``
    resilient to log-file rotation in long-running test sessions.

    In Ray 2.48+ these helpers call ``os.path.getsize()`` on the worker
    log file.  When Ray's log monitor rotates or removes the file between
    tasks, the call raises ``FileNotFoundError`` which then propagates as
    a ``RayTaskError`` and fails the test.  We wrap both methods to return
    a safe fallback (0) when the file is gone.
    """
    try:
        from ray._private.worker import Worker
    except ImportError:
        return

    _orig_out = Worker.get_current_out_offset
    _orig_err = Worker.get_current_err_offset

    def _safe_out_offset(self: Any) -> int:
        try:
            return _orig_out(self)
        except FileNotFoundError:
            return 0

    def _safe_err_offset(self: Any) -> int:
        try:
            return _orig_err(self)
        except FileNotFoundError:
            return 0

    Worker.get_current_out_offset = _safe_out_offset  # type: ignore[method-assign]
    Worker.get_current_err_offset = _safe_err_offset  # type: ignore[method-assign]


def setup_worker() -> None:
    """Entry-point for ``runtime_env.worker_process_setup_hook``.

    Applies all container-compatibility patches on each Ray worker process.
    """
    patch_memory_profiler()
    patch_psutil_for_containers()
    _install_worker_open_recorder()


# Handlers that the index pool tests run inside Ray workers. They live here,
# not in the test module, because workers already import this module (it is
# the worker_process_setup_hook) but cannot import a module that imports pytest.


def timed_sleep_handler(batch: list[int]) -> dict[str, Any]:
    """Sleep batch[0] / 100 seconds and report wall-clock start and end."""
    start = time.time()
    time.sleep(batch[0] / 100)
    return {"status": "success", "start": start, "end": time.time()}


def attempt_marker(marker_dir: str, fragment_ids: list[int]) -> int:
    """Record one handler attempt on disk and return the attempt number."""
    marker = os.path.join(
        marker_dir, f"{fragment_ids[0]}.{os.getpid()}.{time.time_ns()}"
    )
    open(marker, "w").close()
    return len(
        [f for f in os.listdir(marker_dir) if f.startswith(f"{fragment_ids[0]}.")]
    )


def die_once_handler(marker: str) -> Callable[[list[int]], dict[str, Any]]:
    """Batch [0] kills its worker process on the first attempt only."""

    def handler(fragment_ids: list[int]) -> dict[str, Any]:
        if fragment_ids == [0] and not os.path.exists(marker):
            open(marker, "w").close()
            os._exit(1)  # the worker process dies mid-batch
        return {"status": "success", "fragment_ids": fragment_ids}

    return handler
