# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Optional

import ray
from ray.exceptions import ActorDiedError, GetTimeoutError
from ray.util.multiprocessing import Pool

logger = logging.getLogger(__name__)

_GLOBAL_POOL: Any | None = None
_GLOBAL_POOL_PROCESSES: int | None = None
_GLOBAL_POOL_OWNED = False
_GLOBAL_POOL_LOCK = threading.RLock()
_POOL_STARTUP_TIMEOUT_SECONDS = 120


class _RayPool(Pool):
    def _init_ray(
        self,
        processes: int | None = None,
        ray_address: str | None = None,
    ) -> int:
        """Initialize Ray without rejecting requests against a capacity snapshot.

        Ray's Pool constructor rejects requests larger than the current cluster
        CPU count. Serverless clusters can have no schedulable workers until an
        actor request reaches Ray's autoscaler, so all resource admission must
        remain inside Ray.
        """
        if processes is None or processes <= 0:
            raise ValueError("Processes in the pool must be >0.")
        if not ray.is_initialized():
            if ray_address is not None:
                ray.init(address=ray_address, ignore_reinit_error=True)
            else:
                ray.init(ignore_reinit_error=True)
        return processes

    def _start_actor_pool(self, processes: int) -> None:
        # Ray's Pool waits for every actor to ping before it accepts any work.
        # Resource snapshots cannot guarantee admission (e.g. node affinity).
        self._pool_actor = None
        self._actor_pool = []
        try:
            for _ in range(processes):
                entry = self._new_actor_entry()  # type: ignore[no-untyped-call]
                self._actor_pool.append(entry)
            ready = [actor.ping.remote() for actor, _ in self._actor_pool]
            ray.get(ready, timeout=_POOL_STARTUP_TIMEOUT_SECONDS)
        except BaseException as exc:
            for actor, _ in self._actor_pool:
                try:
                    ray.kill(actor, no_restart=True)
                except Exception:
                    logger.exception(
                        "Failed to release a Ray Pool actor during startup"
                    )
            if isinstance(exc, GetTimeoutError):
                raise TimeoutError(
                    f"Ray could not start {processes} pool workers within "
                    f"{_POOL_STARTUP_TIMEOUT_SECONDS}s. Check worker resources "
                    "and placement constraints."
                ) from exc
            raise


def _create_pool(
    processes: int, ray_remote_args: Optional[dict[str, Any]]
) -> tuple[Pool, int]:
    if processes <= 0:
        raise ValueError(f"processes must be positive, got {processes}")
    if not ray.is_initialized():
        # Let Ray discover the cluster or local machine independently of the
        # current plan. A later call can then use more workers in this runtime.
        ray.init(ignore_reinit_error=True)

    # Ray owns resource admission. On autoscaling clusters, actors may be queued
    # before new nodes exist, so a driver-side capacity snapshot must not reduce
    # the requested Pool size or reject the request.
    return (
        _RayPool(processes=processes, ray_remote_args=ray_remote_args),
        processes,
    )


def _read_pool_processes(pool: Any) -> int | None:
    for attr in ("processes", "_processes", "_num_processes", "_actor_pool"):
        value = getattr(pool, attr, None)
        if isinstance(value, int):
            return value
        if attr == "_actor_pool" and isinstance(value, list | tuple):
            return len(value)
    return None


def _warn_if_process_count_differs(requested_processes: int) -> None:
    if _GLOBAL_POOL_PROCESSES is None:
        return
    if requested_processes == _GLOBAL_POOL_PROCESSES:
        return

    logger.warning(
        "Reusing global Ray Pool with %d processes; requested %d workers will be "
        "ignored while the global Pool is active.",
        _GLOBAL_POOL_PROCESSES,
        requested_processes,
    )


def set_global_pool(pool: Any | None) -> None:
    """Set or clear the process-wide Pool without taking over its lifecycle.

    A Pool created by :func:`init_global_pool` must be cleared before it can
    be replaced, so its owner cannot be silently lost.
    """
    global _GLOBAL_POOL, _GLOBAL_POOL_PROCESSES, _GLOBAL_POOL_OWNED
    with _GLOBAL_POOL_LOCK:
        if pool is not None and _GLOBAL_POOL_OWNED and _GLOBAL_POOL is not pool:
            raise RuntimeError(
                "clear the Lance-Ray-owned global Pool before registering a "
                "replacement, for example with clear_global_pool(close=True)"
            )
        _GLOBAL_POOL = pool
        _GLOBAL_POOL_OWNED = False
        _GLOBAL_POOL_PROCESSES = (
            _read_pool_processes(pool) if pool is not None else None
        )


def get_global_pool() -> Any | None:
    """Return the currently configured global Ray Pool, if any."""
    with _GLOBAL_POOL_LOCK:
        return _GLOBAL_POOL


def init_global_pool(
    processes: int,
    ray_remote_args: Optional[dict[str, Any]] = None,
) -> Any:
    """Return the shared Ray Pool, creating up to ``processes`` workers if needed."""
    if processes <= 0:
        raise ValueError(f"processes must be positive, got {processes}")

    global _GLOBAL_POOL, _GLOBAL_POOL_PROCESSES, _GLOBAL_POOL_OWNED
    with _GLOBAL_POOL_LOCK:
        if _GLOBAL_POOL is not None:
            _warn_if_process_count_differs(processes)
            return _GLOBAL_POOL

        _GLOBAL_POOL, _GLOBAL_POOL_PROCESSES = _create_pool(processes, ray_remote_args)
        _GLOBAL_POOL_OWNED = True
        return _GLOBAL_POOL


def clear_global_pool(*, close: bool = False, join: bool = True) -> None:
    """Clear the global Pool reference, optionally closing and joining it."""
    with _GLOBAL_POOL_LOCK:
        pool = _GLOBAL_POOL
        set_global_pool(None)

    if close and pool is not None:
        pool.close()
        if join:
            pool.join()


def _handle_dead_pool_worker(pool: Any) -> None:
    with _GLOBAL_POOL_LOCK:
        if _GLOBAL_POOL is None or _GLOBAL_POOL is not pool:
            return
        if not _GLOBAL_POOL_OWNED:
            logger.warning(
                "A worker in the externally managed Ray Pool died. Register a "
                "replacement with set_global_pool() or clear the pool before retrying."
            )
            return
        set_global_pool(None)

    logger.warning("A worker in the shared Ray Pool died. The pool was unregistered.")
    try:
        pool.close()
        pool.join()
    except Exception:
        # Preserve the actor failure that prevented the operation from completing.
        logger.exception("Failed to close the shared Ray Pool after worker death")


@contextmanager
def get_or_create_pool(
    *,
    processes: int,
    ray_remote_args: Optional[dict[str, Any]],
) -> Iterator[Any]:
    """Yield the global Pool if present, otherwise a local close-and-join Pool."""
    with _GLOBAL_POOL_LOCK:
        pool = _GLOBAL_POOL
        if pool is not None:
            _warn_if_process_count_differs(processes)

    if pool is not None:
        try:
            yield pool
        except ActorDiedError:
            _handle_dead_pool_worker(pool)
            raise
        return

    local_pool, _ = _create_pool(processes, ray_remote_args)
    try:
        yield local_pool
    finally:
        local_pool.close()
        local_pool.join()
