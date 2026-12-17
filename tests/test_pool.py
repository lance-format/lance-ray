import logging
import os
from typing import Any, Optional
from unittest.mock import Mock

import pytest
import ray
from lance_ray import pool as pool_mod


@pytest.fixture
def single_ray_node(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ray, "is_initialized", lambda: True)


@pytest.mark.usefixtures("single_ray_node")
def test_init_global_pool_reuses_existing_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str | tuple[str, int, Optional[dict[str, Any]]]] = []

    class FakePool:
        def __init__(
            self, processes: int, ray_remote_args: Optional[dict[str, Any]]
        ) -> None:
            events.append(("init", processes, ray_remote_args))

        def close(self) -> None:
            events.append("close")

        def join(self) -> None:
            events.append("join")

    pool_mod.clear_global_pool()
    monkeypatch.setattr(pool_mod, "_RayPool", FakePool)

    first_pool = pool_mod.init_global_pool(
        processes=3,
        ray_remote_args={"num_cpus": 2},
    )
    second_pool = pool_mod.init_global_pool(
        processes=5,
        ray_remote_args={"num_cpus": 4},
    )

    assert first_pool is second_pool
    assert events == [("init", 3, {"num_cpus": 2})]

    pool_mod.clear_global_pool(close=True)
    assert events == [
        ("init", 3, {"num_cpus": 2}),
        "close",
        "join",
    ]


@pytest.mark.usefixtures("single_ray_node")
def test_init_global_pool_warns_when_existing_pool_size_differs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    events: list[tuple[str, int, Optional[dict[str, Any]]]] = []

    class FakePool:
        def __init__(
            self, processes: int, ray_remote_args: Optional[dict[str, Any]] = None
        ) -> None:
            events.append(("init", processes, ray_remote_args))

    pool_mod.clear_global_pool()
    monkeypatch.setattr(pool_mod, "_RayPool", FakePool)

    first_pool = pool_mod.init_global_pool(processes=4)
    with caplog.at_level(logging.WARNING, logger="lance_ray.pool"):
        second_pool = pool_mod.init_global_pool(processes=16)

    assert first_pool is second_pool
    assert "requested 16 workers will be ignored" in caplog.text

    pool_mod.clear_global_pool()


def test_get_or_create_pool_warns_when_global_pool_size_differs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class FakePool:
        processes = 4

    pool_mod.set_global_pool(FakePool())
    try:
        with (
            caplog.at_level(logging.WARNING, logger="lance_ray.pool"),
            pool_mod.get_or_create_pool(
                processes=16, ray_remote_args={"num_gpus": 16}
            ) as pool,
        ):
            assert pool is pool_mod.get_global_pool()
    finally:
        pool_mod.clear_global_pool()

    assert "global Ray Pool with 4 processes" in caplog.text
    assert "requested 16 workers will be ignored" in caplog.text


def test_set_global_pool_can_clear_without_closing() -> None:
    events: list[str] = []

    class FakePool:
        def close(self) -> None:
            events.append("close")

        def join(self) -> None:
            events.append("join")

    pool = FakePool()
    pool_mod.set_global_pool(pool)
    assert pool_mod.get_global_pool() is pool

    pool_mod.set_global_pool(None)

    assert pool_mod.get_global_pool() is None
    assert events == []


def test_set_global_pool_rejects_replacing_owned_pool() -> None:
    old_pool = Mock()
    replacement = Mock()
    pool_mod._GLOBAL_POOL = old_pool
    pool_mod._GLOBAL_POOL_OWNED = True
    pool_mod._GLOBAL_POOL_PROCESSES = 2
    try:
        with pytest.raises(RuntimeError, match="clear_global_pool"):
            pool_mod.set_global_pool(replacement)
        assert pool_mod.get_global_pool() is old_pool
        old_pool.close.assert_not_called()
    finally:
        pool_mod.clear_global_pool()


def test_set_global_pool_does_not_close_external_pool() -> None:
    events: list[str] = []

    class FakePool:
        def close(self) -> None:
            events.append("close")

        def join(self) -> None:
            events.append("join")

    external = FakePool()
    pool_mod.set_global_pool(external)
    pool_mod.set_global_pool(FakePool())
    pool_mod.clear_global_pool()

    assert events == []


def test_reads_real_ray_pool_actor_count() -> None:
    pool = Mock(spec=[])
    pool._actor_pool = [Mock(), Mock(), Mock()]

    assert pool_mod._read_pool_processes(pool) == 3


@pytest.mark.usefixtures("single_ray_node")
def test_first_small_pool_does_not_limit_the_local_ray_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    init = Mock()
    create_pool = Mock()
    monkeypatch.setattr(ray, "is_initialized", lambda: init.called)
    monkeypatch.setattr(ray, "init", init)
    monkeypatch.setattr(pool_mod, "_RayPool", create_pool)

    # A one-task plan can be followed by a wider plan in the same driver.
    for processes in (1, 2):
        with pool_mod.get_or_create_pool(processes=processes, ray_remote_args=None):
            pass

    init.assert_called_once()
    assert "num_cpus" not in init.call_args.kwargs
    assert [call.kwargs["processes"] for call in create_pool.call_args_list] == [1, 2]


def test_pool_defers_resource_admission_to_ray(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Serverless clusters may have no schedulable resources until Ray's
    # autoscaler receives this actor request.
    nodes = Mock(return_value=[])
    available_resources = Mock(return_value={"CPU": 0})
    monkeypatch.setattr(ray, "nodes", nodes)
    monkeypatch.setattr(ray, "available_resources", available_resources)
    create_pool = Mock()
    monkeypatch.setattr(pool_mod, "_RayPool", create_pool)

    with pool_mod.get_or_create_pool(
        processes=2,
        ray_remote_args={"num_cpus": 2, "num_gpus": 1},
    ):
        pass

    create_pool.assert_called_once_with(
        processes=2,
        ray_remote_args={"num_cpus": 2, "num_gpus": 1},
    )
    nodes.assert_not_called()
    available_resources.assert_not_called()


def test_real_ray_pool_initialization_defers_capacity_to_autoscaler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ray, "is_initialized", lambda: True)
    cluster_resources = Mock(return_value={"CPU": 0})
    monkeypatch.setattr(
        ray._private.state,
        "cluster_resources",
        cluster_resources,
    )
    start_actor_pool = Mock()
    monkeypatch.setattr(pool_mod._RayPool, "_start_actor_pool", start_actor_pool)

    pool_mod._RayPool(processes=2, ray_remote_args={"num_cpus": 2})

    start_actor_pool.assert_called_once_with(2)
    cluster_resources.assert_not_called()


def test_real_ray_pool_runs_tasks_in_worker_processes() -> None:
    def square_on_worker(value: int) -> tuple[int, int]:
        return value * value, os.getpid()

    with pool_mod.get_or_create_pool(
        processes=2, ray_remote_args={"num_cpus": 1}
    ) as pool:
        results = pool.map(square_on_worker, [2, 3], chunksize=1)

    assert [value for value, _ in results] == [4, 9]
    worker_pids = {pid for _, pid in results}
    assert worker_pids
    assert all(pid != os.getpid() for pid in worker_pids)


def test_pool_cleans_up_pending_and_ready_actors_on_startup_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actors = [Mock(), Mock()]
    new_actor = Mock(side_effect=[(actor, 0) for actor in actors])
    get = Mock(side_effect=ray.exceptions.GetTimeoutError("pending actor"))
    kill = Mock()
    monkeypatch.setattr(pool_mod._RayPool, "_new_actor_entry", new_actor)
    monkeypatch.setattr(ray, "get", get)
    monkeypatch.setattr(ray, "kill", kill)

    pool = object.__new__(pool_mod._RayPool)
    with pytest.raises(TimeoutError):
        pool._start_actor_pool(len(actors))

    assert get.call_args.args[0] == [actor.ping.remote.return_value for actor in actors]
    assert get.call_args.kwargs["timeout"] > 0
    assert {call.args[0] for call in kill.call_args_list} == set(actors)
    assert all(call.kwargs["no_restart"] is True for call in kill.call_args_list)
