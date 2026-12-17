from pathlib import Path
from unittest.mock import Mock

import lance
import lance_ray as lr
import pyarrow as pa
import pytest
import ray
from lance_ray.pool import get_or_create_pool
from ray.exceptions import ActorDiedError, ActorUnavailableError


def test_optimize_recovers_after_shared_pool_worker_dies(tmp_path: Path) -> None:
    uri = str(tmp_path / "recovery.lance")
    dataset = lance.write_dataset(pa.table({"x": range(10), "y": range(10)}), uri)
    dataset.create_scalar_index("x", "BTREE", name="x_idx")
    dataset.create_scalar_index("y", "BITMAP", name="y_idx")
    dataset = lance.write_dataset(
        pa.table({"x": range(10, 20), "y": range(10, 20)}), uri, mode="append"
    )
    names = ["x_idx", "y_idx"]
    pool = lr.init_global_pool(2, ray_remote_args={"num_cpus": 1})
    try:
        with pytest.raises(ActorDiedError):
            pool.apply(ray.actor.exit_actor)
        with pytest.raises(ActorDiedError):
            lr.optimize_indices(uri, indices=names, num_workers=2)
        assert lr.get_global_pool() is None
        reopened = lance.dataset(uri)
        assert reopened.version == dataset.version
        for name in names:
            assert reopened.stats.index_stats(name)["num_unindexed_rows"] == 10

        retried = lr.optimize_indices(uri, indices=names, num_workers=2)
        assert retried.version == dataset.version + 1
        for name in names:
            assert retried.stats.index_stats(name)["num_unindexed_rows"] == 0
    finally:
        lr.clear_global_pool(close=True)


def test_external_pool_reports_worker_death_to_its_owner(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pool = Mock()
    lr.set_global_pool(pool)
    try:
        failure = ActorDiedError()
        with (
            pytest.raises(ActorDiedError) as raised,
            get_or_create_pool(processes=2, ray_remote_args=None),
        ):
            raise failure
        assert raised.value is failure
        assert "set_global_pool()" in caplog.text
        assert lr.get_global_pool() is pool
        pool.close.assert_not_called()
        pool.terminate.assert_not_called()
    finally:
        lr.clear_global_pool()


def test_restarting_worker_keeps_shared_pool() -> None:
    pool = lr.init_global_pool(1)
    try:
        with (
            pytest.raises(ActorUnavailableError),
            get_or_create_pool(processes=1, ray_remote_args=None),
        ):
            raise ActorUnavailableError("temporarily unavailable", None)
        assert lr.get_global_pool() is pool
    finally:
        lr.clear_global_pool(close=True)


def test_worker_death_does_not_unregister_replacement_pool() -> None:
    old_pool = lr.init_global_pool(1)
    replacement = Mock()
    try:
        with (
            pytest.raises(ActorDiedError),
            get_or_create_pool(processes=1, ray_remote_args=None),
        ):
            lr.clear_global_pool(close=False)
            lr.set_global_pool(replacement)
            raise ActorDiedError()
        assert lr.get_global_pool() is replacement
        replacement.close.assert_not_called()
    finally:
        lr.clear_global_pool()
        old_pool.close()
        old_pool.join()


def test_local_pool_death_cleanup_completes(tmp_path: Path) -> None:
    uri = str(tmp_path / "local-recovery.lance")
    dataset = lance.write_dataset(pa.table({"id": range(8)}), uri)
    dataset.create_scalar_index("id", "BTREE", name="id_idx")
    lance.write_dataset(pa.table({"id": range(8, 16)}), uri, mode="append")

    lr.clear_global_pool()
    with (
        pytest.raises(ActorDiedError),
        get_or_create_pool(processes=2, ray_remote_args={"num_cpus": 1}) as local_pool,
    ):
        local_pool.apply(ray.actor.exit_actor)
    assert lr.get_global_pool() is None
