"""Index and query managed tables through their catalog snapshot."""

from collections.abc import Iterator
from pathlib import Path
from shutil import copytree
from types import SimpleNamespace
from typing import Any

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
from lance.dataset import IndexConfig
from lance.namespace import DescribeTableRequest, ListTableVersionsRequest, RestAdapter
from lance_ray import index, utils
from lance_ray.utils import get_or_create_namespace


def _rows(ids: list[int]) -> pa.Table:
    return pa.table(
        {
            "id": ids,
            "vec": pa.array([[i, 0] for i in ids], type=pa.list_(pa.float32(), 2)),
        }
    )


@pytest.fixture
def managed(tmp_path: Path) -> Iterator[Any]:
    with RestAdapter(
        "dir", {"root": str(tmp_path), "table_version_tracking_enabled": "true"}, port=0
    ) as server:
        props = {
            "uri": f"http://127.0.0.1:{server.port}",
            "ops_metrics_enabled": "true",
        }
        args = dict(
            namespace_impl="rest", namespace_properties=props, table_id=["table"]
        )
        client: Any = get_or_create_namespace("rest", props)
        ds = lance.write_dataset(
            _rows(list(range(32))),
            namespace_client=client,
            table_id=["table"],
            max_rows_per_file=8,
        )
        assert client.describe_table(
            DescribeTableRequest(id=["table"])
        ).managed_versioning
        yield args, client, ds


@pytest.mark.parametrize("kind", ["scalar", "vector"])
def test_publish_named_index(managed: Any, kind: str) -> None:
    args, client, original = managed
    if kind == "scalar":
        updated = lr.create_scalar_index(
            column="id", index_type="BTREE", num_workers=2, **args
        )
    else:
        updated = lr.create_index(
            column="vec",
            index_type="IVF_FLAT",
            num_partitions=2,
            sample_rate=2,
            max_iters=3,
            num_workers=2,
            training_ray_remote_args={"num_cpus": 1},
            **args,
        )
    assert client.retrieve_ops_metrics()["create_table_version"] == 2
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["table"],
    )
    assert reader.version == updated.version == 2
    assert original.version == 1
    name = "id_idx" if kind == "scalar" else "vec_idx"
    assert reader.stats.index_stats(name)["num_indexed_rows"] == 32
    if kind == "scalar":
        assert reader.to_table(filter="id = 12")["id"].to_pylist() == [12]
    else:
        assert reader.to_table(
            nearest={"column": "vec", "q": [12, 0], "k": 1}, fast_search=True
        )["id"].to_pylist() == [12]


def test_optimize_managed_index(managed: Any) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE")
    ds = lance.write_dataset(
        _rows([32, 33]), mode="append", namespace_client=client, table_id=["table"]
    )
    assert ds.stats.index_stats("id_idx")["num_unindexed_rows"] == 2
    lr.optimize_indices(indices=["id_idx"], **args)
    assert client.retrieve_ops_metrics()["create_table_version"] == 4
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["table"],
    )
    assert reader.stats.index_stats("id_idx")["num_unindexed_rows"] == 0


def test_named_search_uses_published_manifest(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, ds = managed
    registered = client.list_table_versions(ListTableVersionsRequest(id=["table"]))
    # The catalog continues to advertise v1 after an independent storage append.
    published = SimpleNamespace(
        namespace_id=client.namespace_id,
        describe_table=client.describe_table,
        list_table_versions=lambda request: registered,
        describe_table_version=client.describe_table_version,
    )
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: published)
    lance.write_dataset(_rows([42]), ds.uri, mode="append")
    search: dict[str, Any] = dict(
        nearest={"column": "vec", "q": [42, 0], "k": 1}, columns=["id"], num_workers=2
    )
    result = lr.vector_search(**args, **search)
    assert isinstance(result, pa.Table)
    assert result["id"].to_pylist() == [31]
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


def test_named_search_reuses_worker_after_table_replacement(
    managed: Any, tmp_path: Path
) -> None:
    args, client, ds = managed
    named = dict(namespace_client=client, table_id=args["table_id"])
    replacement = lance.write_dataset(
        _rows([100]), namespace_client=client, table_id=["replacement"]
    )
    assert ds.version == replacement.version == 1

    def check_nearest(expected: int) -> None:
        table = lr.vector_search(
            nearest={"column": "vec", "q": [100, 0], "k": 1},
            columns=["id"],
            num_workers=1,
            **args,
        )
        assert isinstance(table, pa.Table)
        assert table["id"].to_pylist() == [expected]

    lr.init_global_pool(processes=1)
    try:
        check_nearest(31)
        # Replace the v1 manifest at the same catalog location. Keep old data
        # files so a worker returning the prior cached dataset still gets rows.
        copytree(
            tmp_path / "replacement.lance", tmp_path / "table.lance", dirs_exist_ok=True
        )
        assert lance.dataset(**named).head(1)["id"].to_pylist() == [100]
        check_nearest(100)
    finally:
        lr.clear_global_pool(close=True)


def test_index_workers_use_planned_manifest(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, _, ds = managed
    dispatch = index._map_async_with_pool

    class SegmentsBuilt(Exception):
        pass

    def overwrite_before_dispatch(**kwargs: Any) -> Any:
        lance.write_dataset(_rows([42]), ds.uri, mode="overwrite")
        results = dispatch(**kwargs)
        assert all(result["status"] == "success" for result in results), results
        # Stop before publication: the independent overwrite is not part of the build.
        raise SegmentsBuilt

    monkeypatch.setattr(index, "_map_async_with_pool", overwrite_before_dispatch)
    with pytest.raises(SegmentsBuilt):
        lr.create_scalar_index(column="id", index_type="BTREE", num_workers=2, **args)


def test_failed_scalar_replacement_keeps_managed_index(managed: Any) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE", name="keep")
    with pytest.raises(ValueError, match="requires a native segment index type"):
        lr.create_scalar_index(
            column="id",
            index_type=IndexConfig("unknown", {}),
            name="keep",
            replace=True,
            **args,
        )
    assert client.retrieve_ops_metrics()["create_table_version"] == 2
    reader = lance.dataset(namespace_client=client, table_id=["table"])
    assert reader.version == 2
    assert reader.stats.index_stats("keep")["num_indexed_rows"] == 32


def test_named_type_replacement_during_append(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE", name="keep")
    dispatch = index._map_async_with_pool

    def append_after_build(**kwargs: Any) -> Any:
        results = dispatch(**kwargs)
        lance.write_dataset(
            _rows([32]), mode="append", namespace_client=client, table_id=["table"]
        )
        return results

    monkeypatch.setattr(index, "_map_async_with_pool", append_after_build)
    with pytest.raises(ValueError, match="partial fragment coverage"):
        lr.create_scalar_index(
            column="id", index_type="BITMAP", name="keep", num_workers=2, **args
        )
    reader = lance.dataset(namespace_client=client, table_id=["table"])
    assert reader.version == 3
    assert reader.stats.index_stats("keep")["index_type"] == "BTree"
