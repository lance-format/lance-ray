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
        result = lr.vector_search(
            nearest={"column": "vec", "q": [12, 0], "k": 1},
            columns=["id"],
            fast_search=True,
            num_workers=2,
            **args,
        )
        assert isinstance(result, pa.Table)
        assert result["id"].to_pylist() == [12]
        assert client.retrieve_ops_metrics()["create_table_version"] == 2


def test_returned_index_handle_releases_build_snapshot(managed: Any) -> None:
    args, client, _ = managed
    updated = lr.create_scalar_index(
        column="id", index_type="BTREE", num_workers=1, **args
    )
    assert updated.version == 2
    client.batch_delete_table_versions(
        ln.BatchDeleteTableVersionsRequest.model_validate(
            {"id": ["table"], "ranges": [{"start_version": 1, "end_version": 2}]}
        )
    )
    assert [
        v.version
        for v in client.list_table_versions(
            ListTableVersionsRequest(id=["table"])
        ).versions
    ] == [2]
    updated.drop_index("id_idx")
    assert updated.version == 3
    assert not updated.list_indices()


@pytest.mark.parametrize("divergent", [False, True])
def test_named_index_checks_late_rebase_identity(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, divergent: bool
) -> None:
    args, client, ds = managed
    named: dict[str, Any] = dict(namespace_client=client, table_id=["table"])
    describe = client.describe_table_version
    commit = lance.LanceDataset.commit_existing_index_segments
    alternate = None

    def resolve(request: Any) -> Any:
        version = request["version"] if isinstance(request, dict) else request.version
        if alternate is not None and version == 2:
            return alternate
        return describe(request)

    def append_before_commit(*args: Any, **kwargs: Any) -> Any:
        nonlocal alternate
        lance.write_dataset(_rows([77]), mode="append", **named)
        if divergent:
            # The catalog and native history both have a v2, but only the
            # catalog's v2 contains row 77.
            alternate = describe(
                ln.DescribeTableVersionRequest(id=["table"], version=2)
            )
            root = tmp_path / "table.lance"
            name = Path(alternate.version.manifest_path).name
            (root / "catalog").mkdir()
            (root / "_versions" / name).rename(root / "catalog" / name)
            alternate.version.manifest_path = alternate.version.manifest_path.replace(
                "/_versions/", "/catalog/"
            )
            lance.write_dataset(_rows([42]), ds.uri, mode="append")
        return commit(*args, **kwargs)

    monkeypatch.setattr(client, "describe_table_version", resolve)
    monkeypatch.setattr(
        lance.LanceDataset, "commit_existing_index_segments", append_before_commit
    )
    if divergent:
        with pytest.raises(RuntimeError, match="unknown"):
            lr.create_scalar_index(
                column="id", index_type="BTREE", num_workers=1, **args
            )
        assert client.retrieve_ops_metrics()["create_table_version"] == 2
    else:
        lr.create_scalar_index(column="id", index_type="BTREE", num_workers=1, **args)
        assert lance.dataset(**named).to_table().sort_by("id")["id"].to_pylist() == [
            *range(32),
            77,
        ]


@pytest.mark.parametrize("redirect", [False, True])
def test_optimizer_checks_refreshed_base_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch, redirect: bool
) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE")
    ds.insert(_rows([32]))
    describe = client.describe_table
    optimizer = lance.LanceDataset.optimize
    route = {"base_1.oss_endpoint": "original"}

    def vend(request: Any) -> Any:
        response = describe(request)
        if isinstance(request, dict) and request.get("vend_credentials"):
            response.storage_options = {"token": "new"}
            if redirect:
                response.storage_options["base_1.oss_endpoint"] = "other"
        else:
            response.storage_options = {**route, "expires_at_millis": "1"}
        return response

    def optimize(dataset: lance.LanceDataset) -> Any:
        # Force the native provider callback even with a local object store.
        refreshed = dataset.latest_storage_options()
        assert refreshed is not None and refreshed["token"] == "new"
        return optimizer.__get__(dataset)

    monkeypatch.setattr(client, "describe_table", vend)
    monkeypatch.setattr(lance.LanceDataset, "optimize", property(optimize))
    if redirect:
        with pytest.raises(OSError, match="storage route"):
            lr.optimize_indices(indices=["id_idx"], **args)
        assert client.retrieve_ops_metrics()["create_table_version"] == 3
    else:
        updated = lr.optimize_indices(indices=["id_idx"], **args)
        assert updated.stats.index_stats("id_idx")["num_unindexed_rows"] == 0


@pytest.mark.parametrize("replace", [False, True])
def test_optimizer_checks_noop_result(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replace: bool
) -> None:
    args, client, _ = managed
    for name, values in [
        ("original", list(range(128))),
        ("replacement", list(reversed(range(128)))),
    ]:
        ds = lance.write_dataset(
            _rows(values), namespace_client=client, table_id=[name], max_rows_per_file=2
        )
        ds.create_scalar_index("id", "BTREE")
        assert ds.version == 2

    optimizer = type(ds.optimize)
    optimize = optimizer.optimize_indices

    def swap(self: Any, **kwargs: Any) -> Any:
        if replace:
            copytree(
                tmp_path / "replacement.lance",
                tmp_path / "original.lance",
                dirs_exist_ok=True,
            )
        return optimize(self, **kwargs)

    monkeypatch.setattr(optimizer, "optimize_indices", swap)
    target = dict(args, table_id=["original"])
    if replace:
        with pytest.raises(ValueError, match="managed snapshot"):
            lr.optimize_indices(indices=["id_idx"], **target)
    else:
        result = lr.optimize_indices(indices=["id_idx"], **target)
        assert result.version == 2
        assert result.to_table(filter="id = 12")["id"].to_pylist() == [12]


@pytest.mark.parametrize("unpublished", [False, True])
def test_optimize_managed_index(
    managed: Any, monkeypatch: pytest.MonkeyPatch, unpublished: bool
) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE")
    ds = lance.write_dataset(
        _rows([32, 33]), mode="append", namespace_client=client, table_id=["table"]
    )
    assert ds.stats.index_stats("id_idx")["num_unindexed_rows"] == 2
    if unpublished:
        _freeze_catalog(client, monkeypatch)
        lance.write_dataset(_rows([42]), ds.uri, mode="append")
        with pytest.raises(ValueError, match="unpublished"):
            lr.optimize_indices(indices=["id_idx"], **args)
        assert client.retrieve_ops_metrics()["create_table_version"] == 3
        return
    lr.optimize_indices(indices=["id_idx"], **args)
    assert client.retrieve_ops_metrics()["create_table_version"] == 4
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["table"],
    )
    assert reader.stats.index_stats("id_idx")["num_unindexed_rows"] == 0


def _freeze_catalog(
    client: Any, monkeypatch: pytest.MonkeyPatch, *, empty: bool = False
) -> None:
    registered = client.list_table_versions(ListTableVersionsRequest(id=["table"]))
    if empty:
        registered.versions = []
    # The catalog continues to advertise v1 after an independent storage append.
    published = SimpleNamespace(
        namespace_id=client.namespace_id,
        describe_table=client.describe_table,
        list_table_versions=lambda request: registered,
        describe_table_version=client.describe_table_version,
        create_table_version=client.create_table_version,
    )
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: published)


@pytest.mark.parametrize("empty", [False, True])
def test_named_search_uses_published_manifest(
    managed: Any, monkeypatch: pytest.MonkeyPatch, empty: bool
) -> None:
    args, client, ds = managed
    _freeze_catalog(client, monkeypatch, empty=empty)
    lance.write_dataset(_rows([42]), ds.uri, mode="append")
    search: dict[str, Any] = dict(
        nearest={"column": "vec", "q": [42, 0], "k": 1}, columns=["id"], num_workers=2
    )
    if empty:
        with pytest.raises(ValueError, match="published"):
            lr.vector_search(**args, **search)
        return
    result = lr.vector_search(**args, **search)
    assert isinstance(result, pa.Table)
    assert result["id"].to_pylist() == [31]
    with pytest.raises(ValueError, match="unpublished"):
        lr.create_scalar_index(column="id", index_type="BTREE", num_workers=2, **args)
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


def test_fast_search_rejects_mixed_driver_index(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray import search

    args, client, _ = managed
    data = _rows(list(range(32)))
    data = data.append_column("other", data["vec"])
    nearest = {"column": "vec", "q": [12, 0], "k": 1}
    for name, order in [
        ("original", ["id", "vec", "other"]),
        ("replacement", ["id", "other", "vec"]),
    ]:
        ds = lance.write_dataset(
            data.select(order),
            namespace_client=client,
            table_id=[name],
            max_rows_per_file=8,
        )
        ds.create_index("vec", index_type="IVF_FLAT", num_partitions=2)
        assert ds.version == 2
        assert ds.to_table(nearest=nearest, fast_search=True)["id"].to_pylist() == [12]

    select = search._select_vector_index

    def replace_before_index(*args: Any, **kwargs: Any) -> Any:
        # The new manifest assigns the indexed field ID to a different
        # column in the original schema. No worker runs for an empty plan.
        copytree(
            tmp_path / "replacement.lance",
            tmp_path / "original.lance",
            dirs_exist_ok=True,
        )
        return select(*args, **kwargs)

    monkeypatch.setattr(search, "_select_vector_index", replace_before_index)
    with pytest.raises(ValueError, match="managed snapshot"):
        lr.vector_search(
            nearest=nearest,
            fast_search=True,
            block_size=256,
            num_workers=1,
            **dict(args, table_id=["original"]),
        )


@pytest.mark.parametrize("redirect", [False, True])
def test_named_search_checks_refresh_before_empty_plan(
    managed: Any, monkeypatch: pytest.MonkeyPatch, redirect: bool
) -> None:
    from lance_ray import search

    args, client, _ = managed
    describe = client.describe_table
    select = search._select_vector_index

    def vend(request: Any) -> Any:
        response = describe(request)
        if isinstance(request, dict) and request.get("vend_credentials"):
            response.storage_options = {"token": "new"}
            if redirect:
                response.storage_options["oss_endpoint"] = "other"
        else:
            response.storage_options = {
                "oss_endpoint": "original",
                "expires_at_millis": "1",
            }
        return response

    def check_driver(dataset: lance.LanceDataset, **kwargs: Any) -> Any:
        refreshed = dataset.latest_storage_options()
        assert refreshed is not None and refreshed["token"] == "new"
        return select(dataset, **kwargs)

    monkeypatch.setattr(client, "describe_table", vend)
    _freeze_catalog(
        client, monkeypatch
    )  # Route native vending through the Python callback.
    monkeypatch.setattr(search, "_select_vector_index", check_driver)
    query = dict(
        nearest={"column": "vec", "q": [12, 0], "k": 1}, fast_search=True, **args
    )
    if redirect:
        with pytest.raises(OSError, match="storage route"):
            lr.vector_search(**query)
    else:
        result = lr.vector_search(**query)
        assert isinstance(result, pa.Table) and result.num_rows == 0


@pytest.mark.parametrize(
    "operation", ["optimize", "search", "warm_search", "registration"]
)
def test_named_index_rejects_replaced_index_section(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    args, client, ds = managed
    ds.create_scalar_index("id", "BTREE")
    replacement = lance.write_dataset(
        _rows(list(reversed(range(32)))),
        namespace_client=client,
        table_id=["replacement"],
        max_rows_per_file=8,
    )
    replacement.create_scalar_index("id", "BTREE")
    if operation == "optimize":
        ds.insert(_rows([32]))
        replacement.insert(_rows([99]))
    expected = replacement.to_table()

    def replace() -> None:
        copytree(
            tmp_path / "replacement.lance", tmp_path / "table.lance", dirs_exist_ok=True
        )

    if operation == "optimize":
        original = lance.dataset

        def replace_after_open(*args: Any, **kwargs: Any) -> lance.LanceDataset:
            loaded = original(*args, **kwargs)
            monkeypatch.setattr(lance, "dataset", original)
            replace()
            return loaded

        monkeypatch.setattr(lance, "dataset", replace_after_open)
        with pytest.raises(ValueError, match="managed snapshot"):
            lr.optimize_indices(indices=["id_idx"], **args)
    elif operation == "registration":
        from lance_ray import _namespace_table as tables
        from lance_ray._managed import require_published

        _, snapshot = tables.open_named_table_for_workers(None, 256, **args)
        assert snapshot is not None

        def replace_at_lookup(*args: Any) -> int:
            replace()
            return require_published(*args)

        monkeypatch.setattr(tables, "require_published", replace_at_lookup)
        with pytest.raises(ValueError, match="managed snapshot"):
            snapshot.open()
    else:
        from lance_ray import search

        share = search._share_pickled_dataset_for_workers

        def replace_before_worker(data: bytes) -> Any:
            replace()
            return share(data)

        query = dict(
            nearest={"column": "vec", "q": [12, 0], "k": 1},
            columns=["id"],
            block_size=256,
            num_workers=1,
            **args,
        )
        lr.init_global_pool(processes=1)
        try:
            # Warm the worker without loading the scalar index. The same
            # snapshot bytes are planned again before the replacement.
            if operation == "warm_search":
                warm = lr.vector_search(**query)
                assert isinstance(warm, pa.Table) and warm["id"].to_pylist() == [12]
            monkeypatch.setattr(
                search, "_share_pickled_dataset_for_workers", replace_before_worker
            )
            with pytest.raises(RuntimeError, match="managed snapshot"):
                lr.vector_search(filter="id = 12", **query)
        finally:
            lr.clear_global_pool(close=True)
    assert (
        lance.dataset(namespace_client=client, table_id=["table"])
        .to_table()
        .equals(expected)
    )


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


@pytest.mark.parametrize("kind", ["scalar", "vector", "during_open"])
def test_named_index_rejects_recreated_table(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    args, client, ds = managed
    rows = _rows(list(range(100, 132)))
    replacement = lance.write_dataset(
        rows, namespace_client=client, table_id=["replacement"], max_rows_per_file=8
    )
    assert ds.version == replacement.version == 1
    dispatch = index._map_async_with_pool
    read = lance.LanceDataset.read_transaction

    def replace_during_open(dataset: lance.LanceDataset, version: int) -> Any:
        monkeypatch.setattr(lance.LanceDataset, "read_transaction", read)
        copytree(
            tmp_path / "replacement.lance", tmp_path / "table.lance", dirs_exist_ok=True
        )
        # Read the new transaction without reusing the old manifest length.
        return read(lance.dataset(dataset.uri, version=version), version)

    def replace_after_build(**kwargs: Any) -> Any:
        results = dispatch(**kwargs)
        copytree(
            tmp_path / "replacement.lance", tmp_path / "table.lance", dirs_exist_ok=True
        )
        return results

    if kind == "during_open":
        monkeypatch.setattr(lance.LanceDataset, "read_transaction", replace_during_open)
    else:
        monkeypatch.setattr(index, "_map_async_with_pool", replace_after_build)
    # A replacement during planning is already rejected by the workers.
    failure = RuntimeError if kind == "during_open" else ValueError
    with pytest.raises(failure, match="managed snapshot"):
        if kind != "vector":
            lr.create_scalar_index(
                column="id", index_type="BTREE", num_workers=2, **args
            )
        else:
            lr.create_index(
                column="vec",
                index_type="IVF_FLAT",
                num_partitions=2,
                sample_rate=2,
                max_iters=3,
                num_workers=2,
                training_ray_remote_args={"num_cpus": 1},
                **args,
            )
    reader = lance.dataset(namespace_client=client, table_id=["table"])
    assert reader.version == 1
    assert reader.to_table().equals(rows)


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
