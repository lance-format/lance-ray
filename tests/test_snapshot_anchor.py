"""Regression tests for one driver-resolved dataset snapshot per distributed job."""

import json
from pathlib import Path
from typing import Any, cast

import lance
import lance_ray as lr
import lance_ray.compaction as compaction_module
import lance_ray.io as io_module
import pyarrow as pa
import pytest
from lance import Blob, DatasetBasePath, blob_array, blob_field
from lance.commit import CommitConflictError
from lance.optimize import Compaction
from lance_ray.utils import DatasetAnchor, open_anchor, share_anchor


def _ten_rows(path: Path) -> None:
    lance.write_dataset(
        pa.table({"id": list(range(10))}), str(path), max_rows_per_file=5
    )


def _column_ids(table: pa.Table, name: str = "id") -> list[int]:
    return sorted(cast("list[int]", table.column(name).to_pylist()))


def _ids(path: Path) -> list[int]:
    return _column_ids(lance.dataset(str(path)).to_table())


def test_fragment_write_rejects_competing_create(tmp_path: Path) -> None:
    from lance_ray.datasink import LanceDatasink

    path = tmp_path / "items"
    sink = LanceDatasink(str(path))
    sink.on_write_start()
    staged = sink.write([pa.table({"id": [1]})], None)
    lance.write_dataset(pa.table({"id": [2]}), path)
    with pytest.raises(OSError):
        sink.on_write_complete([staged])
    assert lance.dataset(path).version == 1 and _ids(path) == [2]


def test_namespace_create_rechecks_location_before_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import Mock

    from lance_ray.datasink import LanceDatasink

    props = {
        "root": str(tmp_path),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    sink = LanceDatasink(
        namespace_impl="dir", namespace_properties=props, table_id=["items"]
    )
    sink.on_write_start()
    staged = sink.write([pa.table({"id": [1]})], None)
    replacement = tmp_path / "other"
    lance.write_dataset(pa.table({"id": [2]}), replacement)
    client = Mock()
    client.describe_table.return_value.location = str(replacement)
    monkeypatch.setattr(
        LanceDatasink,
        "namespace_kwargs",
        {"namespace_client": client, "table_id": ["items"]},
    )
    with pytest.raises(RuntimeError, match="location changed"):
        sink.on_write_complete([staged])
    assert _ids(replacement) == [2]


def test_materialized_fragments_reject_replacement(tmp_path: Path) -> None:
    from lance_ray.datasink import LanceFragmentCommitter
    from lance_ray.fragment import LanceFragmentWriter

    path = tmp_path / "items"
    lance.write_dataset(pa.table({"id": [1]}), path)
    staged = LanceFragmentWriter(str(path))(pa.table({"id": [2]})).select(
        ["fragment", "schema"]
    )
    path.rename(tmp_path / "original")
    lance.write_dataset(pa.table({"id": [3]}), path)
    sink = LanceFragmentCommitter(str(path), mode="append")
    sink.on_write_start()
    with pytest.raises(ValueError, match="different destination snapshot"):
        sink.write([staged], None)
    assert lance.dataset(path).version == 1 and _ids(path) == [3]


def test_materialized_fragments_require_the_planned_base_locations(
    tmp_path: Path,
) -> None:
    from lance_ray.datasink import LanceFragmentCommitter
    from lance_ray.fragment import LanceFragmentWriter

    path = tmp_path / "items"
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    bases = [
        DatasetBasePath(id=i, name=p.name, path=p.as_uri())
        for i, p in enumerate((a, b), start=1)
    ]
    staged = LanceFragmentWriter(str(path), initial_bases=bases, target_bases=["a"])(
        pa.table({"id": [11]})
    )
    wrong = LanceFragmentCommitter(
        str(path),
        initial_bases=[
            DatasetBasePath(id=1, name="a", path=b.as_uri()),
            DatasetBasePath(id=2, name="b", path=a.as_uri()),
        ],
    )
    wrong.on_write_start()
    with pytest.raises(ValueError, match="different destination snapshot"):
        wrong.write([staged], None)
    with pytest.raises(ValueError, match="was not found"):
        lance.dataset(path)

    sink = LanceFragmentCommitter(str(path), initial_bases=list(reversed(bases)))
    sink.on_write_start()
    sink.on_write_complete([sink.write([staged], None)])
    assert lance.dataset(path).version == 1 and _ids(path) == [11]


def test_fragment_target_distinguishes_storage_endpoints() -> None:
    from lance_ray.utils import fragment_target_id

    uri = "s3://bucket/table"
    base = "s3://other/data"
    bases = [{"id": 1, "path": base, "is_dataset_root": False}]

    def target(endpoint: str, base_endpoint: str, token: str) -> bytes:
        return fragment_target_id(
            uri,
            None,
            "create",
            bases,
            {"aws_endpoint": endpoint, "aws_session_token": token},
            {base: {"aws_endpoint": base_endpoint, "aws_session_token": token}},
        )

    planned = target("https://a", "https://b", "old")
    assert planned == target("https://a", "https://b", "new")
    assert planned != target("https://other", "https://b", "old")
    assert planned != target("https://a", "https://other", "old")
    scoped = {"aws_endpoint": "https://a", "base_1.aws_endpoint": "https://b"}
    assert planned == fragment_target_id(uri, None, "create", bases, scoped, None)
    assert planned != fragment_target_id(uri, None, "create", bases, scoped, {base: {}})


@pytest.mark.parametrize(
    "option",
    [
        "google_base_url",
        "base_url",
        "provider_location",
        "google_service_account_key",
        "service_account_key",
    ],
)
def test_fragment_target_binds_explicit_store_configuration(option: str) -> None:
    from lance_ray.utils import fragment_target_id

    uri = "gs://bucket/items"

    def target(url: str, signing_key: str) -> bytes:
        options = {option: url, "google_storage_token": signing_key}
        if option.endswith("service_account_key"):
            options = {
                option: json.dumps({"private_key": signing_key, "gcs_base_url": url})
            }
        return fragment_target_id(uri, None, "create", None, options, None)

    planned = target("https://a", "old")
    assert planned == target("https://a", "new")
    assert planned != target("https://b", "old")


def test_writer_keeps_driver_base_and_storage_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray.datasink import LanceFragmentCommitter
    from lance_ray.fragment import LanceFragmentWriter

    path = str(tmp_path / "items")
    (tmp_path / "ext").mkdir()
    other = tmp_path / "worker"
    other.mkdir()
    monkeypatch.chdir(tmp_path)
    bases = [DatasetBasePath(id=1, name="ext", path="ext")]
    options = {"aws_endpoint": "https://planned"}
    per_base = {"ext": {"aws_endpoint": "https://planned-base"}}
    writer = LanceFragmentWriter(
        path,
        initial_bases=bases,
        target_bases=["ext"],
        storage_options=options,
        base_store_params=per_base,
    )
    sink = LanceFragmentCommitter(
        path, initial_bases=bases, storage_options=options, base_store_params=per_base
    )
    sink.on_write_start()
    options["aws_endpoint"] = per_base["ext"]["aws_endpoint"] = "https://changed"
    monkeypatch.chdir(other)
    staged = writer(pa.table({"id": [22]}))
    assert writer.storage_options == {"aws_endpoint": "https://planned"}
    assert (
        writer.base_store_params
        == sink.base_store_params
        == {str(tmp_path / "ext"): {"aws_endpoint": "https://planned-base"}}
    )
    sink.on_write_complete([sink.write([staged], None)])
    assert _ids(Path(path)) == [22]


def test_existing_relative_base_requires_driver_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "ext").mkdir()
    ds = lance.write_dataset(
        pa.table({"id": [4]}),
        str(tmp_path / "items"),
        initial_bases=[DatasetBasePath(id=1, name="ext", path="ext")],
        target_bases=["ext"],
    )
    anchor = DatasetAnchor.from_dataset(ds)
    assert anchor.open().to_table().to_pylist() == [{"id": 4}]
    monkeypatch.chdir(tmp_path / "ext")
    with pytest.raises(RuntimeError, match="different working directory"):
        anchor.open()


def test_streaming_append_plans_next_batch_from_its_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import ray
    from lance_ray import datasink
    from lance_ray.fragment import write_fragment

    path = tmp_path / "items"
    lance.write_dataset(pa.table({"id": [1]}), path)
    commit = lance.LanceDataset.commit
    staged_versions: list[int] = []

    def record_write(stream: Any, target: lance.LanceDataset, **kwargs: Any) -> Any:
        staged_versions.append(target.version)
        return write_fragment(stream, target, **kwargs)

    def interleave(*args: Any, **kwargs: Any) -> lance.LanceDataset:
        committed = commit(*args, **kwargs)
        if committed.version == 2:
            lance.write_dataset(pa.table({"id": [4]}), path, mode="append")
        return committed

    monkeypatch.setattr(datasink, "write_fragment", record_write)
    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(interleave))
    rows = ray.data.from_arrow(pa.table({"id": [2, 3]}))
    lr.write_lance(rows, str(path), mode="append", stream=True, batch_size=1)
    assert staged_versions == [1, 2]
    assert _ids(path) == [1, 2, 3, 4]


def test_asof_read_retains_default_filter(tmp_path: Path) -> None:
    from datetime import datetime, timedelta

    path = tmp_path / "items"
    first = lance.write_dataset(pa.table({"id": [1, 2]}), path)
    cutoff = cast(datetime, first.get_version()["timestamp"]) + timedelta(
        microseconds=1
    )
    lance.write_dataset(pa.table({"id": [0]}), path, mode="append")
    selected = lr.read_lance(
        str(path),
        dataset_options={
            "asof": cutoff,
            "default_scan_options": {"filter": "id < 2"},
        },
    )
    assert selected.take_all() == [{"id": 1}]


def test_fragment_overwrite_uses_replacement_field_ids(tmp_path: Path) -> None:
    from lance_ray.datasink import LanceFragmentCommitter
    from lance_ray.fragment import LanceFragmentWriter

    path = str(tmp_path / "items")
    dataset = lance.write_dataset(pa.table({"a": [1], "b": [2]}), path)
    dataset.drop_columns(["a"])
    data = pa.table({"b": [11]})
    sink = LanceFragmentCommitter(path, mode="overwrite")
    sink.on_write_start()
    with pytest.raises(ValueError, match="write mode"):
        sink.write([LanceFragmentWriter(path)(data)], None)
    written = LanceFragmentWriter(path, mode="overwrite")(data)
    sink.on_write_complete([sink.write([written], None)])
    assert lance.dataset(path).to_table().to_pylist() == [{"b": 11}]


def test_snapshot_comparison_preserves_metadata_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray._snapshot import _manifest_type

    metadata: dict[str | bytes, str | bytes] = {f"k{i}": str(i) for i in range(12)}
    schema = pa.schema(
        [pa.field("id", pa.int64(), metadata=metadata)], metadata=metadata
    )
    path = tmp_path / "items"
    data = pa.Table.from_arrays([pa.array([1, 2])], schema=schema)
    dataset = lance.write_dataset(data, path, max_rows_per_file=1)

    def unreadable(*args: Any) -> None:
        raise ValueError("Unsupported historical transaction")

    monkeypatch.setattr(lance.LanceDataset, "read_transaction", unreadable)
    anchor = DatasetAnchor.from_dataset(dataset)
    for _ in range(3):
        assert anchor.open().to_table().equals(data, check_metadata=True)
    # A view can retain the same timestamp and transaction but different fragments.
    changed = _manifest_type().FromString(dataset._ds.serialized_manifest())
    del changed.fragments[0]
    view = lance.LanceDataset(
        str(path),
        version=dataset.version,
        serialized_manifest=changed.SerializeToString(),
    )
    with pytest.raises(RuntimeError, match="differs from the planned"):
        anchor._check_snapshot(view)


def test_merge_columns_from_conflict_does_not_resurrect_deleted_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A conflict retry must never rebase stale Merge metadata onto a newer version."""
    path = tmp_path / "retry.lance"
    _ten_rows(path)

    original_commit = lance.LanceDataset.commit
    commit_versions: list[int | None] = []

    def commit_spy(
        base_uri: Any, op: Any, read_version: int | None = None, **kwargs: Any
    ) -> Any:
        commit_versions.append(read_version)
        if len(commit_versions) == 1:
            lance.dataset(str(path)).delete("id = 1")
        return original_commit(base_uri, op, read_version=read_version, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(commit_spy))

    def add_col(batch: Any) -> dict[str, Any]:
        return {
            "new_col": [int(x) * 10 for x in batch["id"]],
            "_rowaddr": batch["_rowaddr"],
        }

    ray_ds = lr.read_lance(str(path), with_metadata=True).map_batches(add_col)
    with pytest.raises(CommitConflictError):
        lr.merge_columns_from(str(path), ray_ds)

    # Every attempt stays on the version the driver planned; no reopen/rebase.
    assert commit_versions == [1]
    after = lance.dataset(str(path))
    assert _column_ids(after.to_table()) == [0, 2, 3, 4, 5, 6, 7, 8, 9]
    assert "new_col" not in after.schema.names


def test_add_columns_keeps_branch_when_tag_moves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "table"
    _ten_rows(path)
    main = lance.dataset(path)
    branch = main.create_branch("feature")
    branch.delete("id = 1")
    main.delete("id = 0")
    main.tags.create("selected", ("feature", branch.version))
    assert main.version == branch.version

    def move_tag(anchor: DatasetAnchor) -> Any:
        main.tags.update("selected", main.version)
        return share_anchor(anchor)

    monkeypatch.setattr(io_module, "share_anchor", move_tag)

    def transform(batch: pa.RecordBatch) -> pa.RecordBatch:
        return pa.record_batch([batch.column("id")], names=["copied"])

    lr.add_columns(
        str(path), transform=transform, read_version="selected", concurrency=2
    )
    result = main.checkout_version(("feature", None)).to_table()
    assert _column_ids(result, "copied") == [0, 2, 3, 4, 5, 6, 7, 8, 9]
    assert "copied" not in lance.dataset(path).schema.names


def test_anchor_preserves_worker_open_options(tmp_path: Path) -> None:
    path = tmp_path / "table"
    _ten_rows(path)
    params = {"s3://external": {"token": "secret"}}
    ds = lance.dataset(
        path,
        version=1,
        base_store_params=params,
        default_scan_options={"filter": "id < 2"},
    )
    anchor = DatasetAnchor.from_dataset(ds)
    worker = open_anchor(share_anchor(anchor))
    assert worker._base_store_params == params
    assert _column_ids(worker.to_table()) == [0, 1]
    assert str(path) not in repr(anchor) and "secret" not in repr(anchor)


def test_compaction_worker_uses_planned_snapshot(tmp_path: Path) -> None:
    path = tmp_path / "compact"
    _ten_rows(path)
    ds = lance.dataset(path)
    task = Compaction.plan(ds, {}).tasks[0]
    planned = share_anchor(DatasetAnchor.from_dataset(ds))
    ds.delete("id = 1")

    result = compaction_module._handle_compaction_task(planned)(task)
    assert result["status"] == "success"
    assert result["result"].read_version == task.read_version
    wrong_version = share_anchor(DatasetAnchor.from_dataset(ds))
    rejected = compaction_module._handle_compaction_task(wrong_version)(task)
    assert rejected["status"] == "error"
    assert f"planned for version {task.read_version}" in rejected["error"]


def test_public_apis_accept_base_store_params(tmp_path: Path) -> None:
    """Compaction and search must carry runtime base-store options like the read path."""
    root = tmp_path
    params: dict[str, dict[str, Any]] = {"file:///tmp/nonexistent-base": {}}

    compact_path = root / "compact.lance"
    for i in range(3):
        lance.write_dataset(
            pa.table({"id": [i * 3, i * 3 + 1, i * 3 + 2]}),
            str(compact_path),
            mode="append",
        )
    lr.compact_files(str(compact_path), base_store_params=params, num_workers=2)
    assert _ids(compact_path) == list(range(9))

    search_path = root / "search.lance"
    lance.write_dataset(
        pa.table(
            {
                "id": [1, 2, 3],
                "v": pa.array(
                    [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        ),
        str(search_path),
    )
    result = cast(
        pa.Table,
        lr.vector_search(
            str(search_path),
            nearest={"column": "v", "q": [1.0, 0.0], "k": 2},
            base_store_params=params,
        ),
    )
    assert result.num_rows == 2

    dataset = lance.dataset(str(search_path))
    with pytest.raises(ValueError, match="only supported in URI mode") as exc:
        lr.vector_search(
            dataset,
            nearest={"column": "v", "q": [1.0, 0.0], "k": 2},
            base_store_params=params,
        )
    assert str(search_path) not in str(exc.value)


def test_add_columns_from_reads_external_base_store_params(tmp_path: Path) -> None:
    """Mutation workers inherit the external base store registered on the driver."""
    root = tmp_path
    external_base = root / "external_base"
    external_base.mkdir()
    payload = b"external-bytes"
    blob_path = external_base / "blob.bin"
    blob_path.write_bytes(payload)
    schema = pa.schema([pa.field("id", pa.int64()), blob_field("blob")])
    table = pa.table(
        {
            "id": [1, 2, 3],
            "blob": blob_array(
                [
                    b"inline",
                    Blob.from_uri(blob_path.as_uri(), position=0, size=len(payload)),
                    None,
                ]
            ),
        },
        schema=schema,
    )
    params: dict[str, dict[str, Any]] = {external_base.as_uri(): {}}
    initial_bases = [
        DatasetBasePath(
            external_base.as_uri(), name="external", is_dataset_root=False, id=1
        )
    ]
    path = root / "blob.lance"
    lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        base_store_params=params,
        initial_bases=initial_bases,
    )

    lr.add_columns_from(
        str(path),
        transform=lambda batch: {
            "size": [len(x) if x is not None else None for x in batch["blob"]]
        },
        read_columns=["blob"],
        base_store_params=params,
    )

    result = lance.LanceDataset(str(path), base_store_params=params).to_table()
    assert _column_ids(result) == [1, 2, 3]
    assert result["size"].to_pylist() == [6, len(payload), None]


def test_lazy_read_keeps_driver_location_and_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "history"
    _ten_rows(path)
    monkeypatch.chdir(tmp_path)
    planned = lr.read_lance(
        "history", dataset_options={"default_scan_options": {"filter": "id < 3"}}
    )
    lance.dataset(path).delete("id = 1")
    assert sorted(planned.to_pandas()["id"].tolist()) == [0, 1, 2]


def test_index_commit_preserves_concurrent_same_name_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray import index

    path = tmp_path / "idx"
    _ten_rows(path)
    ds = lance.dataset(path)
    run = index._map_async_with_pool

    def race(**kwargs: Any) -> Any:
        results = run(**kwargs)
        lance.dataset(path).create_scalar_index("id", index_type="BITMAP", name="idx")
        return results

    monkeypatch.setattr(index, "_map_async_with_pool", race)
    with pytest.raises(CommitConflictError):
        lr.create_scalar_index(
            ds,
            column="id",
            index_type="BTREE",
            name="idx",
            replace=False,
            num_workers=2,
        )
    latest = lance.dataset(path)
    assert latest.version == ds.version + 1
    assert latest.describe_indices()[0].index_type.lower() == "bitmap"


def test_search_and_index_on_checked_out_branch(tmp_path: Path) -> None:
    path = tmp_path / "vectors"
    data = pa.table(
        {
            "id": [1, 2],
            "v": pa.array([[1.0, 0.0], [0.0, 1.0]], type=pa.list_(pa.float32(), 2)),
        }
    )
    main = lance.write_dataset(data, path)
    branch = main.create_branch("dev")
    lance.write_dataset(
        data.set_column(0, "id", pa.array([3, 4])), branch.uri, mode="append"
    )
    selected = main.checkout_version(("dev", None))
    planned_version = selected.version

    rows = cast(
        pa.Table,
        lr.vector_search(
            selected, nearest={"column": "v", "q": [1.0, 0.0], "k": 4}, num_workers=2
        ),
    )
    assert _column_ids(rows) == [1, 2, 3, 4]
    updated = lr.create_scalar_index(
        selected, column="id", index_type="BTREE", num_workers=2
    )
    assert (
        updated.version == planned_version + 1 and selected.version == planned_version
    )
    assert [idx.name for idx in updated.describe_indices()] == ["id_idx"]
    assert not lance.dataset(path).describe_indices()


@pytest.mark.parametrize("reconnect", [False, True])
def test_managed_branch_shares_snapshot_with_worker(
    tmp_path: Path, reconnect: bool
) -> None:
    import lance_namespace as ln

    props = {
        "root": str(tmp_path),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    ns = ln.connect("dir", props)
    tid = ["items"]
    data = pa.table(
        {"id": [1, 2, 3], "label": pa.array(["a", "b", "c"]).dictionary_encode()}
    )
    root = lance.write_dataset(data, namespace_client=ns, table_id=tid)
    branch = root.create_branch("feature/nested")
    branch.delete("id = 1")
    root.delete("id = 3")
    assert root.version == branch.version
    selected = root.checkout_version(("feature/nested", branch.version))
    if reconnect:
        anchor = DatasetAnchor.from_dataset(selected, "dir", props, tid)
    else:
        anchor = DatasetAnchor.from_dataset(selected)
    worker = open_anchor(share_anchor(anchor))
    assert worker.to_table().to_pylist() == [
        {"id": 2, "label": "b"},
        {"id": 3, "label": "c"},
    ]


def test_search_keeps_snapshot_when_caller_mutates_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray import search

    vector = pa.array([[1.0, 0.0], [0.0, 1.0]], type=pa.list_(pa.float32(), 2))
    dataset = lance.write_dataset(
        pa.table({"id": [1, 2], "vector": vector}), tmp_path / "vectors"
    )
    plan = search._plan_vector_search

    def plan_then_delete(**kwargs: Any) -> Any:
        plans = plan(**kwargs)
        dataset.delete("id = 1")
        return plans

    monkeypatch.setattr(search, "_plan_vector_search", plan_then_delete)
    rows = cast(
        pa.Table,
        lr.vector_search(
            dataset, nearest={"column": "vector", "q": [1.0, 0.0], "k": 2}
        ),
    )
    assert _column_ids(rows) == [1, 2]
    assert _column_ids(dataset.to_table()) == [2]


def test_index_storage_override_reaches_publication(tmp_path: Path) -> None:
    path = tmp_path / "index"
    _ten_rows(path)
    source = lance.dataset(path)
    options = {"region": "eu-west-1"}
    updated = lr.create_scalar_index(
        source, column="id", index_type="BTREE", storage_options=options, num_workers=2
    )
    assert updated.initial_storage_options is not None
    assert updated.initial_storage_options["region"] == options["region"]
    assert source.version == 1 and updated.version == 2


def test_invalid_worker_namespace_preserves_index(tmp_path: Path) -> None:
    from lance.dataset import IndexConfig

    path = tmp_path / "invalid_namespace"
    _ten_rows(path)
    dataset = lance.dataset(path)
    dataset.create_scalar_index("id", "BTREE", name="idx")
    with pytest.raises(ValueError, match="namespace-backed"):
        lr.create_scalar_index(
            dataset,
            column="id",
            index_type=IndexConfig("FM", {}),
            name="idx",
            replace=True,
            namespace_impl="dir",
            table_id=["other"],
        )
    latest = lance.dataset(path)
    assert latest.version == dataset.version
    assert [idx.name for idx in latest.describe_indices()] == ["idx"]


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow's JSON type")
def test_custom_index_replaces_only_planned_segments(tmp_path: Path) -> None:
    from lance.dataset import IndexConfig

    path = tmp_path / "plugin"
    data = pa.table(
        {"j": pa.array(['{"x":1}', '{"x":2}', '{"x":3}', '{"x":4}'], type=pa.json_())}
    )
    source = lance.write_dataset(data, path, max_rows_per_file=2)
    config = IndexConfig("json", {"target_index_type": "btree", "path": "x"})
    first = lr.create_scalar_index(
        source, column="j", index_type=config, name="idx", num_workers=2
    )
    original = {
        tuple(seg.fragment_ids): seg.uuid
        for seg in first.describe_indices()[0].segments
    }
    updated = lr.create_scalar_index(
        first, column="j", index_type=config, name="idx", fragment_ids=[0]
    )
    current = {
        tuple(seg.fragment_ids): seg.uuid
        for seg in updated.describe_indices()[0].segments
    }
    assert updated.version == first.version + 1
    assert current[(0,)] != original[(0,)] and current[(1,)] == original[(1,)]
    assert updated.count_rows("json_get_int(j, 'x') = 4") == 1
    with pytest.raises(RuntimeError, match="No scalar index plugin found"):
        lr.create_scalar_index(
            updated, column="j", index_type=IndexConfig("SCALAR", {}), name="idx"
        )
    assert lance.dataset(path).version == updated.version
