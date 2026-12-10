# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

import importlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
from lance import blob_array, blob_field
from lance_ray.delete import _partition_fragments
from ray.util.multiprocessing import Pool


@pytest.mark.parametrize(
    ("workloads", "workers", "expected"),
    [
        ([(0, 10), (1, 10), (2, 10), (3, 10)], 2, [[0, 2], [1, 3]]),
        ([(0, 100), (1, 1), (2, 1), (3, 1), (4, 1)], 2, [[0], [1, 2, 3, 4]]),
        ([(0, None), (1, 5), (2, 5)], 2, [[1, 0], [2]]),
        ([(5, 3), (1, 3), (3, 3)], 2, [[1, 5], [3]]),
        ([(0, 7)], 3, [[0]]),
    ],
)
def test_delete_partitions_fragments_by_workload(
    workloads: list[tuple[int, Any]], workers: int, expected: list[list[int]]
) -> None:
    assert _partition_fragments(workloads, workers) == expected


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"uri": "x", "namespace_impl": "dir", "table_id": ["x"]}, "both"),
        ({"uri": "x", "table_id": ["x"]}, "together"),
        ({"namespace_impl": "dir"}, "together"),
        ({"uri": "x", "namespace_properties": {"root": "warehouse"}}, "requires"),
        ({}, "either"),
        ({"uri": "x", "num_workers": 0}, "positive"),
        ({"uri": "x", "predicate": "  "}, "non-empty"),
    ],
)
def test_delete_validates_arguments(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        lr.delete(**{"predicate": "true", **kwargs})


def test_delete_preserves_blob_rows_and_indexes(tmp_path: Path) -> None:
    uri = str(tmp_path / "blobs.lance")
    ids = list(range(16))
    payloads = [f"blob-{i}".encode() for i in ids]
    table = pa.table(
        {"id": ids, "payload": blob_array(payloads)},
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("payload")]),
    )
    ds = lance.write_dataset(
        table,
        uri,
        enable_stable_row_ids=True,
        max_rows_per_file=4,
        data_storage_version="2.2",
    )
    ds.create_scalar_index("id", index_type="BTREE")
    ds.delete("id = 5")
    before = ds.to_table(columns=["id"], with_row_id=True).to_pylist()
    assert lr.delete(uri, predicate="id < 6 OR id = 9", num_workers=2) == {
        "num_deleted_rows": 6
    }
    latest = lance.dataset(uri)
    expected = [row for row in before if row["id"] >= 6 and row["id"] != 9]
    assert latest.version == ds.version + 1
    assert latest.to_table(columns=["id"], with_row_id=True).to_pylist() == expected
    assert latest.to_table(columns=["id"], filter="id IN (4, 9, 10)")[
        "id"
    ].to_pylist() == [10]
    blobs = latest.take_blobs("payload", ids=[row["_rowid"] for row in expected])
    assert [blob.read() if blob is not None else None for blob in blobs] == [
        payloads[row["id"]] for row in expected
    ]


def test_delete_namespace_and_zero_matches(tmp_path: Path) -> None:
    properties = {
        "root": str(tmp_path),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    namespace = ln.connect("dir", properties)
    table_id = ["events"]
    ds = lance.write_dataset(
        pa.table({"id": range(6)}),
        namespace_client=namespace,
        table_id=table_id,
        max_rows_per_file=2,
    )
    assert namespace.describe_table(
        ln.DescribeTableRequest(id=table_id)
    ).managed_versioning
    args: dict[str, Any] = dict(
        namespace_impl="dir", namespace_properties=properties, table_id=table_id
    )
    assert lr.delete(predicate="false", num_workers=2, **args) == {
        "num_deleted_rows": 0
    }
    assert lr.delete(predicate="true", num_workers=2, **args) == {"num_deleted_rows": 6}
    latest = lance.dataset(namespace_client=namespace, table_id=table_id)
    assert latest.version == ds.version + 2 and latest.count_rows() == 0
    with pytest.raises(OSError, match="missing"):
        lr.delete(predicate="missing = 1", **args)
    assert (
        lance.dataset(namespace_client=namespace, table_id=table_id).version
        == latest.version
    )


@pytest.mark.parametrize("concurrent_write", ["append", "delete", "compact"])
def test_delete_commits_against_planned_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, concurrent_write: str
) -> None:
    uri = str(tmp_path / "concurrent.lance")
    ds = lance.write_dataset(pa.table({"id": range(8)}), uri, max_rows_per_file=2)
    commit = lance.LanceDataset.commit
    calls = []

    def race(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs["read_version"])
        if concurrent_write == "append":
            lance.write_dataset(pa.table({"id": [0]}), uri, mode="append")
        elif concurrent_write == "delete":
            lance.dataset(uri).delete("id = 1")
        else:
            lance.dataset(uri).optimize.compact_files(target_rows_per_fragment=8)
        return commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", race)
    if concurrent_write == "append":
        assert lr.delete(uri, predicate="id = 0", num_workers=2) == {
            "num_deleted_rows": 1
        }
        assert lance.dataset(uri).to_table()["id"].to_pylist() == list(range(1, 8)) + [
            0
        ]
    else:
        with pytest.raises(OSError):
            lr.delete(uri, predicate="id = 0", num_workers=2)
        expected = list(range(8))
        if concurrent_write == "delete":
            expected.remove(1)
        assert lance.dataset(uri).to_table()["id"].to_pylist() == expected
    assert calls == [ds.version]


def test_worker_failure_preserves_published_snapshot(tmp_path: Path) -> None:
    uri = tmp_path / "failed.lance"
    ds = lance.write_dataset(pa.table({"id": range(12)}), uri, max_rows_per_file=3)
    source = uri / "data" / ds.get_fragments()[-1].data_files()[0].path
    held = tmp_path / source.name
    source.rename(held)
    try:
        with pytest.raises(Exception, match="(?i)not found|no such file"):
            lr.delete(str(uri), predicate="id % 2 = 0", num_workers=2)
    finally:
        held.rename(source)
    reopened = lance.dataset(uri)
    assert reopened.version == ds.version
    assert reopened.to_table()["id"].to_pylist() == list(range(12))


@pytest.mark.parametrize("when", ["before_workers", "after_workers"])
def test_delete_rejects_replaced_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    path = tmp_path / "items"
    original = lance.write_dataset(pa.table({"id": [1, 2]}), path)
    module = importlib.import_module("lance_ray.delete")
    get_pool = module.get_or_create_pool

    def replace() -> None:
        path.rename(tmp_path / "original")
        replacement = lance.write_dataset(pa.table({"id": [10, 20]}), path)
        assert replacement.version == original.version

    @contextmanager
    def during_dispatch(**kwargs: Any) -> Iterator[Any]:
        if when == "before_workers":
            replace()
        with get_pool(**kwargs) as pool:
            yield pool
        if when == "after_workers":
            replace()

    monkeypatch.setattr(module, "get_or_create_pool", during_dispatch)
    with pytest.raises(Exception, match="differs from the planned"):
        lr.delete(str(path), predicate="id IN (2, 20)", num_workers=1)
    replacement = lance.dataset(path)
    assert replacement.version == 1
    assert replacement.to_table()["id"].to_pylist() == [10, 20]


@pytest.mark.parametrize("location", ["relative", "home", "literal_tilde"])
def test_delete_relative_uri_uses_driver_location(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, location: str
) -> None:
    driver, worker = tmp_path / "driver", tmp_path / "worker"
    table = (
        Path("~", "events.lance")
        if location == "literal_tilde"
        else Path("events.lance")
    )
    for base, ids in ((driver, [1, 2, 3]), (worker, [1])):
        lance.write_dataset(pa.table({"id": ids}), base / table)
    monkeypatch.chdir(driver)
    uri = (
        "~/" + os.path.relpath(driver / table, Path.home())
        if location == "home"
        else "./" + str(table)
    )

    with Pool(processes=1, initializer=os.chdir, initargs=(worker,)) as pool:
        lr.set_global_pool(pool)
        try:
            result = lr.delete(uri, predicate="id = 1")
        finally:
            lr.clear_global_pool()
    assert result == {"num_deleted_rows": 1}
    assert lance.dataset(driver / table).to_table()["id"].to_pylist() == [2, 3]
    assert lance.dataset(worker / table).to_table()["id"].to_pylist() == [1]
