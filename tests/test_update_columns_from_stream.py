"""Tests for update_columns_from_stream."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import lance
import lance_namespace as ln
import lance_ray as lr
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import ray
from lance import blob_array, blob_field
from lance.commit import CommitConflictError
from lance_ray.datasource import LanceDatasource, _read_fragments
from lance_ray.io import _derive_fragid_from_rowaddr
from ray.data import Dataset
from ray.exceptions import RayTaskError

import pandas as pd


def _table(columns: dict[str, Any], schema: pa.Schema | None = None) -> pa.Table:
    if schema is None:
        return pa.table(columns)
    return pa.table(columns, schema=schema)


def test_update_columns_multi_fragment_shuffled(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    ids = list(range(8))
    values = [50, 10, 40, 20, 30, 0, 70, 60]
    lance.write_dataset(
        _table({"id": ids, "value": values}),
        path,
        max_rows_per_file=3,
    )
    ds = (
        lr.read_lance(path, with_metadata=True)
        .sort("value", descending=True)
        .map_batches(
            lambda batch: pa.table(
                {
                    "_rowaddr": batch["_rowaddr"],
                    "id": pc.multiply(batch["id"], 10),
                    "value": pc.add(batch["value"], 1),
                }
            ),
            batch_format="pyarrow",
        )
    )

    lr.update_columns_from_stream(path, ds, batch_size=2)

    updated = lance.dataset(path)
    assert updated.version == 2
    rows = sorted(updated.to_table().to_pylist(), key=lambda row: row["id"])
    assert [row["id"] for row in rows] == [i * 10 for i in ids]
    assert [row["value"] for row in rows] == [value + 1 for value in values]


def test_update_columns_subset_preserves_other_columns(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table(
            {
                "id": [1, 2, 3, 4],
                "value": [10, 20, 30, 40],
                "tag": ["a", "b", "c", "d"],
            }
        ),
        path,
        max_rows_per_file=2,
    )
    before = lance.dataset(path).to_table(with_row_id=True, with_row_address=True)
    ds = (
        lr.read_lance(path, with_metadata=True)
        .select_columns(["_rowaddr", "value"])
        .map_batches(
            lambda batch: pa.table(
                {
                    "_rowaddr": batch["_rowaddr"],
                    "value": pc.multiply(batch["value"], 5),
                }
            ),
            batch_format="pyarrow",
        )
    )

    lr.update_columns_from_stream(path, ds)

    updated = lance.dataset(path)
    assert updated.version == 2
    table = updated.to_table(with_row_id=True, with_row_address=True)
    assert table["value"].to_pylist() == [50, 100, 150, 200]
    assert table["id"].to_pylist() == before["id"].to_pylist()
    assert table["tag"].to_pylist() == before["tag"].to_pylist()
    assert table["_rowid"].to_pylist() == before["_rowid"].to_pylist()
    assert table["_rowaddr"].to_pylist() == before["_rowaddr"].to_pylist()


def test_commit_operation_rewrite_columns_and_offsets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )
    captured: dict[str, Any] = {}
    original_commit = lance.LanceDataset.commit

    def capture_commit(*args: Any, **kwargs: Any) -> Any:
        captured["uri"] = args[0]
        captured["operation"] = args[1]
        captured["read_version"] = kwargs.get("read_version")
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(capture_commit))
    ds = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(path, ds)

    assert isinstance(captured["uri"], lance.LanceDataset)
    assert captured["uri"].uri == path
    assert captured["read_version"] == 1
    op = captured["operation"]
    assert isinstance(op, lance.LanceOperation.Update)
    assert op.update_mode == "rewrite_columns"
    assert op.fields_modified == [1]
    assert [fragment.id for fragment in op.updated_fragments] == [0, 1]
    offsets = op.updated_fragment_offsets
    assert offsets is not None
    assert sorted(offsets) == [0, 1]
    assert all(
        isinstance(value, bytes) and len(value) > 0 for value in offsets.values()
    )
    updated = lance.dataset(path)
    assert updated.version == 2
    assert updated.to_table()["value"].to_pylist() == [100, 200, 300, 400]


def test_ray_remote_args_forwarded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )
    ds = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        ),
        batch_format="pyarrow",
    )
    captured: list[dict[str, Any]] = []
    original_map_batches = Dataset.map_batches

    def capture_map_batches(self: Dataset, *args: Any, **kwargs: Any) -> Any:
        captured.append(kwargs)
        return original_map_batches(self, *args, **kwargs)

    monkeypatch.setattr(Dataset, "map_batches", capture_map_batches)

    lr.update_columns_from_stream(path, ds, ray_remote_args={"num_cpus": 1})

    update_calls = [
        kwargs for kwargs in captured if kwargs.get("batch_size", "missing") is None
    ]
    assert len(update_calls) == 1
    assert update_calls[0]["batch_format"] == "pyarrow"
    assert update_calls[0]["num_cpus"] == 1
    assert "ray_remote_args" not in update_calls[0]
    assert lance.dataset(path).to_table()["value"].to_pylist() == [
        100,
        200,
        300,
        400,
    ]


def test_deleted_rows_and_noncontiguous_live_fragments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [0, 1], "value": [10, 20]}),
        path,
        enable_stable_row_ids=True,
    )
    lance.write_dataset(
        _table({"id": [2, 3, 4], "value": [30, 40, 50]}), path, mode="append"
    )
    lance.write_dataset(_table({"id": [5], "value": [60]}), path, mode="append")
    lance.dataset(path).delete("id = 1")
    lance.dataset(path).delete("id IN (2, 3, 4)")

    before = lance.dataset(path)
    assert [fragment.metadata.id for fragment in before.get_fragments()] == [0, 2]
    assert [fragment.count_rows() for fragment in before.get_fragments()] == [1, 1]
    before_rows = before.to_table(with_row_id=True, with_row_address=True)
    before_updated_meta = {
        fragment.metadata.id: (
            fragment.metadata.last_updated_at_version_meta.json()
            if fragment.metadata.last_updated_at_version_meta
            else None
        )
        for fragment in before.get_fragments()
    }

    captured: dict[str, Any] = {}
    original_commit = lance.LanceDataset.commit

    def capture_commit(*args: Any, **kwargs: Any) -> Any:
        captured["operation"] = args[1]
        captured["read_version"] = kwargs.get("read_version")
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(capture_commit))
    ds = (
        lr.read_lance(path, with_metadata=True)
        .sort("id", descending=True)
        .map_batches(
            lambda batch: pa.table(
                {
                    "_rowaddr": batch["_rowaddr"],
                    "value": pc.add(batch["value"], 1000),
                }
            ),
            batch_format="pyarrow",
        )
    )

    lr.update_columns_from_stream(path, ds, batch_size=1)

    op = captured["operation"]
    assert captured["read_version"] == before.version
    assert sorted(op.updated_fragment_offsets) == [0, 2]
    assert [fragment.id for fragment in op.updated_fragments] == [0, 2]
    assert all(len(value) > 0 for value in op.updated_fragment_offsets.values())

    after = lance.dataset(path)
    assert after.version == before.version + 1
    after_rows = after.to_table(with_row_id=True, with_row_address=True)
    assert after_rows["id"].to_pylist() == [0, 5]
    assert after_rows["value"].to_pylist() == [1010, 1060]
    assert after_rows["_rowid"].to_pylist() == before_rows["_rowid"].to_pylist()
    assert after_rows["_rowaddr"].to_pylist() == before_rows["_rowaddr"].to_pylist()
    after_updated_meta = {
        fragment.metadata.id: (
            fragment.metadata.last_updated_at_version_meta.json()
            if fragment.metadata.last_updated_at_version_meta
            else None
        )
        for fragment in after.get_fragments()
    }
    assert set(after_updated_meta) == {0, 2}
    for frag_id in (0, 2):
        assert after_updated_meta[frag_id] != before_updated_meta[frag_id]


def test_stable_row_ids_updated_version_metadata(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )
    before = lance.dataset(path)
    before_created: list[str] = []
    before_updated: list[str] = []
    for fragment in before.get_fragments():
        metadata = fragment.metadata
        assert metadata.created_at_version_meta is not None
        assert metadata.last_updated_at_version_meta is not None
        before_created.append(metadata.created_at_version_meta.json())
        before_updated.append(metadata.last_updated_at_version_meta.json())
    before_rows = before.to_table(with_row_id=True, with_row_address=True)
    ds = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(path, ds)

    updated = lance.dataset(path)
    assert updated.version == 2
    after_rows = updated.to_table(with_row_id=True, with_row_address=True)
    assert after_rows["_rowid"].to_pylist() == before_rows["_rowid"].to_pylist()
    assert after_rows["_rowaddr"].to_pylist() == before_rows["_rowaddr"].to_pylist()
    assert after_rows["value"].to_pylist() == [100, 200, 300, 400]
    after_created: list[str] = []
    after_updated: list[str] = []
    for fragment in updated.get_fragments():
        metadata = fragment.metadata
        assert metadata.created_at_version_meta is not None
        assert metadata.last_updated_at_version_meta is not None
        after_created.append(metadata.created_at_version_meta.json())
        after_updated.append(metadata.last_updated_at_version_meta.json())
    assert after_created == before_created
    assert after_updated != before_updated
    for meta in after_updated:
        assert json.loads(meta)["inline"][-1] == 2


def test_single_pipeline_execution(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    log_path = tmp_path / "calls.log"
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )

    def counted_rewrite(batch: Any) -> pa.Table:
        with open(log_path, "a", encoding="utf-8") as log:
            log.write(f"{batch.num_rows}\n")
        return pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        )

    ds = lr.read_lance(path, with_metadata=True).map_batches(
        counted_rewrite,
        batch_format="pyarrow",
    )
    assert ds.schema(fetch_if_missing=False) is None
    assert not log_path.exists()

    lr.update_columns_from_stream(path, ds)

    assert log_path.exists()
    seen_rows = [int(line) for line in log_path.read_text().splitlines()]
    assert sum(seen_rows) == 4
    assert lance.dataset(path).to_table()["value"].to_pylist() == [
        100,
        200,
        300,
        400,
    ]


def test_rejects_missing_rowaddr_driver(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    ds = ray.data.from_arrow(_table({"id": [1, 2], "value": [10, 20]}))
    assert ds.schema(fetch_if_missing=False) is not None

    with pytest.raises(ValueError, match="must contain '_rowaddr' column"):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 10},
        {"id": 2, "value": 20},
    ]


def test_rejects_missing_rowaddr_lazy(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    ds = lr.read_lance(path, with_metadata=False).map_batches(
        lambda batch: batch,
        batch_format="pyarrow",
    )
    assert ds.schema(fetch_if_missing=False) is None

    with pytest.raises(ValueError, match="_rowaddr"):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 10},
        {"id": 2, "value": 20},
    ]


def test_rejects_null_rowaddr(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    raw = lance.dataset(path).to_table(with_row_address=True)
    rowaddr = raw["_rowaddr"].to_pylist()
    table = _table(
        {
            "_rowaddr": pa.array([rowaddr[0], None], type=pa.uint64()),
            "value": pa.array([9, 9], type=pa.int64()),
        }
    )

    with pytest.raises(RayTaskError, match="null '_rowaddr' values"):
        lr.update_columns_from_stream(path, ray.data.from_arrow(table))

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table()["value"].to_pylist() == [10, 20]


@pytest.mark.parametrize(
    ("case", "match"),
    [
        ("missing_row", "Partial or duplicate fragment coverage is not supported"),
        ("duplicate_rowaddr", "must supply every live row once"),
        ("deleted_rowaddr", "must supply every live row once"),
        ("foreign_fragment", "multiple fragments"),
        ("unsigned_fragid", "multiple fragments"),
        ("foreign_fragment_only", "is not present in the target Lance dataset"),
    ],
)
def test_rejects_invalid_row_coverage(tmp_path: Path, case: str, match: str) -> None:
    path = str(tmp_path / "table.lance")
    if case == "deleted_rowaddr":
        lance.write_dataset(
            _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
            path,
            max_rows_per_file=4,
        )
        lance.dataset(path).delete("id = 4")
        rowaddrs: list[int] = [0, 1, 3]
        values = [100, 200, 300]
    else:
        lance.write_dataset(
            _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
            path,
            max_rows_per_file=2,
        )
        raw = lance.dataset(path).to_table(with_row_address=True)
        base = cast("list[int]", raw["_rowaddr"].to_pylist())
        if case == "missing_row":
            rowaddrs = [base[0], base[2], base[3]]
            values = [100, 300, 400]
        elif case == "duplicate_rowaddr":
            rowaddrs = [base[0], base[0], base[2], base[3]]
            values = [100, 200, 300, 400]
        elif case == "foreign_fragment":
            rowaddrs = [base[0], base[1], base[2], 5 << 32]
            values = [100, 200, 300, 400]
        elif case == "unsigned_fragid":
            rowaddrs = [base[0], base[1], base[2], ((2**31) + 5) << 32]
            values = [100, 200, 300, 400]
        else:
            rowaddrs = [base[0], base[1], 5 << 32, (5 << 32) + 1]
            values = [100, 200, 300, 400]
    before_version = lance.dataset(path).version
    before_rows = lance.dataset(path).to_table().to_pylist()
    table = _table(
        {
            "_rowaddr": pa.array(rowaddrs, type=pa.uint64()),
            "value": pa.array(values, type=pa.int64()),
        }
    )

    with pytest.raises(RayTaskError, match=match):
        lr.update_columns_from_stream(path, ray.data.from_arrow(table))

    assert lance.dataset(path).version == before_version
    assert lance.dataset(path).to_table().to_pylist() == before_rows


def test_rejects_missing_fragment_coverage(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    sentinel = "SENTINEL_ACCESS_KEY"
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )
    raw = lance.dataset(path).to_table(with_row_address=True)
    table = _table(
        {
            "_rowaddr": pa.array(
                [raw["_rowaddr"][0].as_py(), raw["_rowaddr"][1].as_py()],
                type=pa.uint64(),
            ),
            "value": pa.array([100, 200], type=pa.int64()),
        }
    )
    ds = ray.data.from_arrow(table)
    assert ds.schema(fetch_if_missing=False) is not None

    with pytest.raises(ValueError, match="Missing fragment ids") as exc_info:
        lr.update_columns_from_stream(
            path,
            ds,
            storage_options={"access_key_id": sentinel},
        )

    message = str(exc_info.value)
    assert "Missing fragment ids: [1]" in message
    assert sentinel not in message
    assert path not in message
    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 10},
        {"id": 2, "value": 20},
        {"id": 3, "value": 30},
        {"id": 4, "value": 40},
    ]


@pytest.mark.parametrize(
    ("case", "expected_error", "match"),
    [
        (
            "wrong_rowaddr_type_driver",
            ValueError,
            "'_rowaddr' must have type uint64, got int64",
        ),
        (
            "no_columns_driver",
            ValueError,
            "at least one column to update",
        ),
        (
            "unknown_column_driver",
            ValueError,
            "not present in the target Lance dataset",
        ),
        (
            "wrong_rowaddr_type_lazy",
            RayTaskError,
            "'_rowaddr' must have type uint64, got int64",
        ),
        (
            "no_columns_lazy",
            RayTaskError,
            "at least one column to update",
        ),
        (
            "unknown_column_lazy",
            RayTaskError,
            "not present in the target Lance dataset",
        ),
        (
            "partial_struct",
            RayTaskError,
            "must be supplied whole",
        ),
        (
            "type_mismatch",
            RayTaskError,
            "Attempt to project field by different types: Int64 and Int32",
        ),
    ],
)
def test_rejects_invalid_schema_inputs(
    tmp_path: Path,
    case: str,
    expected_error: type[Exception],
    match: str,
) -> None:
    path = str(tmp_path / "table.lance")
    if case == "partial_struct":
        lance.write_dataset(
            _table(
                {
                    "id": [1, 2],
                    "s": pa.StructArray.from_arrays(
                        [pa.array([1, 2]), pa.array([3, 4])],
                        names=["a", "b"],
                    ),
                }
            ),
            path,
        )
        raw_addr = lance.dataset(path).to_table(with_row_address=True)["_rowaddr"]
        partial = pa.StructArray.from_arrays([pa.array([5, 6])], names=["a"])
        ds: Dataset = ray.data.from_arrow(_table({"_rowaddr": raw_addr, "s": partial}))
    else:
        lance.write_dataset(
            _table({"id": [1, 2], "value": [10, 20]}),
            path,
        )
        raw = lance.dataset(path).to_table(with_row_address=True)
        rowaddr = raw["_rowaddr"]
        if case == "wrong_rowaddr_type_driver":
            ds = ray.data.from_arrow(
                _table(
                    {
                        "_rowaddr": pc.cast(rowaddr, pa.int64()),
                        "value": pa.array([100, 200], type=pa.int64()),
                    }
                )
            )
        elif case == "no_columns_driver":
            ds = ray.data.from_arrow(_table({"_rowaddr": rowaddr}))
        elif case == "unknown_column_driver":
            ds = ray.data.from_arrow(
                _table(
                    {
                        "_rowaddr": rowaddr,
                        "bogus": pa.array([100, 200], type=pa.int64()),
                    }
                )
            )
        elif case == "wrong_rowaddr_type_lazy":
            ds = lr.read_lance(path, with_metadata=True).map_batches(
                lambda batch: pa.table(
                    {
                        "_rowaddr": pc.cast(batch["_rowaddr"], pa.int64()),
                        "value": batch["value"],
                    }
                ),
                batch_format="pyarrow",
            )
        elif case == "no_columns_lazy":
            ds = lr.read_lance(path, with_metadata=True).map_batches(
                lambda batch: pa.table({"_rowaddr": batch["_rowaddr"]}),
                batch_format="pyarrow",
            )
        elif case == "unknown_column_lazy":
            ds = lr.read_lance(path, with_metadata=True).map_batches(
                lambda batch: pa.table(
                    {
                        "_rowaddr": batch["_rowaddr"],
                        "bogus": batch["value"],
                    }
                ),
                batch_format="pyarrow",
            )
        else:
            assert case == "type_mismatch"
            ds = ray.data.from_arrow(
                _table(
                    {
                        "_rowaddr": rowaddr,
                        "value": pa.array([100, 200], type=pa.int32()),
                    }
                )
            )
    before_version = lance.dataset(path).version
    before_rows = lance.dataset(path).to_table().to_pylist()

    with pytest.raises(expected_error, match=match):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == before_version
    assert lance.dataset(path).to_table().to_pylist() == before_rows


def test_rejects_legacy_format(tmp_path: Path) -> None:
    path = str(tmp_path / "legacy.lance")
    lance.write_dataset(
        _table({"id": [1, 2], "value": [10, 20]}),
        path,
        data_storage_version="legacy",
    )
    raw = lance.dataset(path).to_table(with_row_address=True)
    table = _table(
        {
            "_rowaddr": raw["_rowaddr"],
            "value": pa.array([100, 200], type=pa.int64()),
        }
    )

    with pytest.raises(
        RayTaskError,
        match="not supported for fragment 0 in the legacy file format",
    ):
        lr.update_columns_from_stream(path, ray.data.from_arrow(table))

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 10},
        {"id": 2, "value": 20},
    ]


def test_blob_v2_logical_column_and_plain_binary_rejection(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "blob.lance")
    schema = pa.schema([pa.field("id", pa.int64()), blob_field("blob")])
    lance.write_dataset(
        _table(
            {"id": [1, 2], "blob": blob_array([b"a", b"bb"])},
            schema=schema,
        ),
        path,
        data_storage_version="2.2",
        max_rows_per_file=2,
    )
    raw = lance.dataset(path).to_table(with_row_address=True)
    logical_schema = pa.schema([pa.field("_rowaddr", pa.uint64()), blob_field("blob")])
    logical_table = _table(
        {
            "_rowaddr": raw["_rowaddr"],
            "blob": blob_array([b"x", b"zzz"]),
        },
        schema=logical_schema,
    )

    lr.update_columns_from_stream(path, ray.data.from_arrow(logical_table))

    updated = lance.dataset(path)
    assert updated.version == 2
    assert lr.read_lance(path).to_pandas()["blob"].tolist() == [b"x", b"zzz"]

    plain_binary = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: {
            "_rowaddr": batch["_rowaddr"],
            "blob": batch["blob"],
        },
        batch_format="pyarrow",
    )
    with pytest.raises(RayTaskError, match="incompatible fields"):
        lr.update_columns_from_stream(path, plain_binary)

    assert lance.dataset(path).version == 2
    assert lr.read_lance(path).to_pandas()["blob"].tolist() == [b"x", b"zzz"]


def test_read_version_conflict_no_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2, 3], "value": [10, 20, 30]}), path)
    ds = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        ),
        batch_format="pyarrow",
    )
    original_commit = lance.LanceDataset.commit
    commit_calls: list[tuple[Any, Any]] = []

    def delete_before_commit(*args: Any, **kwargs: Any) -> Any:
        commit_calls.append((kwargs.get("read_version"), kwargs.get("max_retries")))
        if len(commit_calls) == 1:
            lance.dataset(path).delete("id = 1")
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(
        lance.LanceDataset, "commit", staticmethod(delete_before_commit)
    )

    with pytest.raises(CommitConflictError):
        lr.update_columns_from_stream(path, ds, read_version=1)

    assert commit_calls == [(1, 0)]
    latest = lance.dataset(path)
    assert latest.version == 2
    assert latest.to_table().to_pylist() == [
        {"id": 2, "value": 20},
        {"id": 3, "value": 30},
    ]


def test_namespace_only_update_and_validation_errors(tmp_path: Path) -> None:
    namespace_properties = {"root": str(tmp_path / "namespace")}
    table_id = ["update_columns_stream_namespace"]
    data = _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]})
    lr.write_lance(
        ray.data.from_arrow(data),
        namespace_impl="dir",
        namespace_properties=namespace_properties,
        table_id=table_id,
        min_rows_per_file=1,
        max_rows_per_file=2,
    )
    ds = lr.read_lance(
        namespace_impl="dir",
        namespace_properties=namespace_properties,
        table_id=table_id,
        with_metadata=True,
    ).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 2),
            }
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(
        ds=ds,
        namespace_impl="dir",
        namespace_properties=namespace_properties,
        table_id=table_id,
    )

    result = (
        lr.read_lance(
            namespace_impl="dir",
            namespace_properties=namespace_properties,
            table_id=table_id,
        )
        .to_pandas()
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert result["value"].tolist() == [20, 40, 60, 80]

    path = str(tmp_path / "validation.lance")
    lance.write_dataset(data, path)
    ds_path = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 2),
            }
        ),
        batch_format="pyarrow",
    )
    with pytest.raises(ValueError, match="'ds' must be provided"):
        lr.update_columns_from_stream(path)
    for bad_batch_size in (0, -1):
        with pytest.raises(ValueError, match="positive integer"):
            lr.update_columns_from_stream(path, ds_path, batch_size=bad_batch_size)
    with pytest.raises(ValueError, match="Must provide either"):
        lr.update_columns_from_stream(ds=ds_path)
    with pytest.raises(ValueError, match="Cannot provide both"):
        lr.update_columns_from_stream(
            path, ds_path, namespace_impl="dir", table_id=["t"]
        )
    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table()["value"].to_pylist() == [10, 20, 30, 40]

    lance.dataset(path).delete("id > 0")
    empty_ds = ray.data.from_arrow(
        _table(
            {
                "_rowaddr": pa.array([], type=pa.uint64()),
                "value": pa.array([], type=pa.int64()),
            }
        )
    )
    with pytest.raises(ValueError, match="no live fragments"):
        lr.update_columns_from_stream(path, empty_ds)
    assert lance.dataset(path).version == 2
    assert lance.dataset(path).to_table().to_pylist() == []


def test_read_version_tag_uses_resolved_uri(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    main = lance.write_dataset(_table({"id": [0], "value": [10]}), path)
    branch = main.create_branch("feature")
    lance.write_dataset(
        _table({"id": [1], "value": [20]}),
        branch.uri,
        mode="append",
    )
    main = lance.write_dataset(
        _table({"id": [2], "value": [30]}),
        path,
        mode="append",
    )
    main.tags.create("selected", ("feature", main.version))
    ds = lr.read_lance(branch.uri, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {
                "_rowaddr": batch["_rowaddr"],
                "value": pc.multiply(batch["value"], 10),
            }
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(path, ds, read_version="selected")

    main_after = lance.dataset(path)
    branch_after = lance.dataset(branch.uri)
    assert main_after.version == 2
    assert main_after.to_table().to_pylist() == [
        {"id": 0, "value": 10},
        {"id": 2, "value": 30},
    ]
    assert branch_after.version == 3
    assert sorted(branch_after.to_table().to_pylist(), key=lambda row: row["id"]) == [
        {"id": 0, "value": 100},
        {"id": 1, "value": 200},
    ]


def test_namespace_managed_versioning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    properties = {
        "root": str(tmp_path / "namespace"),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    namespace = ln.connect("dir", properties)
    table_id = ["managed_update"]
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        namespace_client=namespace,
        table_id=table_id,
        max_rows_per_file=2,
    )
    assert namespace.describe_table(
        ln.DescribeTableRequest(id=table_id)
    ).managed_versioning
    before = namespace.list_table_versions(
        ln.ListTableVersionsRequest(id=table_id)
    ).versions

    captured: dict[str, Any] = {}
    original_commit = lance.LanceDataset.commit

    def capture_commit(*args: Any, **kwargs: Any) -> Any:
        captured["base_uri"] = args[0]
        captured["managed_versioning"] = kwargs.get(
            "namespace_client_managed_versioning"
        )
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(capture_commit))
    ds = lr.read_lance(
        namespace_impl="dir",
        namespace_properties=properties,
        table_id=table_id,
        with_metadata=True,
    ).map_batches(
        lambda batch: pa.table(
            {"_rowaddr": batch["_rowaddr"], "value": pc.multiply(batch["value"], 2)}
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(
        ds=ds,
        namespace_impl="dir",
        namespace_properties=properties,
        table_id=table_id,
    )

    assert captured["managed_versioning"] is True
    assert isinstance(captured["base_uri"], lance.LanceDataset)
    after = namespace.list_table_versions(
        ln.ListTableVersionsRequest(id=table_id)
    ).versions
    assert len(after) == len(before) + 1
    assert after[-1].version == before[-1].version + 1
    location = namespace.describe_table(ln.DescribeTableRequest(id=table_id)).location
    assert location is not None
    latest = lance.LanceDataset(
        location,
        namespace_client=namespace,
        table_id=table_id,
        namespace_client_managed_versioning=True,
    )
    assert latest.to_table()["value"].to_pylist() == [20, 40, 60, 80]


def test_managed_versioning_branch_tag(tmp_path: Path) -> None:
    properties = {
        "root": str(tmp_path / "namespace"),
        "manifest_enabled": "true",
        "table_version_tracking_enabled": "true",
    }
    namespace = ln.connect("dir", properties)
    table_id = ["managed_branch_update"]
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        namespace_client=namespace,
        table_id=table_id,
        max_rows_per_file=2,
    )
    namespace.create_table_branch(
        ln.CreateTableBranchRequest(id=table_id, name="feature")
    )
    namespace.create_table_tag(
        ln.CreateTableTagRequest(
            id=table_id, tag="selected", version=1, branch="feature"
        )
    )
    ds = lr.read_lance(
        namespace_impl="dir",
        namespace_properties=properties,
        table_id=table_id,
        dataset_options={"version": "selected"},
        with_metadata=True,
    ).map_batches(
        lambda batch: pa.table(
            {"_rowaddr": batch["_rowaddr"], "value": pc.multiply(batch["value"], 10)}
        ),
        batch_format="pyarrow",
    )

    lr.update_columns_from_stream(
        ds=ds,
        namespace_impl="dir",
        namespace_properties=properties,
        table_id=table_id,
        read_version="selected",
    )

    location = namespace.describe_table(ln.DescribeTableRequest(id=table_id)).location
    assert location is not None
    assert (
        namespace.describe_table_version(
            ln.DescribeTableVersionRequest(id=table_id, branch="feature")
        ).version.version
        == 2
    )
    branch = lance.LanceDataset(f"{location}/tree/feature")
    assert sorted(branch.to_table().to_pylist(), key=lambda row: row["id"]) == [
        {"id": 1, "value": 100},
        {"id": 2, "value": 200},
        {"id": 3, "value": 300},
        {"id": 4, "value": 400},
    ]
    main = lance.LanceDataset(location)
    assert main.to_table()["value"].to_pylist() == [10, 20, 30, 40]


def test_rejects_inconsistent_rewrite_columns(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )

    def mixed_columns(batch: Any) -> pa.Table:
        if batch["_fragid"][0].as_py() == 0:
            return pa.table(
                {
                    "_rowaddr": batch["_rowaddr"],
                    "value": pc.multiply(batch["value"], 10),
                }
            )
        return pa.table(
            {"_rowaddr": batch["_rowaddr"], "id": pc.multiply(batch["id"], 10)}
        )

    ds = lr.read_lance(path, with_metadata=True).map_batches(
        mixed_columns, batch_format="pyarrow"
    )
    assert ds.schema(fetch_if_missing=False) is None

    with pytest.raises(ValueError, match="same columns"):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 10},
        {"id": 2, "value": 20},
        {"id": 3, "value": 30},
        {"id": 4, "value": 40},
    ]


def test_old_ray_read_tasks_report_no_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2]}), path, max_rows_per_file=1)
    schemas: list[Any] = []

    class OldBlockMetadata:
        def __init__(
            self,
            *,
            num_rows: Any,
            schema: Any,
            input_files: Any,
            size_bytes: Any,
            exec_stats: Any,
        ) -> None:
            schemas.append(schema)
            self.num_rows = num_rows
            self.schema = schema
            self.input_files = input_files
            self.size_bytes = size_bytes
            self.exec_stats = exec_stats

    monkeypatch.setattr(
        "lance_ray.datasource.inspect",
        SimpleNamespace(
            signature=lambda _: SimpleNamespace(parameters={"schema": None})
        ),
    )
    monkeypatch.setattr("lance_ray.datasource.BlockMetadata", OldBlockMetadata)

    tasks = LanceDatasource(uri=path, with_metadata=True).get_read_tasks(2)
    assert len(tasks) == 2
    assert schemas == [None, None]


def test_read_fragments_decodes_high_fragment_id() -> None:
    high_rowaddr = ((2**31) + 5) << 32
    batch = pa.record_batch(
        [pa.array([high_rowaddr], type=pa.uint64())], names=["_rowaddr"]
    )

    class FakeScanner:
        def to_reader(self) -> list[pa.RecordBatch]:
            return [batch]

    class FakeDataset:
        schema = pa.schema([pa.field("id", pa.int64())])

        def get_fragment(self, fragment_id: int) -> int:
            return fragment_id

        def scanner(self, **kwargs: Any) -> FakeScanner:
            return FakeScanner()

    tables = list(
        _read_fragments([0], cast("Any", FakeDataset()), {}, with_metadata=True)
    )
    assert tables[0]["_fragid"].to_pylist() == [2**31 + 5]


@pytest.mark.parametrize("location", ["relative", "home"])
def test_relative_uri_uses_driver_location(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, location: str
) -> None:
    driver = tmp_path / "driver"
    driver.mkdir()
    lance.write_dataset(
        _table({"id": [1, 2], "value": [10, 20]}),
        driver / "events.lance",
        max_rows_per_file=1,
    )
    monkeypatch.chdir(driver)
    if location == "home":
        monkeypatch.setenv("HOME", str(driver))
        uri = "~/events.lance"
    else:
        uri = "./events.lance"
    captured: dict[str, Any] = {}

    def capture(*args: Any, **kwargs: Any) -> None:
        captured["uri"] = kwargs["uri"]

    monkeypatch.setattr("lance_ray.io._update_columns_from_stream", capture)

    lr.update_columns_from_stream(uri, lr.read_lance(uri, with_metadata=True))

    assert captured["uri"] == str(driver / "events.lance")


@pytest.mark.parametrize(
    ("ray_remote_args", "match"),
    [
        ({"batch_size": 4}, "map_batches-only"),
        ({"batch_format": "numpy"}, "map_batches-only"),
        ({"compute": None}, "map_batches-only"),
        ({"concurrency": 2}, "map_batches-only"),
        ({"fn_args": ()}, "map_batches-only"),
        ({"fn_kwargs": {}}, "map_batches-only"),
        ({"num_gpus": 1}, "cannot request GPUs"),
    ],
)
def test_rejects_invalid_ray_remote_args(
    tmp_path: Path, ray_remote_args: dict[str, Any], match: str
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2]}), path)
    ds = ray.data.from_arrow(_table({"id": [1, 2]}))

    with pytest.raises(ValueError, match=match):
        lr.update_columns_from_stream(path, ds, ray_remote_args=ray_remote_args)

    assert lance.dataset(path).version == 1


def test_rejects_bool_batch_size(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2]}), path)
    ds = ray.data.from_arrow(_table({"id": [1, 2]}))

    with pytest.raises(ValueError, match="positive integer"):
        lr.update_columns_from_stream(path, ds, batch_size=True)


def test_concurrent_append_survives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]}),
        path,
        max_rows_per_file=2,
    )
    ds = lr.read_lance(path, with_metadata=True).map_batches(
        lambda batch: pa.table(
            {"_rowaddr": batch["_rowaddr"], "value": pc.multiply(batch["value"], 10)}
        ),
        batch_format="pyarrow",
    )
    original_commit = lance.LanceDataset.commit
    commit_calls: list[Any] = []

    def append_before_commit(*args: Any, **kwargs: Any) -> Any:
        commit_calls.append(kwargs.get("read_version"))
        if len(commit_calls) == 1:
            lance.write_dataset(_table({"id": [9], "value": [90]}), path, mode="append")
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(
        lance.LanceDataset, "commit", staticmethod(append_before_commit)
    )

    lr.update_columns_from_stream(path, ds)

    assert commit_calls == [1]
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": 1, "value": 100},
        {"id": 2, "value": 200},
        {"id": 3, "value": 300},
        {"id": 4, "value": 400},
        {"id": 9, "value": 90},
    ]


def _pandas_rowaddr_ds(rowaddr: Any, values: list[int]) -> Dataset:
    return ray.data.from_pandas(pd.DataFrame({"_rowaddr": rowaddr, "value": values}))


def _object_uint64_series(addresses: list[int]) -> Any:
    return pd.Series([np.uint64(addr) for addr in addresses], dtype=object)


def test_accepts_pandas_object_uint64_rowaddr(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(
        _table({"id": [1, 2], "value": [10, 20]}), path, max_rows_per_file=1
    )
    addresses = cast(
        "list[int]",
        lance.dataset(path).to_table(with_row_address=True)["_rowaddr"].to_pylist(),
    )
    ds = _pandas_rowaddr_ds(_object_uint64_series(addresses), [100, 200])
    schema = ds.schema(fetch_if_missing=False)
    assert schema is not None
    assert schema.types[schema.names.index("_rowaddr")] is object

    lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 2
    assert lance.dataset(path).to_table()["value"].to_pylist() == [100, 200]


@pytest.mark.parametrize("dtype", ["UInt64", "arrow"])
def test_accepts_pandas_extension_uint64_rowaddr(tmp_path: Path, dtype: str) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    addresses = cast(
        "list[int]",
        lance.dataset(path).to_table(with_row_address=True)["_rowaddr"].to_pylist(),
    )
    if dtype == "UInt64":
        series = pd.Series(addresses, dtype="UInt64")
    else:
        series = pd.Series(addresses, dtype=pd.ArrowDtype(pa.uint64()))
    ds = _pandas_rowaddr_ds(series, [100, 200])
    schema = ds.schema(fetch_if_missing=False)
    assert schema is not None
    assert schema.types[schema.names.index("_rowaddr")] in (None, pa.uint64())

    lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 2
    assert lance.dataset(path).to_table()["value"].to_pylist() == [100, 200]


def test_accepts_unmapped_schema_types_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    addresses = cast(
        "list[int]",
        lance.dataset(path).to_table(with_row_address=True)["_rowaddr"].to_pylist(),
    )
    ds = _pandas_rowaddr_ds(_object_uint64_series(addresses), [100, 200])
    monkeypatch.setattr(
        ray.data.dataset.Schema, "types", property(lambda _: [None, pa.int64()])
    )
    schema = ds.schema(fetch_if_missing=False)
    assert schema is not None
    assert schema.types[schema.names.index("_rowaddr")] is None

    lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 2
    assert lance.dataset(path).to_table()["value"].to_pylist() == [100, 200]


def test_rejects_pandas_object_non_uint64_in_worker(tmp_path: Path) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    addresses = cast(
        "list[int]",
        lance.dataset(path).to_table(with_row_address=True)["_rowaddr"].to_pylist(),
    )
    ds = _pandas_rowaddr_ds(
        pd.Series([int(addr) for addr in addresses], dtype=object), [100, 200]
    )
    schema = ds.schema(fetch_if_missing=False)
    assert schema is not None
    assert schema.types[schema.names.index("_rowaddr")] is object

    with pytest.raises(
        RayTaskError, match="'_rowaddr' must have type uint64, got int64"
    ):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table()["value"].to_pylist() == [10, 20]


@pytest.mark.parametrize(
    ("case", "match"),
    [
        ("no_columns", "at least one column to update"),
        ("unknown_column", "not present in the target Lance dataset"),
    ],
)
def test_pandas_known_schema_name_checks_still_apply(
    tmp_path: Path, case: str, match: str
) -> None:
    path = str(tmp_path / "table.lance")
    lance.write_dataset(_table({"id": [1, 2], "value": [10, 20]}), path)
    addresses = cast(
        "list[int]",
        lance.dataset(path).to_table(with_row_address=True)["_rowaddr"].to_pylist(),
    )
    columns: dict[str, Any] = {"_rowaddr": _object_uint64_series(addresses)}
    if case == "unknown_column":
        columns["bogus"] = [100, 200]
    ds = ray.data.from_pandas(pd.DataFrame(columns))
    schema = ds.schema(fetch_if_missing=False)
    assert schema is not None

    with pytest.raises(ValueError, match=match):
        lr.update_columns_from_stream(path, ds)

    assert lance.dataset(path).version == 1
    assert lance.dataset(path).to_table()["value"].to_pylist() == [10, 20]


def test_derive_fragid_decodes_high_fragment_id() -> None:
    high_rowaddr = ((2**31) + 5) << 32
    batch = pa.table({"_rowaddr": pa.array([high_rowaddr], type=pa.uint64())})

    result = _derive_fragid_from_rowaddr(batch)

    assert result["_fragid"].to_pylist() == [2**31 + 5]
