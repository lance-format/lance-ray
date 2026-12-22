"""Validate positional column merge inputs against live physical row addresses."""

from pathlib import Path
from typing import Any

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
import ray
from lance.namespace import RestAdapter
from lance_ray._rowaddr import addresses_match_fragment, with_fragment_ids

import pandas as pd


@pytest.mark.parametrize("tolerance,full", [(1, False), (-1, True)])
def test_merge_rejects_skipped_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tolerance: int, full: bool
) -> None:
    path = str(tmp_path / "t")
    dataset = lance.write_dataset(
        pa.table({"id": range(32)}), path, max_rows_per_file=4
    )
    blocks: list[pa.Table | bytes] = []
    for fid in range(8):
        offsets = [0, 0, 2, 3] if fid == 3 else range(4)
        block = pa.table(
            {"_rowaddr": [(fid << 32) + i for i in offsets], "value": range(4)}
        )
        if not full:
            block = block.append_column("_fragid", pa.array([fid] * 4))
        blocks.append(block)

    context = ray.data.DataContext.get_current()
    with monkeypatch.context() as patch:
        patch.setattr(context, "max_errored_blocks", tolerance)
        source = ray.data.from_arrow(blocks)
    assert context.max_errored_blocks == 0
    with pytest.raises(ValueError, match="max_errored_blocks"):
        lr.merge_columns_from(path, source, require_full_coverage=full)
    assert source.context.max_errored_blocks == tolerance
    fresh = lance.dataset(path)
    assert fresh.version == dataset.version and fresh.schema.names == ["id"]


def test_add_columns_from_rejects_skipped_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "t")
    dataset = lance.write_dataset(pa.table({"id": [0, 1]}), path)
    monkeypatch.setattr(ray.data.DataContext.get_current(), "max_errored_blocks", 1)
    with pytest.raises(ValueError, match="max_errored_blocks"):
        lr.add_columns_from(path, transform=lambda batch: {"value": batch["id"]})
    fresh = lance.dataset(path)
    assert fresh.version == dataset.version and fresh.schema.names == ["id"]


def test_merge_omitted_fragment_with_strict_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "t")
    lance.write_dataset(pa.table({"id": range(4)}), path, max_rows_per_file=2)
    calls = tmp_path / "calls"

    def transform(batch: pa.Table) -> pa.Table:
        with calls.open("a") as log:
            print(batch.num_rows, file=log)
        return batch.append_column("value", pa.array([11, 10]))

    rows = ray.data.from_arrow(pa.table({"_rowaddr": [1, 0]}))
    source = rows.map_batches(transform, batch_format="pyarrow")  # type: ignore[arg-type]
    context = ray.data.DataContext.get_current()
    monkeypatch.setattr(context, "max_errored_blocks", 1)
    lr.merge_columns_from(path, source, require_full_coverage=False)
    assert lance.dataset(path).to_table()["value"].to_pylist() == [10, 11, None, None]
    assert context.max_errored_blocks == 1
    assert calls.read_text().splitlines() == ["2"]


@pytest.mark.parametrize(
    "case",
    [
        "duplicate",
        "partial",
        "deleted",
        "wrong_fragment",
        "unknown_fragment",
        "null_group",
        "fractional",
    ],
)
def test_reject_misaligned_managed_merge(tmp_path: Path, case: str) -> None:
    with RestAdapter(
        "dir", {"root": str(tmp_path), "table_version_tracking_enabled": "true"}, port=0
    ) as server:
        props = {"uri": f"http://127.0.0.1:{server.port}"}
        client = ln.connect("rest", props)
        rows = 8 if case in ("partial", "wrong_fragment") else 4
        dataset = lance.write_dataset(
            pa.table({"id": range(rows)}),
            max_rows_per_file=4,
            namespace_client=client,
            table_id=["t"],
        )
        assert client.describe_table(
            ln.DescribeTableRequest(id=["t"])
        ).managed_versioning
        addresses = [0, 0, 2, 3]
        data: dict[str, Any] = {}
        if case == "deleted":
            dataset.delete("id = 1")
            addresses = [0, 1, 3]  # Substitutes a deleted row for live row 2.
        elif case == "wrong_fragment":
            addresses = [(1 << 32) + i for i in range(4)]
            data["_fragid"] = [0] * 4
        elif case == "unknown_fragment":
            addresses = [(1 << 32) + i for i in range(4)]
        elif case == "null_group":
            addresses = [0, 1, 2, 3, 0]
            data["_fragid"] = [0, 0, 0, 0, None]
        data["_rowaddr"] = pa.array(addresses, type=pa.uint64())
        if case == "fractional":
            data["_fragid"] = [0] * 4
            data["_rowaddr"] = [0.0, 1.5, 2.0, 3.0]
        data["extra"] = range(len(addresses))
        before = dataset.version
        with pytest.raises(ValueError, match="_rowaddr|_fragid"):
            lr.merge_columns_from(
                ds=ray.data.from_arrow(pa.table(data)),
                namespace_impl="rest",
                namespace_properties=props,
                table_id=["t"],
                require_full_coverage=case not in ("partial", "wrong_fragment"),
            )
        fresh = lance.dataset(
            namespace_client=ln.connect("rest", props), table_id=["t"]
        )
        assert fresh.version == before and fresh.schema.names == ["id"]
        assert lance.dataset(dataset.uri).version == before


def test_merge_shuffled_live_addresses(tmp_path: Path) -> None:
    path = str(tmp_path / "t.lance")
    dataset = lance.write_dataset(
        pa.table({"id": range(8)}),
        path,
        max_rows_per_file=4,
        enable_stable_row_ids=True,
    )
    dataset.delete("id = 5")
    rows = dataset.to_table(columns=["id"], with_row_address=True).to_pylist()
    assert rows[-1]["_rowaddr"] == (1 << 32) + 3
    shuffled = pa.table(
        {
            "_rowaddr": pa.array(
                [row["_rowaddr"] for row in reversed(rows)], pa.int64()
            ),
            "value": [row["id"] + 100 for row in reversed(rows)],
        }
    )
    lr.merge_columns_from(path, ray.data.from_arrow(shuffled), batch_size=2)
    assert lance.dataset(path).to_table().to_pylist() == [
        {"id": i, "value": i + 100} for i in (0, 1, 2, 3, 4, 6, 7)
    ]


def test_dense_address_check_without_scanning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fragment = lance.write_dataset(
        pa.table({"id": range(4)}), tmp_path / "t"
    ).get_fragments()[0]

    def unexpected_scan(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Dense address checks must not scan the fragment")

    monkeypatch.setattr(type(fragment), "to_batches", unexpected_scan)
    cases: list[tuple[list[list[int | None]], bool]] = [
        ([[0, 1], [2, 3]], True),
        ([[0, 1], [1, 3]], False),
        ([[0, 1], [2, 4]], False),
        ([[-1, 1], [2, 3]], False),
        ([[0, 1], [3, None]], False),
    ]
    for chunks, expected in cases:
        assert (
            addresses_match_fragment(
                fragment, pa.chunked_array(chunks, type=pa.int64()), 2
            )
            is expected
        )


def test_unsigned_fragment_id_derivation() -> None:
    batch = pa.table({"_rowaddr": pa.array([1 << 63, (1 << 64) - 1], pa.uint64())})
    assert with_fragment_ids(batch).column("_fragid").to_pylist() == [
        1 << 31,
        (1 << 32) - 1,
    ]


@pytest.mark.parametrize("supply_fragment_id", [False, True])
def test_merge_pandas_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, supply_fragment_id: bool
) -> None:
    path = str(tmp_path / "t")
    lance.write_dataset(pa.table({"id": [0, 1]}), path)
    monkeypatch.setattr(ray.data.DataContext.get_current(), "enable_pandas_block", True)
    frame = pd.DataFrame(
        {"_rowaddr": pd.Series([1, 0], dtype=object), "value": [11, 10]}
    )
    if supply_fragment_id:
        frame["_fragid"] = [0, 0]
    source = ray.data.from_pandas(frame)
    assert not isinstance(source.schema().base_schema, pa.Schema)
    lr.merge_columns_from(path, source)
    assert lance.dataset(path).to_table().column("value").to_pylist() == [10, 11]
