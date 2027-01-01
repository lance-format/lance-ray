"""Blob v2 integration tests for lance-ray.

These tests verify that:

- lance-ray can read datasets that use the blob v2 extension type
  (``lance.blob.v2``) and exposes them to Ray as LargeBinary bytes.
- Projection and filtering on blob v2 columns work as expected.
- Underlying ``LanceDataset.take_blobs`` supports both ``ids`` and
  ``indices`` selectors for blob v2 columns.
- ``target_bases`` controls which registered base path receives appended
  fragment data.
- ``allow_external_blob_outside_bases`` permits external blob URIs that
  do not fall under any registered base path.
"""

from __future__ import annotations

import inspect
import sys
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
import ray
from ray.exceptions import RayTaskError

from _utils import (
    fragment_write_options_skip_reason,
    missing_fragment_write_options,
    to_numpy_backed,
)

# Prefer the local Lance Python package when running in a monorepo layout
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "lance" / "python" / "python")
)

lance = pytest.importorskip("lance")

try:
    from lance import Blob, DatasetBasePath, blob_array, blob_field
except Exception:  # pragma: no cover - guarded by importorskip
    pytest.skip(
        "blob v2 API is not available in this Lance build", allow_module_level=True
    )

import lance_ray.io as lr  # noqa: E402
from lance_ray.datasink import LanceFragmentCommitter  # noqa: E402
from lance_ray.datasource import (  # noqa: E402
    _is_blob_field,
    _read_blob_range_values,
    _read_fragments,
    _resolve_blob_range_plan,
)
from lance_ray.fragment import LanceFragmentWriter  # noqa: E402


@pytest.mark.parametrize("declared_schema", [False, True])
def test_add_columns_blob_payloads(tmp_path: Path, declared_schema: bool) -> None:
    table, inline, external, external_base, external_path = _build_blob_v2_table(
        tmp_path
    )
    empty = pa.table({"id": [4], "blob": blob_array([b""])}, schema=table.schema)
    rows = pa.concat_tables([table, empty, table, empty])
    path = tmp_path / "enrichment.lance"
    source = lance.write_dataset(
        rows,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        initial_bases=_initial_bases(external_base),
        max_rows_per_file=4,
    )
    source.delete("id = 1 AND _rowaddr < 4")
    before = source.to_table(
        columns=["id", "blob"], with_row_id=True, with_row_address=True
    )
    fields: list[pa.Field[Any]] = [
        pa.field("observed", pa.large_binary()),
        pa.field("seen_id", pa.uint64()),
    ]
    schema = pa.schema(fields)

    def enrich(batch: pa.RecordBatch) -> pa.RecordBatch:
        if not 0 < batch.num_rows <= 2:
            raise ValueError("Expected one or two rows per transform batch")
        if not pa.types.is_large_binary(batch.column("blob").type):
            raise TypeError("Expected large_binary Blob payloads")
        return pa.RecordBatch.from_arrays(
            [batch.column("blob"), batch.column("_rowid")], schema=schema
        )

    transform = (
        lance.batch_udf(output_schema=schema)(enrich) if declared_schema else enrich
    )
    lr.add_columns(
        str(path),
        transform=transform,
        read_columns=["blob", "_rowid", "_rowaddr"],
        concurrency=2,
        batch_size=2,
    )
    updated = lance.dataset(path)
    assert updated.version == source.version + 1
    assert updated.to_table(
        columns=["id", "blob"], with_row_id=True, with_row_address=True
    ).equals(before)
    data = updated.to_table(columns=["observed", "seen_id"])
    assert data["observed"].to_pylist() == [
        external,
        None,
        b"",
        inline,
        external,
        None,
        b"",
    ]
    assert data["seen_id"].to_pylist() == before["_rowid"].to_pylist()
    assert external_path.read_bytes() == external


@pytest.mark.parametrize(
    "columns", [None, ["*"], ["info.blob"], ["info.label"], ["_rowoffset", "info.blob"]]
)
def test_add_columns_nested_blob_projection(
    tmp_path: Path, columns: list[str] | None
) -> None:
    import pandas as pd

    info = pa.StructArray.from_arrays(
        [blob_array([b"ab", b"", None]), pa.array(["abc", "", "abcde"])],
        names=["blob", "label"],
    )
    path = str(tmp_path / "nested.lance")
    lance.write_dataset(pa.table({"info": info}), path, data_storage_version="2.2")
    scalar_only = columns == ["info.label"]

    def lengths(batch: pa.RecordBatch) -> pd.DataFrame:
        values = batch.column(batch.num_columns - 1)
        if isinstance(values, pa.StructArray):
            values = values.field("label" if scalar_only else "blob")
        return pd.DataFrame(
            {
                "length": pd.array(
                    [len(x) if x is not None else None for x in values.to_pylist()],
                    dtype="Int64",
                )
            }
        )

    udf = lance.batch_udf(output_schema=pa.schema([("length", pa.int64())]))(lengths)
    lr.add_columns(
        path, transform=udf, read_columns=columns, concurrency=1, batch_size=2
    )
    assert lance.dataset(path).to_table(columns=["length"])["length"].to_pylist() == (
        [3, 0, 5] if scalar_only else [2, 0, None]
    )


@pytest.mark.parametrize("invalid", ["row_count", "schema"])
def test_add_columns_blob_invalid_output_preserves_snapshot(
    tmp_path: Path, invalid: str
) -> None:
    path = str(tmp_path / "invalid.lance")
    source = lance.write_dataset(
        pa.table({"blob": blob_array([b"a", b"b", b"c"])}),
        path,
        data_storage_version="2.2",
    )
    schema = pa.schema([("total", pa.int64())])

    def invalid_output(batch: pa.RecordBatch) -> pa.RecordBatch:
        if batch.num_rows == 2:
            return pa.record_batch({"total": [1, 2]})
        if invalid == "row_count":
            return pa.record_batch({"total": pa.array([], type=pa.int64())})
        return pa.record_batch({"total": ["bad"] * batch.num_rows})

    udf = lance.batch_udf(output_schema=schema)(invalid_output)
    with pytest.raises(
        RuntimeError, match="one row" if invalid == "row_count" else "schema"
    ):
        lr.add_columns(path, transform=udf, concurrency=1, batch_size=2)
    assert lance.dataset(path).version == source.version
    assert lance.dataset(path).schema == source.schema


def _build_blob_v2_table(
    tmp_path: Path,
) -> tuple[pa.Table, bytes, bytes, Path, Path]:
    """Construct a small blob v2 table for testing.

    Returns the table, inline payload bytes, external payload bytes, the
    external base path, and the path to the external blob file.
    """

    inline_payload = b"inline-bytes"
    external_payload = b"external-bytes"
    external_base = tmp_path / "external_base"
    external_base.mkdir()
    external_path = external_base / "external_blob.bin"
    external_path.write_bytes(external_payload)

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob"),
        ]
    )

    sig = inspect.signature(Blob.from_uri)
    blob_kwargs: dict[str, Any] = {}
    if "position" in sig.parameters and "size" in sig.parameters:
        blob_kwargs = {"position": 0, "size": len(external_payload)}

    table = pa.table(
        {
            "id": [1, 2, 3],
            "blob": blob_array(
                [
                    inline_payload,
                    Blob.from_uri(
                        external_path.as_uri(),
                        **blob_kwargs,
                    ),
                    None,
                ]
            ),
        },
        schema=schema,
    )
    return table, inline_payload, external_payload, external_base, external_path


def _initial_bases(external_base: Path) -> list[DatasetBasePath]:
    return [
        DatasetBasePath(
            external_base.as_uri(),
            name="external_blob_base",
            is_dataset_root=False,
            id=1,
        )
    ]


def _build_external_only_blob_v2_table(
    tmp_path: Path,
    filename: str,
    payload: bytes = b"hello",
) -> tuple[pa.Table, bytes, Path]:
    blob_path = tmp_path / filename
    blob_path.write_bytes(payload)

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob"),
        ]
    )

    sig = inspect.signature(Blob.from_uri)
    blob_kwargs: dict[str, Any] = {}
    if "position" in sig.parameters and "size" in sig.parameters:
        blob_kwargs = {"position": 0, "size": len(payload)}

    table = pa.table(
        {
            "id": [1],
            "blob": blob_array([Blob.from_uri(blob_path.as_uri(), **blob_kwargs)]),
        },
        schema=schema,
    )
    return table, payload, blob_path


def test_blob_v2_roundtrip_with_projection_and_filter(tmp_path: Path) -> None:
    """Round-trip blob v2 columns through write_lance/read_lance.

    The Ray-facing schema should expose blob v2 columns as LargeBinary bytes,
    and projection/filter should not break blob reconstruction.
    """

    table, inline_payload, external_payload, external_base, _ = _build_blob_v2_table(
        tmp_path
    )
    path = tmp_path / "blob_v2_roundtrip.lance"

    ds_ray = ray.data.from_arrow(table)
    lr.write_lance(
        ds_ray,
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        initial_bases=_initial_bases(external_base),
    )

    # Full read: expect bytes + None in id order
    try:
        df = (
            lr.read_lance(str(path))
            .to_pandas()
            .pipe(to_numpy_backed)
            .sort_values("id")
            .reset_index(drop=True)
        )
    except RayTaskError as exc:  # pragma: no cover - guarded by Lance version
        # Older Lance builds may not be able to decode experimental blob v2
        # files written with data_storage_version="2.2".
        msg = str(exc)
        if "Packed struct fixed child exceeds row bounds" in msg:
            pytest.skip(
                "Current Lance build cannot decode blob v2 packed encoding; "
                "skipping blob v2 roundtrip test.",
            )
        raise
    assert df["blob"].tolist() == [inline_payload, external_payload, None]

    # Projection + filter on the blob column
    df_proj = (
        lr.read_lance(str(path), columns=["blob"], filter="id >= 2")
        .to_pandas()
        .pipe(to_numpy_backed)
        .reset_index(drop=True)
    )
    assert df_proj.columns.tolist() == ["blob"]
    assert df_proj["blob"].tolist() == [external_payload, None]


@pytest.mark.parametrize("with_metadata", [False, True])
@pytest.mark.parametrize(
    "scanner_options",
    [
        {"with_row_id": True},
        {"columns": ["_rowid", "blob", "id"]},
        {"columns": {"_rowid": "0", "blob": "blob", "id": "id", "__rowid": "id"}},
        {"columns": {"rid": "_rowid", "blob": "blob", "id": "id"}},
    ],
)
def test_blob_v2_read_row_ids(
    tmp_path: Path, scanner_options: dict[str, Any], with_metadata: bool
) -> None:
    payloads = [b"first", None, b"third", b"fourth"]
    table = pa.table(
        {"id": range(len(payloads)), "blob": blob_array(payloads)},
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("blob")]),
    )
    path = str(tmp_path / "stable.lance")
    ds = lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )
    expected = ds.to_table(with_row_address=with_metadata, **scanner_options)
    expected_rows = expected.to_pylist()
    for row in expected_rows:
        row["blob"] = payloads[row["id"]]
        if with_metadata:
            row["_fragid"] = row["_rowaddr"] >> 32

    rows = lr.read_lance(
        path, scanner_options=scanner_options, with_metadata=with_metadata
    ).take_all()
    assert list(rows[0]) == list(expected_rows[0])
    assert sorted(rows, key=lambda row: row["id"]) == expected_rows


def test_blob_v2_read_aliased_blob_column(tmp_path: Path) -> None:
    """An expression alias exposes blob bytes, not struct descriptors."""
    payloads = [b"first", None, b"third"]
    table = pa.table(
        {"id": range(len(payloads)), "blob": blob_array(payloads)},
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("blob")]),
    )
    path = str(tmp_path / "aliased.lance")
    ds = lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )
    scanner_options = {"columns": {"payload": "blob", "id": "id"}}

    rows = lr.read_lance(path, scanner_options=scanner_options).take_all()
    assert sorted(rows, key=lambda row: row["id"]) == [
        {"payload": payload, "id": i} for i, payload in enumerate(payloads)
    ]

    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    for block in _read_fragments(fragment_ids, ds, scanner_options):
        field = block.schema.field("payload")
        assert field.type == pa.large_binary()
        assert field.metadata is None


@pytest.mark.parametrize("with_metadata", [False, True])
def test_blob_v2_read_preserves_empty_and_null(
    tmp_path: Path, with_metadata: bool
) -> None:
    """Empty blobs stay empty bytes and null blobs stay null."""
    payloads = [b"", None, b"third", b""]
    table = pa.table(
        {"id": range(len(payloads)), "blob": blob_array(payloads)},
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("blob")]),
    )
    path = str(tmp_path / "empty.lance")
    lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )

    rows = lr.read_lance(path, with_metadata=with_metadata).take_all()
    assert {row["id"]: row["blob"] for row in rows} == dict(enumerate(payloads))


def test_read_fragments_preserves_named_extension_metadata(tmp_path: Path) -> None:
    """Only the unnamed Blob v2 marker is normalized away."""

    class NamedBinary(pa.ExtensionType):
        def __init__(self) -> None:
            super().__init__(pa.large_binary(), "lance_ray.test.named_binary")

        def __arrow_ext_serialize__(self) -> bytes:
            return b'{"crs":"EPSG:4326"}'

        @classmethod
        def __arrow_ext_deserialize__(
            cls, storage_type: pa.DataType, serialized: bytes
        ) -> NamedBinary:
            return cls()

    ext = NamedBinary()
    # pyarrow-stubs types register_extension_type as PyExtensionType only.
    pa.register_extension_type(cast(Any, ext))
    try:
        array = pa.ExtensionArray.from_storage(
            ext, pa.array([b"a", b"b"], type=pa.large_binary())
        )
        ds = lance.write_dataset(
            pa.table({"ext": array}), str(tmp_path / "extension.lance")
        )
    finally:
        pa.unregister_extension_type("lance_ray.test.named_binary")

    field = ds.schema.field("ext")
    assert field.type == pa.large_binary()
    assert field.metadata is not None
    assert field.metadata[b"ARROW:extension:name"] == b"lance_ray.test.named_binary"

    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    blocks = list(_read_fragments(fragment_ids, ds, {}))
    assert [block.schema.field("ext").metadata for block in blocks] == [field.metadata]


def test_is_blob_field_classifies_v2_and_legacy(tmp_path: Path) -> None:
    legacy_field = pa.field(
        "blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
    )
    assert _is_blob_field(blob_field("blob")) == "v2"
    assert _is_blob_field(legacy_field) == "legacy"
    assert _is_blob_field(pa.field("raw", pa.large_binary())) is None
    assert _is_blob_field(pa.field("id", pa.int64())) is None

    fields: list[pa.Field[Any]] = [legacy_field, pa.field("id", pa.int64())]
    schema = pa.schema(fields)
    table = pa.table(
        [
            pa.array([b"foo", b"", None], type=pa.large_binary()),
            pa.array([0, 1, 2], pa.int64()),
        ],
        schema=schema,
    )
    ds = lance.write_dataset(
        table, str(tmp_path / "legacy.lance"), schema=schema, data_storage_version="2.1"
    )
    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    blocks = list(_read_fragments(fragment_ids, ds, {}))
    assert [
        value for block in blocks for value in block.column("blob").to_pylist()
    ] == [
        b"foo",
        b"",
        None,
    ]
    assert blocks[0].schema.field("blob").metadata == {b"lance-encoding:blob": b"true"}


def test_blob_v2_take_blobs_ids_and_indices(tmp_path: Path) -> None:
    """Validate blob v2 take_blobs semantics for ids and indices selectors.

    The bytes read via ``take_blobs`` should match what lance-ray exposes
    through ``read_lance`` for non-null rows.
    """

    table, inline_payload, external_payload, external_base, _ = _build_blob_v2_table(
        tmp_path
    )
    path = tmp_path / "blob_v2_take_blobs.lance"

    write_sig = inspect.signature(lance.write_dataset)
    write_kwargs: dict[str, object] = {"data_storage_version": "2.2"}
    write_kwargs["initial_bases"] = _initial_bases(external_base)
    if "allow_external_blob_outside_bases" in write_sig.parameters:
        write_kwargs["allow_external_blob_outside_bases"] = True

    ds = lance.write_dataset(
        table,
        path,
        **write_kwargs,
    )

    expected = [inline_payload, external_payload]

    # indices selector
    blobs_by_indices = ds.take_blobs("blob", indices=[0, 1])
    values_by_indices: list[bytes] = []
    for bf in blobs_by_indices:
        with bf as f:
            values_by_indices.append(f.read())
    assert values_by_indices == expected

    # ids selector (row ids are stable within a snapshot)
    row_ids = ds.to_table(columns=[], with_row_id=True).column("_rowid").to_pylist()
    blobs_by_ids = ds.take_blobs("blob", ids=row_ids[:2])
    values_by_ids: list[bytes] = []
    for bf in blobs_by_ids:
        with bf as f:
            values_by_ids.append(f.read())
    assert values_by_ids == expected


@pytest.mark.skipif(
    bool(
        missing_fragment_write_options(
            "external_blob_mode",
            "allow_external_blob_outside_bases",
        )
    ),
    reason=fragment_write_options_skip_reason(
        "external_blob_mode",
        "allow_external_blob_outside_bases",
    ),
)
def test_blob_v2_reference_outside_bases_write_lance(tmp_path: Path) -> None:
    """write_lance can opt into absolute external blob references."""
    table, payload, _ = _build_external_only_blob_v2_table(
        tmp_path,
        "external_reference.bin",
    )
    path = tmp_path / "blob_v2_external_reference.lance"

    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        external_blob_mode="reference",
        allow_external_blob_outside_bases=True,
    )

    df = lr.read_lance(str(path)).to_pandas().sort_values("id").reset_index(drop=True)
    assert df["blob"].tolist() == [payload]


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.skipif(
    bool(
        missing_fragment_write_options(
            "external_blob_mode",
            "allow_external_blob_outside_bases",
        )
    ),
    reason=fragment_write_options_skip_reason(
        "external_blob_mode",
        "allow_external_blob_outside_bases",
    ),
)
def test_blob_v2_external_blob_ingest_write_lance(
    tmp_path: Path,
    stream: bool,
) -> None:
    """write_lance can ingest external blobs into Lance-managed storage."""
    table, payload, blob_path = _build_external_only_blob_v2_table(
        tmp_path,
        f"external_ingest_{stream}.bin",
    )
    path = tmp_path / f"blob_v2_external_ingest_{stream}.lance"

    stream_kwargs: dict[str, Any] = {"stream": stream}
    if stream:
        stream_kwargs["batch_size"] = 1

    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        external_blob_mode="ingest",
        **stream_kwargs,
    )

    blob_path.unlink()

    df = lr.read_lance(str(path)).to_pandas().sort_values("id").reset_index(drop=True)
    assert df["blob"].tolist() == [payload]


@pytest.mark.skipif(
    bool(
        missing_fragment_write_options(
            "external_blob_mode",
            "allow_external_blob_outside_bases",
        )
    ),
    reason=fragment_write_options_skip_reason(
        "external_blob_mode",
        "allow_external_blob_outside_bases",
    ),
)
def test_blob_v2_reference_outside_bases_manual_fragment_writer(
    tmp_path: Path,
) -> None:
    """Manual fragment writes can opt into base-outside external references."""
    table, payload, _ = _build_external_only_blob_v2_table(
        tmp_path,
        "manual_external_reference.bin",
    )
    path = tmp_path / "blob_v2_manual_external_reference.lance"

    (
        ray.data.from_arrow(table)
        .map_batches(
            LanceFragmentWriter(
                str(path),
                schema=table.schema,
                data_storage_version="2.2",
                external_blob_mode="reference",
                allow_external_blob_outside_bases=True,
            ),
            batch_size=1,
            batch_format="pyarrow",
        )
        .write_datasink(LanceFragmentCommitter(str(path)))
    )

    df = lr.read_lance(str(path)).to_pandas().sort_values("id").reset_index(drop=True)
    assert df["blob"].tolist() == [payload]


@pytest.mark.skipif(
    bool(missing_fragment_write_options("base_store_params")),
    reason=fragment_write_options_skip_reason("base_store_params"),
)
def test_blob_v2_reference_multi_base_all_lance_ray_paths(tmp_path: Path) -> None:
    """Read/write BlobV2 references through all Lance-Ray base-store paths."""
    table, inline_payload, external_payload, external_base, _ = _build_blob_v2_table(
        tmp_path
    )
    base_store_params: dict[str, dict[str, Any]] = {external_base.as_uri(): {}}
    initial_bases = _initial_bases(external_base)

    # Non-streaming write_lance + full/projection/filter/fragment reads.
    path = tmp_path / "blob_v2_multi_base_non_stream.lance"
    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        base_store_params=base_store_params,
        initial_bases=initial_bases,
    )

    df = (
        lr.read_lance(str(path), base_store_params=base_store_params)
        .to_pandas()
        .pipe(to_numpy_backed)
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert df["blob"].tolist() == [inline_payload, external_payload, None]

    df_proj = (
        lr.read_lance(
            str(path),
            columns=["blob"],
            filter="id >= 2",
            fragment_ids=[0],
            base_store_params=base_store_params,
        )
        .to_pandas()
        .pipe(to_numpy_backed)
        .reset_index(drop=True)
    )
    assert df_proj["blob"].tolist() == [external_payload, None]

    # Streaming write_lance.
    stream_path = tmp_path / "blob_v2_multi_base_stream.lance"
    lr.write_lance(
        ray.data.from_arrow(table),
        str(stream_path),
        schema=table.schema,
        data_storage_version="2.2",
        stream=True,
        batch_size=2,
        base_store_params=base_store_params,
        initial_bases=initial_bases,
    )
    stream_df = (
        lr.read_lance(str(stream_path), base_store_params=base_store_params)
        .to_pandas()
        .pipe(to_numpy_backed)
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert stream_df["blob"].tolist() == [inline_payload, external_payload, None]

    # Manual fragment writer / committer path.
    manual_path = tmp_path / "blob_v2_multi_base_manual.lance"
    (
        ray.data.from_arrow(table)
        .map_batches(
            LanceFragmentWriter(
                str(manual_path),
                schema=table.schema,
                data_storage_version="2.2",
                initial_bases=initial_bases,
            ),
            batch_size=2,
            batch_format="pyarrow",
        )
        .write_datasink(
            LanceFragmentCommitter(
                str(manual_path),
                base_store_params=base_store_params,
                initial_bases=initial_bases,
            )
        )
    )
    manual_df = (
        lr.read_lance(str(manual_path), base_store_params=base_store_params)
        .to_pandas()
        .pipe(to_numpy_backed)
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert manual_df["blob"].tolist() == [inline_payload, external_payload, None]


def _build_multi_base_blob_v2_table(
    tmp_path: Path,
) -> tuple[pa.Table, bytes, bytes, Path, Path]:
    """Construct a blob v2 table with two external base directories.

    Returns the table, inline payload, packed payload, base_a path, and
    base_b path.  Two separate base directories are created so that
    ``target_bases`` can choose which one receives appended data.
    """
    inline_payload = b"inline-bytes"
    packed_payload = b"packed-bytes" * 100

    base_a = tmp_path / "base_a"
    base_b = tmp_path / "base_b"
    base_a.mkdir()
    base_b.mkdir()

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob"),
        ]
    )

    table = pa.table(
        {
            "id": [1, 2],
            "blob": blob_array(
                [
                    inline_payload,
                    packed_payload,
                ]
            ),
        },
        schema=schema,
    )
    return table, inline_payload, packed_payload, base_a, base_b


def _multi_initial_bases(base_a: Path, base_b: Path) -> list[DatasetBasePath]:
    return [
        DatasetBasePath(
            base_a.as_uri(),
            name="base_a",
            is_dataset_root=False,
            id=1,
        ),
        DatasetBasePath(
            base_b.as_uri(),
            name="base_b",
            is_dataset_root=False,
            id=2,
        ),
    ]


@pytest.mark.skipif(
    bool(missing_fragment_write_options("base_store_params", "target_bases")),
    reason=fragment_write_options_skip_reason("base_store_params", "target_bases"),
)
def test_blob_v2_create_with_initial_bases_and_target_bases(tmp_path: Path) -> None:
    """Create can route initial fragment data to a named base path."""
    table, inline_payload, packed_payload, base_a, base_b = (
        _build_multi_base_blob_v2_table(tmp_path)
    )
    initial_bases = _multi_initial_bases(base_a, base_b)
    base_store_params: dict[str, dict[str, Any]] = {
        base_a.as_uri(): {},
        base_b.as_uri(): {},
    }

    path = tmp_path / "blob_v2_create_target_bases.lance"

    # Phase 1: Create — write dataset with target_bases=["base_b"] to route initial data to base_b only
    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        base_store_params=base_store_params,
        initial_bases=initial_bases,
        target_bases=["base_b"],
    )

    # Phase 2: Verify file routing — data files should only exist in base_b
    b_lance_files = set(base_b.rglob("*.lance"))
    a_lance_files = set(base_a.rglob("*.lance"))
    root_lance_files = (
        set((path / "data").rglob("*.lance")) if (path / "data").exists() else set()
    )
    assert b_lance_files, "target_bases did not route initial data files to base_b"
    assert not a_lance_files, (
        f"Data files unexpectedly written to base_a: {a_lance_files}"
    )
    assert not root_lance_files, (
        f"Data files unexpectedly written to dataset root: {root_lance_files}"
    )

    # Phase 3: Verify data integrity — read back and confirm all blobs are correct
    df = (
        lr.read_lance(str(path), base_store_params=base_store_params)
        .to_pandas()
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert df["blob"].tolist() == [inline_payload, packed_payload]


@pytest.mark.skipif(
    bool(missing_fragment_write_options("base_store_params", "target_bases")),
    reason=fragment_write_options_skip_reason("base_store_params", "target_bases"),
)
def test_blob_v2_target_bases_multi_base_routing(tmp_path: Path) -> None:
    """target_bases can route data across multiple base paths.

    Creates a dataset with two registered bases, then performs two
    append writes: one with ``target_bases=["base_a", "base_b"]``
    (multi-element candidate pool) and one with
    ``target_bases=["base_a"]`` (precise routing).  This verifies
    that:

    1. Multi-element target_bases routes data to the candidate pool
       (at least one of the named bases receives new files).
    2. Single-element target_bases routes data to the exact base.
    3. Data written to different bases is readable as a single
       coherent dataset.
    """
    table, inline_payload, packed_payload, base_a, base_b = (
        _build_multi_base_blob_v2_table(tmp_path)
    )
    initial_bases = _multi_initial_bases(base_a, base_b)
    base_store_params: dict[str, dict[str, Any]] = {
        base_a.as_uri(): {},
        base_b.as_uri(): {},
    }

    path = tmp_path / "blob_v2_multi_base_routing.lance"

    # Phase 1: Create — create dataset without target_bases (default routing)
    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        base_store_params=base_store_params,
        initial_bases=initial_bases,
    )

    a_lance_after_create = set(base_a.rglob("*.lance"))
    b_lance_after_create = set(base_b.rglob("*.lance"))
    root_lance_after_create = (
        set((path / "data").rglob("*.lance")) if (path / "data").exists() else set()
    )

    # Phase 2: Append — multi-element target_bases routing (candidate pool: base_a and base_b)
    append_payload_multi = b"multi-target-bytes" * 100
    append_table_multi = pa.table(
        {
            "id": [3],
            "blob": blob_array([append_payload_multi]),
        },
        schema=table.schema,
    )

    lr.write_lance(
        ray.data.from_arrow(append_table_multi),
        str(path),
        mode="append",
        base_store_params=base_store_params,
        target_bases=["base_a", "base_b"],
    )

    a_lance_after_multi = set(base_a.rglob("*.lance"))
    b_lance_after_multi = set(base_b.rglob("*.lance"))
    root_lance_after_multi = (
        set((path / "data").rglob("*.lance")) if (path / "data").exists() else set()
    )
    new_in_a_or_b = (a_lance_after_multi - a_lance_after_create) | (
        b_lance_after_multi - b_lance_after_create
    )
    new_in_root = root_lance_after_multi - root_lance_after_create
    assert new_in_a_or_b, (
        "target_bases=['base_a', 'base_b'] did not route data files to either base"
    )
    assert not new_in_root, (
        f"Data files unexpectedly written to dataset root: {new_in_root}"
    )

    # Phase 3: Append — single-element target_bases precise routing (base_a only)
    append_payload_a = b"routed-to-base-a" * 100
    append_table_a = pa.table(
        {
            "id": [4],
            "blob": blob_array([append_payload_a]),
        },
        schema=table.schema,
    )

    lr.write_lance(
        ray.data.from_arrow(append_table_a),
        str(path),
        mode="append",
        base_store_params=base_store_params,
        target_bases=["base_a"],
    )

    a_lance_after_precise = set(base_a.rglob("*.lance"))
    new_in_a = a_lance_after_precise - a_lance_after_multi
    assert new_in_a, "target_bases=['base_a'] did not route data files to base_a"

    # Phase 4: End-to-end data integrity verification (cross-base transparent read)
    df = (
        lr.read_lance(str(path), base_store_params=base_store_params)
        .to_pandas()
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert df["blob"].tolist() == [
        inline_payload,
        packed_payload,
        append_payload_multi,
        append_payload_a,
    ]


@pytest.mark.skipif(
    bool(missing_fragment_write_options("base_store_params", "target_bases")),
    reason=fragment_write_options_skip_reason("base_store_params", "target_bases"),
)
def test_blob_v2_append_with_target_bases_stream(tmp_path: Path) -> None:
    """Streaming append with target_bases should route data to the named base.

    Same as test_blob_v2_target_bases_multi_base_routing but using
    ``stream=True`` so that each batch is committed as a separate
    fragment, verifying the streaming write path also respects
    target_bases.
    """
    table, inline_payload, packed_payload, base_a, base_b = (
        _build_multi_base_blob_v2_table(tmp_path)
    )
    initial_bases = _multi_initial_bases(base_a, base_b)
    base_store_params: dict[str, dict[str, Any]] = {
        base_a.as_uri(): {},
        base_b.as_uri(): {},
    }

    path = tmp_path / "blob_v2_target_bases_stream.lance"

    # Phase 1: Create — create dataset without target_bases (default routing)
    lr.write_lance(
        ray.data.from_arrow(table),
        str(path),
        schema=table.schema,
        data_storage_version="2.2",
        base_store_params=base_store_params,
        initial_bases=initial_bases,
    )

    # Phase 2: Append — streaming write with target_bases=["base_b"] and batch_size=1
    append_payload = b"stream-appended-bytes" * 100
    append_table = pa.table(
        {
            "id": [3],
            "blob": blob_array([append_payload]),
        },
        schema=table.schema,
    )

    b_lance_before = set(base_b.rglob("*.lance"))
    root_data_before = (
        set((path / "data").rglob("*.lance")) if (path / "data").exists() else set()
    )

    lr.write_lance(
        ray.data.from_arrow(append_table),
        str(path),
        mode="append",
        stream=True,
        batch_size=1,
        base_store_params=base_store_params,
        target_bases=["base_b"],
    )

    # Phase 3: Verify file routing — new data files should only appear in base_b
    b_lance_after = set(base_b.rglob("*.lance"))
    root_data_after = (
        set((path / "data").rglob("*.lance")) if (path / "data").exists() else set()
    )
    new_in_b = b_lance_after - b_lance_before
    new_in_root = root_data_after - root_data_before
    assert new_in_b, "target_bases did not route data files to base_b"
    assert not new_in_root, (
        f"Data files unexpectedly written to dataset root: {new_in_root}"
    )

    # Phase 4: End-to-end data integrity verification (cross-base transparent read)
    df = (
        lr.read_lance(str(path), base_store_params=base_store_params)
        .to_pandas()
        .sort_values("id")
        .reset_index(drop=True)
    )
    assert df["blob"].tolist() == [inline_payload, packed_payload, append_payload]


@pytest.mark.parametrize("with_metadata", [False, True])
def test_blob_v2_range_read_matches_native_across_fragments_and_deletions(
    tmp_path: Path, with_metadata: bool
) -> None:
    external_base = tmp_path / "external_base"
    external_base.mkdir()
    external_payload = b"external-" + bytes(range(32))
    external_path = external_base / "external_blob.bin"
    external_path.write_bytes(external_payload)
    sig = inspect.signature(Blob.from_uri)
    blob_kwargs: dict[str, Any] = {}
    if "position" in sig.parameters and "size" in sig.parameters:
        blob_kwargs = {"position": 0, "size": len(external_payload)}

    inline_payload = b"inline-0123456789"
    long_payload = b"long-" + b"z" * 64
    tail_payload = b"tail-abcdefghij"
    payloads: list[bytes | None] = [
        inline_payload,
        external_payload,
        None,
        long_payload,
        tail_payload,
    ]
    table = pa.table(
        {
            "id": range(len(payloads)),
            "blob": blob_array(
                [
                    inline_payload,
                    Blob.from_uri(external_path.as_uri(), **blob_kwargs),
                    None,
                    long_payload,
                    tail_payload,
                ]
            ),
        },
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("blob")]),
    )
    path = tmp_path / "range_native.lance"
    lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        initial_bases=_initial_bases(external_base),
        max_rows_per_file=2,
    ).delete("id = 0")
    ds = lance.dataset(str(path))

    native_rows = ds.to_table(columns=["id"], with_row_address=True)
    ids: list[int] = native_rows["id"].to_pylist()
    addresses: list[int] = native_rows["_rowaddr"].to_pylist()
    assert ids == [1, 2, 3, 4]

    offset, length = 4, 8
    native_results = ds.read_blob_ranges(
        "blob",
        [(address, offset, length) for address in addresses],
        selector="addresses",
    )
    assert len(native_results) == len(addresses)
    native_by_address: dict[int, bytes | None] = {}
    for request_index, row_address, data in native_results:
        assert row_address == addresses[request_index]
        native_by_address[row_address] = data

    expected_rows: list[dict[str, Any]] = []
    for id_value, address in zip(ids, addresses, strict=True):
        payload = payloads[id_value]
        expected = None if payload is None else payload[offset : offset + length]
        assert native_by_address[address] == expected
        expected_row: dict[str, Any] = {"id": id_value, "blob": expected}
        if with_metadata:
            expected_row["_rowaddr"] = address
            expected_row["_fragid"] = address >> 32
        expected_rows.append(expected_row)

    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    blocks = list(
        _read_fragments(
            fragment_ids,
            ds,
            {"batch_size": 2},
            with_metadata=with_metadata,
            blob_ranges={"blob": (offset, length)},
            blob_io_buffer_size=8192,
        )
    )
    assert len(blocks) >= 2
    assert sum(block.num_rows for block in blocks) == len(ids)
    for block in blocks:
        field = block.schema.field("blob")
        assert field.type == pa.large_binary()
        assert field.nullable is True
        assert field.metadata is None
        if with_metadata:
            assert "_rowaddr" in block.column_names
            assert "_fragid" in block.column_names
        else:
            assert "_rowaddr" not in block.column_names
            assert "_fragid" not in block.column_names

    rows = lr.read_lance(
        str(path),
        scanner_options={"batch_size": 2},
        with_metadata=with_metadata,
        blob_ranges={"blob": (offset, length)},
        blob_io_buffer_size=8192,
    ).take_all()
    assert sorted(rows, key=lambda row: row["id"]) == sorted(
        expected_rows, key=lambda row: row["id"]
    )

    full_rows = lr.read_lance(str(path)).take_all()
    assert {row["id"]: row["blob"] for row in full_rows} == {
        id_value: payloads[id_value] for id_value in ids
    }


def test_blob_v2_range_read_null_empty_and_bounds(tmp_path: Path) -> None:
    payloads: list[bytes | None] = [b"", None, b"abc"]
    table = pa.table(
        {"id": range(len(payloads)), "blob": blob_array(payloads)},
        schema=pa.schema([pa.field("id", pa.int64()), blob_field("blob")]),
    )
    path = tmp_path / "range_bounds.lance"
    ds = lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )
    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]

    empty_range_rows = lr.read_lance(str(path), blob_ranges={"blob": (0, 0)}).take_all()
    assert {row["id"]: row["blob"] for row in empty_range_rows} == {
        0: b"",
        1: None,
        2: b"",
    }

    null_only_rows = lr.read_lance(
        str(path), filter="id = 1", blob_ranges={"blob": (10, 5)}
    ).take_all()
    assert null_only_rows == [{"id": 1, "blob": None}]

    for bad_range in ((1, 5), (0, 1)):
        with pytest.raises(ValueError, match="exceeds blob size"):
            list(
                _read_fragments(
                    fragment_ids,
                    ds,
                    {},
                    blob_ranges={"blob": bad_range},
                )
            )

    default_rows = lr.read_lance(str(path)).take_all()
    assert {row["id"]: row["blob"] for row in default_rows} == {
        0: b"",
        1: None,
        2: b"abc",
    }


def test_blob_v2_range_read_aliased_and_multiple_columns(
    tmp_path: Path,
) -> None:
    blob_a_payloads: list[bytes | None] = [
        b"a-first-0123456789",
        None,
        b"a-third-0123456789",
    ]
    blob_b_values = [
        b"b-first-0123456789",
        b"b-second-0123456789",
        b"b-third-0123456789",
    ]
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob_a"),
            blob_field("blob_b"),
        ]
    )
    table = pa.table(
        {
            "id": range(len(blob_a_payloads)),
            "blob_a": blob_array(blob_a_payloads),
            "blob_b": blob_array(blob_b_values),
        },
        schema=schema,
    )
    path = tmp_path / "range_multi.lance"
    ds = lance.write_dataset(
        table,
        path,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
        max_rows_per_file=2,
    )

    aliased = lr.read_lance(
        str(path),
        columns={"payload": "blob_a", "id": "id"},
        blob_ranges={"blob_a": (2, 4)},
    ).take_all()
    assert sorted(aliased, key=lambda row: row["id"]) == [
        {
            "id": index,
            "payload": None if payload is None else payload[2:6],
        }
        for index, payload in enumerate(blob_a_payloads)
    ]

    quoted = lr.read_lance(
        str(path),
        scanner_options={"columns": {"payload": "`blob_a`", "id": "id"}},
        blob_ranges={"blob_a": (1, 3)},
    ).take_all()
    assert sorted(quoted, key=lambda row: row["id"]) == [
        {
            "id": index,
            "payload": None if payload is None else payload[1:4],
        }
        for index, payload in enumerate(blob_a_payloads)
    ]

    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    blocks = list(
        _read_fragments(
            fragment_ids,
            ds,
            {"columns": {"payload": "blob_a", "id": "id"}},
            blob_ranges={"blob_a": (1, 3)},
        )
    )
    alias_field = blocks[0].schema.field("payload")
    assert alias_field.type == pa.large_binary()
    assert alias_field.nullable is True
    assert alias_field.metadata is None

    subset = lr.read_lance(
        str(path),
        columns=["id", "blob_b"],
        scanner_options={"with_row_id": True},
        blob_ranges={"blob_b": (3, 5)},
    ).take_all()
    assert len(subset) == len(blob_b_values)
    for row in subset:
        assert set(row) == {"id", "blob_b", "_rowid"}
        assert row["blob_b"] == blob_b_values[row["id"]][3:8]

    both = lr.read_lance(
        str(path),
        blob_ranges={"blob_a": (0, 3), "blob_b": (2, 6)},
    ).take_all()
    assert sorted(both, key=lambda row: row["id"]) == [
        {
            "id": index,
            "blob_a": None if payload_a is None else payload_a[0:3],
            "blob_b": payload_b[2:8],
        }
        for index, (payload_a, payload_b) in enumerate(
            zip(blob_a_payloads, blob_b_values, strict=True)
        )
    ]

    with pytest.raises(ValueError, match="missing from blob_ranges"):
        lr.read_lance(
            str(path),
            blob_ranges={"blob_a": (0, 3)},
        )


def test_blob_v2_range_read_validation_errors(tmp_path: Path) -> None:
    v2_path = tmp_path / "range_validation.lance"
    table = pa.table(
        {
            "id": [0, 1],
            "blob_a": blob_array([b"abc", None]),
            "blob_b": blob_array([b"def", b"ghi"]),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                blob_field("blob_a"),
                blob_field("blob_b"),
            ]
        ),
    )
    lance.write_dataset(table, v2_path, data_storage_version="2.2")

    legacy_path = tmp_path / "range_validation_legacy.lance"
    legacy_field: pa.Field[Any] = pa.field(
        "blob",
        pa.large_binary(),
        metadata={"lance-encoding:blob": "true"},
    )
    legacy_fields: list[pa.Field[Any]] = [
        pa.field("id", pa.int64()),
        legacy_field,
    ]
    legacy_schema = pa.schema(legacy_fields)
    legacy_table = pa.table(
        {
            "id": [0, 1],
            "blob": pa.array([b"foo", b"bar"], type=pa.large_binary()),
        },
        schema=legacy_schema,
    )
    lance.write_dataset(
        legacy_table, legacy_path, schema=legacy_schema, data_storage_version="2.1"
    )

    invalid_calls: list[tuple[Path, dict[str, Any], str]] = [
        (
            v2_path,
            {"blob_ranges": cast(Any, [("blob_a", (0, 1))])},
            "must be a dict",
        ),
        (v2_path, {"blob_ranges": {}}, "at least one column"),
        (
            v2_path,
            {"blob_ranges": cast(Any, {"": (0, 1)})},
            "column names must be non-empty strings",
        ),
        (
            v2_path,
            {"blob_ranges": cast(Any, {1: (0, 1)})},
            "column names must be non-empty strings",
        ),
        (
            v2_path,
            {"blob_ranges": cast(Any, {"blob_a": (0,)})},
            "offset, length",
        ),
        (
            v2_path,
            {"blob_ranges": cast(Any, {"blob_a": [0, 1]})},
            "offset, length",
        ),
        (
            v2_path,
            {"blob_ranges": cast(Any, {"blob_a": (True, 1)})},
            "tuple of integers",
        ),
        (
            v2_path,
            {"blob_ranges": cast(Any, {"blob_a": (0, "1")})},
            "tuple of integers",
        ),
        (v2_path, {"blob_ranges": {"blob_a": (-1, 2)}}, "non-negative"),
        (v2_path, {"blob_ranges": {"blob_a": (0, -2)}}, "non-negative"),
        (
            v2_path,
            {"blob_ranges": {"blob_a": ((1 << 64) - 1, 1)}},
            "uint64",
        ),
        (
            v2_path,
            {"blob_ranges": {"missing": (0, 1)}},
            "not a top-level column",
        ),
        (v2_path, {"blob_ranges": {"id": (0, 1)}}, "not a Blob v2 column"),
        (legacy_path, {"blob_ranges": {"blob": (0, 1)}}, "not a Blob v2 column"),
        (
            v2_path,
            {"columns": ["id"], "blob_ranges": {"blob_a": (0, 1)}},
            "not projected directly",
        ),
        (
            v2_path,
            {"columns": ["id", "blob_a"], "blob_ranges": {"blob_b": (0, 1)}},
            "missing from blob_ranges",
        ),
        (
            v2_path,
            {"blob_ranges": {"blob_a": (0, 1)}},
            "missing from blob_ranges",
        ),
        (
            v2_path,
            {
                "scanner_options": {"columns": {"one": "blob_a", "two": "blob_a"}},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "projected more than once",
        ),
        (
            v2_path,
            {
                "scanner_options": {"columns": {"payload": "substr(blob_a, 0, 1)"}},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "project Blob v2 columns directly",
        ),
        (
            v2_path,
            {
                "scanner_options": {"columns": {"blob_a": "blob_a"}},
                "blob_ranges": {"payload": (0, 1)},
            },
            "not a top-level column",
        ),
        (
            v2_path,
            {
                "scanner_options": {"blob_handling": "all_binary"},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "blob_handling",
        ),
        (
            v2_path,
            {
                "scanner_options": {"blob_handling": "blobs_descriptions"},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "blob_handling",
        ),
        (
            v2_path,
            {
                "scanner_options": {"with_row_address": True},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "with_row_address",
        ),
        (
            v2_path,
            {
                "scanner_options": {"with_row_address": False},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "with_row_address",
        ),
        (
            v2_path,
            {
                "scanner_options": {"include_deleted_rows": True},
                "blob_ranges": {"blob_a": (0, 1)},
            },
            "include_deleted_rows",
        ),
        (
            v2_path,
            {"blob_io_buffer_size": 1024},
            "requires 'blob_ranges'",
        ),
        (
            v2_path,
            {"blob_ranges": {"blob_a": (0, 1)}, "blob_io_buffer_size": 0},
            "positive integer",
        ),
        (
            v2_path,
            {"blob_ranges": {"blob_a": (0, 1)}, "blob_io_buffer_size": -1},
            "positive integer",
        ),
        (
            v2_path,
            {"blob_ranges": {"blob_a": (0, 1)}, "blob_io_buffer_size": 1 << 64},
            "uint64",
        ),
        (
            v2_path,
            {
                "blob_ranges": {"blob_a": (0, 1)},
                "blob_io_buffer_size": cast(Any, True),
            },
            "positive integer",
        ),
        (
            v2_path,
            {
                "blob_ranges": {"blob_a": (0, 1)},
                "blob_io_buffer_size": cast(Any, "x"),
            },
            "positive integer",
        ),
    ]
    for path, kwargs, match in invalid_calls:
        with pytest.raises(ValueError, match=match):
            lr.read_lance(str(path), **kwargs)

    mixed_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob_a"),
            pa.field(
                "legacy",
                pa.large_binary(),
                metadata={"lance-encoding:blob": "true"},
            ),
        ]
    )
    with pytest.raises(ValueError, match="legacy blob"):
        _resolve_blob_range_plan(mixed_schema, None, {"blob_a": (0, 1)})

    nested_blob_fields: list[pa.Field[Any]] = [
        pa.field("id", pa.int64()),
        blob_field("blob"),
    ]
    nested_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob_a"),
            pa.field("info", pa.struct(nested_blob_fields)),
        ]
    )
    with pytest.raises(ValueError, match="nested Blob v2"):
        _resolve_blob_range_plan(nested_schema, None, {"blob_a": (0, 1)})
    assert _resolve_blob_range_plan(
        nested_schema,
        {"payload": "blob_a", "nested_id": "info.id"},
        {"blob_a": (0, 1)},
    ) == {"blob_a": "payload"}
    nested_invalid_columns: list[tuple[dict[str, str], str]] = [
        ({"payload": "blob_a", "x": "info.blob"}, "reference a blob column"),
        (
            {"payload": "blob_a", "x": "struct_extract(info, 'blob')"},
            "statically proven free of Blob v2",
        ),
        ({"payload": "blob_a", "x": "info.*"}, "statically proven free of Blob v2"),
        ({"payload": "blob_a", "x": "*"}, "statically proven free of Blob v2"),
    ]
    for columns, match in nested_invalid_columns:
        with pytest.raises(ValueError, match=match):
            _resolve_blob_range_plan(nested_schema, columns, {"blob_a": (0, 1)})


def test_blob_v2_range_read_projection_and_scanner_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "range_projection_boundaries.lance"
    table = pa.table(
        {
            "id": [0, 1],
            "_fragid": pa.array([10, 11], type=pa.uint64()),
            "blob": blob_array([b"abcdef", None]),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("_fragid", pa.uint64()),
                blob_field("blob"),
            ]
        ),
    )
    ds = lance.write_dataset(
        table, path, data_storage_version="2.2", enable_stable_row_ids=True
    )

    options: dict[str, Any] = {"batch_size": 2}
    rows = lr.read_lance(
        str(path),
        columns=["id", "blob", "_fragid", "_rowid"],
        scanner_options=options,
        dataset_options={"default_scan_options": {"batch_size": 2}},
        blob_ranges={"blob": (1, 3)},
    ).take_all()
    assert options == {"batch_size": 2}
    assert sorted(rows, key=lambda row: row["id"]) == [
        {"id": 0, "blob": b"bcd", "_fragid": 10, "_rowid": 0},
        {"id": 1, "blob": None, "_fragid": 11, "_rowid": 1},
    ]

    tuple_rows = lr.read_lance(
        str(path),
        scanner_options={"columns": ("id", "blob")},
        blob_ranges={"blob": (0, 2)},
    ).take_all()
    assert sorted(tuple_rows, key=lambda row: row["id"]) == [
        {"id": 0, "blob": b"ab"},
        {"id": 1, "blob": None},
    ]

    shared_rows = lr.read_lance(
        str(path),
        columns=["id", "blob"],
        scanner_options=options,
        blob_ranges={"blob": (0, 2)},
    ).take_all()
    assert sorted(shared_rows, key=lambda row: row["id"]) == [
        {"id": 0, "blob": b"ab"},
        {"id": 1, "blob": None},
    ]
    assert options == {"batch_size": 2}

    late_options: dict[str, Any] = {"batch_size": 2}
    late_dataset = lr.read_lance(
        str(path),
        columns=["id", "blob"],
        scanner_options=late_options,
        blob_ranges={"blob": (0, 2)},
    )
    late_options["columns"] = ["id"]
    assert sorted(late_dataset.take_all(), key=lambda row: row["id"]) == [
        {"id": 0, "blob": b"ab"},
        {"id": 1, "blob": None},
    ]

    for output_name, with_metadata in (("_rowaddr", False), ("_fragid", True)):
        with pytest.raises(ValueError, match=output_name):
            lr.read_lance(
                str(path),
                scanner_options={"columns": {output_name: "id", "payload": "blob"}},
                with_metadata=with_metadata,
                blob_ranges={"blob": (0, 1)},
            )

    with pytest.raises(ValueError, match="statically proven"):
        lr.read_lance(
            str(path),
            scanner_options={"columns": {"payload": '"blob"', "id": "id"}},
            blob_ranges={"blob": (0, 1)},
        )

    fragment_ids = [fragment.fragment_id for fragment in ds.get_fragments()]
    with pytest.raises(ValueError, match="include_deleted_rows"):
        list(
            _read_fragments(
                fragment_ids,
                ds,
                {"include_deleted_rows": True},
                blob_ranges={"blob": (0, 1)},
            )
        )

    descriptor_schema = (
        ds.scanner(blob_handling="blobs_descriptions", with_row_address=True)
        .to_reader()
        .schema
    )
    empty_batch = pa.RecordBatch.from_arrays(
        [pa.array([], type=field.type) for field in descriptor_schema],
        schema=descriptor_schema,
    )

    class EmptyScanner:
        def to_reader(self) -> Any:
            return iter([empty_batch])

    monkeypatch.setattr(ds, "scanner", lambda **kwargs: EmptyScanner())
    empty_blocks = list(
        _read_fragments(
            fragment_ids,
            ds,
            {},
            blob_ranges={"blob": (0, 1)},
        )
    )
    assert len(empty_blocks) == 1
    assert empty_blocks[0].num_rows == 0
    assert empty_blocks[0].schema.field("blob").type == pa.large_binary()
    assert empty_blocks[0].schema.field("blob").nullable is True


def test_blob_v2_range_plan_field_recursive_and_path_projection() -> None:
    legacy_field = pa.field(
        "legacy",
        pa.large_binary(),
        metadata={b"lance-encoding:blob": b"true"},
    )
    nested_types = [
        pa.struct([legacy_field]),
        pa.list_(legacy_field),
        pa.large_list(legacy_field),
        pa.list_(legacy_field, 2),
        pa.map_(pa.string(), cast(Any, legacy_field)),
    ]
    for nested_type in nested_types:
        schema = pa.schema([blob_field("blob_a"), pa.field("nested", nested_type)])
        with pytest.raises(ValueError, match="nested Blob v2"):
            _resolve_blob_range_plan(schema, None, {"blob_a": (0, 1)})

    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            blob_field("blob_a"),
            pa.field("info", pa.struct([pa.field("my-field", pa.int64())])),
        ]
    )
    valid_projections: list[list[str] | dict[str, str]] = [
        ["id", "blob_a", "info.my-field"],
        ["id", "blob_a", "_rowid"],
        {"id": "id", "payload": "blob_a", "nested": "`info`.`my-field`"},
    ]
    for columns in valid_projections:
        assert _resolve_blob_range_plan(schema, columns, {"blob_a": (0, 1)}) == {
            "blob_a": "blob_a" if isinstance(columns, list) else "payload"
        }

    for columns in (
        [" id ", "blob_a"],
        {"payload": '"blob_a"'},
        {"payload": "blob_a", "x": "`info.my-field`"},
    ):
        with pytest.raises(ValueError, match="statically proven"):
            _resolve_blob_range_plan(schema, columns, {"blob_a": (0, 1)})


def test_blob_v2_range_result_alignment_and_request_index() -> None:
    class FakeDataset:
        def __init__(self, results: list[tuple[int, int, bytes | None]]) -> None:
            self.results = results
            self.calls: list[
                tuple[
                    str,
                    list[tuple[int, int, int]],
                    str,
                    int | None,
                    bool | None,
                ]
            ] = []

        def read_blob_ranges(
            self,
            blob_column: str,
            requests: list[tuple[int, int, int]],
            *,
            selector: str,
            io_buffer_size: int | None,
            preserve_order: bool | None,
        ) -> list[tuple[int, int, bytes | None]]:
            self.calls.append(
                (
                    blob_column,
                    list(requests),
                    selector,
                    io_buffer_size,
                    preserve_order,
                )
            )
            return self.results

    requests = [(10, 0, 2), (20, 1, 3), (10, 4, 1)]
    fake = FakeDataset([(2, 10, b"c"), (0, 10, b"a"), (1, 20, None)])
    values = _read_blob_range_values(cast(Any, fake), "blob", requests, 4096)
    assert values == [b"a", None, b"c"]
    assert fake.calls == [("blob", requests, "addresses", 4096, True)]

    failing_results: list[tuple[list[tuple[int, int, bytes | None]], str]] = [
        (
            [(0, 10, b"a"), (1, 20, None)],
            "returned 2 results for 3 requests",
        ),
        (
            [(0, 10, b"a"), (0, 10, b"a"), (2, 10, b"c")],
            "duplicate request_index",
        ),
        (
            [(0, 10, b"a"), (1, 20, None), (3, 10, b"c")],
            "invalid request_index",
        ),
        (
            [(0, 99, b"a"), (1, 20, None), (2, 10, b"c")],
            "row_address",
        ),
    ]
    for results, match in failing_results:
        failing_fake = FakeDataset(results)
        with pytest.raises(RuntimeError, match=match):
            _read_blob_range_values(cast(Any, failing_fake), "blob", requests, None)
