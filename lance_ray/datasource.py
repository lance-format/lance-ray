from __future__ import annotations

import inspect
from collections.abc import Iterator
from functools import partial
from typing import TYPE_CHECKING, Any, Optional, cast

import pyarrow as pa
import pyarrow.compute as pc
from ray.data._internal.util import _check_import, call_with_retry
from ray.data.block import BlockMetadata
from ray.data.context import DataContext
from ray.data.datasource import Datasource
from ray.data.datasource.datasource import ReadTask

from .utils import (
    array_split,
    get_namespace_kwargs,
    get_or_create_namespace,
    with_resolved_uri,
)

if TYPE_CHECKING:
    import lance


# pylance 15 returns Blob v2 bytes as LargeBinary with this unnamed extension
# marker. A named Arrow extension carries ARROW:extension:name as well.
_BLOB_V2_SCAN_METADATA = {b"ARROW:extension:metadata": b""}


class LanceDatasource(Datasource):
    """Lance datasource, for reading Lance dataset."""

    # Errors to retry when reading Lance fragments.
    READ_FRAGMENTS_ERRORS_TO_RETRY = ["LanceError(IO)"]
    # Maximum number of attempts to read Lance fragments.
    READ_FRAGMENTS_MAX_ATTEMPTS = 10
    # Maximum backoff seconds between attempts to read Lance fragments.
    READ_FRAGMENTS_RETRY_MAX_BACKOFF_SECONDS = 32

    def __init__(
        self,
        uri: Optional[str] = None,
        table_id: Optional[list[str]] = None,
        columns: Optional[list[str] | dict[str, str]] = None,
        filter: Optional[str] = None,
        storage_options: Optional[dict[str, str]] = None,
        scanner_options: Optional[dict[str, Any]] = None,
        dataset_options: Optional[dict[str, Any]] = None,
        base_store_params: Optional[dict[str, dict[str, Any]]] = None,
        fragment_ids: Optional[list[int]] = None,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[dict[str, str]] = None,
        with_metadata: bool = False,
        blob_ranges: Optional[dict[str, tuple[int, int]]] = None,
        blob_io_buffer_size: Optional[int] = None,
    ):
        _check_import(self, module="lance", package="pylance")

        self._dataset_options = dict(dataset_options or {})
        dataset_base_store_params = self._dataset_options.pop("base_store_params", None)
        if (
            base_store_params is not None
            and dataset_base_store_params is not None
            and base_store_params != dataset_base_store_params
        ):
            raise ValueError(
                "'base_store_params' conflicts with "
                "dataset_options['base_store_params']"
            )
        self._base_store_params = (
            base_store_params
            if base_store_params is not None
            else dataset_base_store_params
        )
        self._scanner_options = dict(scanner_options or {})
        if columns is not None:
            self._scanner_options["columns"] = columns
        if filter is not None:
            self._scanner_options["filter"] = filter

        self._uri = uri
        self._table_id = table_id
        self._storage_options = storage_options

        # Store namespace_impl and namespace_properties for worker reconstruction.
        # Workers will use these to reconstruct the namespace and storage options provider.
        self._namespace_impl = namespace_impl
        self._namespace_properties = namespace_properties

        # Construct namespace from impl and properties (cached per worker)
        self._namespace = get_or_create_namespace(namespace_impl, namespace_properties)

        match = []
        match.extend(self.READ_FRAGMENTS_ERRORS_TO_RETRY)
        match.extend(DataContext.get_current().retried_io_errors)
        self._retry_params = {
            "description": "read lance fragments",
            "match": match,
            "max_attempts": self.READ_FRAGMENTS_MAX_ATTEMPTS,
            "max_backoff_s": self.READ_FRAGMENTS_RETRY_MAX_BACKOFF_SECONDS,
        }
        self._fragment_ids = set(fragment_ids) if fragment_ids else None
        self._with_metadata = with_metadata

        self._lance_ds: Optional[lance.LanceDataset] = None
        self._fragments: Optional[list[lance.LanceFragment]] = None
        self._blob_ranges = _normalize_blob_ranges(blob_ranges, blob_io_buffer_size)
        self._blob_io_buffer_size = blob_io_buffer_size
        if self._blob_ranges is not None:
            _validate_blob_range_scanner_options(self._scanner_options)
            _resolve_blob_range_plan(
                _raw_dataset_schema(self.lance_dataset),
                self._scanner_options.get("columns"),
                self._blob_ranges,
                with_metadata=self._with_metadata,
            )

    @property
    def lance_dataset(self) -> lance.LanceDataset:
        if self._lance_ds is None:
            import lance

            dataset_options = self._dataset_options.copy()
            dataset_options["uri"] = self._uri
            dataset_options["storage_options"] = self._storage_options
            ns_kwargs = get_namespace_kwargs(
                self._namespace_impl, self._namespace_properties, self._table_id
            )
            dataset_options.update(ns_kwargs)
            base_store_params_kwargs: dict[str, Any] = {}
            if self._base_store_params:
                base_store_params_kwargs = {
                    "base_store_params": self._base_store_params
                }
            self._lance_ds = lance.dataset(
                **dataset_options,
                **base_store_params_kwargs,
            )
            if isinstance(dataset_options.get("version"), str):
                self._lance_ds = with_resolved_uri(self._lance_ds)
        return self._lance_ds

    @property
    def fragments(self) -> list[lance.LanceFragment]:
        if self._fragments is None:
            fragments = self.lance_dataset.get_fragments() or []
            if self._fragment_ids:
                fragments = [
                    f for f in fragments if f.metadata.id in self._fragment_ids
                ]
            self._fragments = fragments
        return self._fragments

    def _get_storage_options(self) -> Optional[dict[str, str]]:
        dataset = self.lance_dataset
        try:
            return dataset.initial_storage_options
        except AttributeError:
            # pylance < 5 only exposes the private attribute.
            return cast(
                Optional[dict[str, str]], getattr(dataset, "_storage_options", None)
            )

    def _get_serialized_manifest(self) -> Optional[bytes]:
        try:
            return self.lance_dataset._ds.serialized_manifest()
        except AttributeError:
            return None

    def get_read_tasks(
        self, parallelism: int, *args: Any, **kwargs: Any
    ) -> list[ReadTask]:
        if not self.fragments:
            return []

        read_tasks: list[ReadTask] = []

        # Extract dataset components for worker reconstruction.
        # We pass namespace_impl/properties/table_id instead of the provider object
        # because namespace objects are not serializable. Workers will reconstruct
        # the namespace and provider using these serializable parameters.
        dataset_uri = self.lance_dataset.uri
        dataset_version = self.lance_dataset.version
        dataset_storage_options = self._get_storage_options()
        serialized_manifest = self._get_serialized_manifest()
        namespace_impl = self._namespace_impl
        namespace_properties = self._namespace_properties
        table_id = self._table_id
        base_store_params = self._base_store_params

        for fragments in array_split(self.fragments, parallelism):
            if len(fragments) == 0:
                continue

            # Use scanner.count_rows with filter to count rows meeting specified conditions
            scanner_options = self._scanner_options.copy()
            scanner_options["fragments"] = fragments
            scanner_options["columns"] = []
            scanner_options["with_row_id"] = True
            scanner = self.lance_dataset.scanner(**scanner_options)
            num_rows = scanner.count_rows()

            fragment_ids = [f.metadata.id for f in fragments]
            input_files = tuple(
                data_file.path
                for fragment in fragments
                for data_file in fragment.data_files()
            )

            # Ray 2.48+ no longer has the schema argument. On Ray 2.41-2.47 the
            # fragment schema omits column projection and the metadata columns
            # (``_rowaddr``/``_fragid``) that the read task appends, so reporting
            # it makes Ray Data hand out a wrong known schema. Leave it unset
            # and let Ray infer the schema from the blocks, as on 2.48+.
            if "schema" in inspect.signature(BlockMetadata.__init__).parameters:
                metadata = BlockMetadata(
                    num_rows=num_rows,
                    schema=None,  # type: ignore[call-arg]
                    input_files=input_files,
                    size_bytes=None,
                    exec_stats=None,
                )
            else:
                metadata = BlockMetadata(
                    num_rows=num_rows,
                    input_files=input_files,
                    size_bytes=None,
                    exec_stats=None,
                )

            # ``partial`` binds this iteration's fragment ids eagerly, which a
            # closure over the loop variable would not do.
            read_task = ReadTask(
                partial(
                    _read_fragments_with_retry,
                    fragment_ids,
                    dataset_uri,
                    dataset_version,
                    dataset_storage_options,
                    serialized_manifest,
                    namespace_impl,
                    namespace_properties,
                    table_id,
                    base_store_params,
                    self._scanner_options,
                    self._retry_params,
                    self._with_metadata,
                    self._blob_ranges,
                    self._blob_io_buffer_size,
                ),
                metadata,
            )

            read_tasks.append(read_task)

        return read_tasks

    def estimate_inmemory_data_size(self) -> Optional[int]:
        if not self.fragments:
            return 0

        # ``LanceFragment.data_files()`` is unannotated upstream, so pin the
        # element type here instead of returning ``Any``.
        file_sizes: list[int] = [
            data_file.file_size_bytes
            for fragment in self.fragments
            for data_file in fragment.data_files()
            if data_file.file_size_bytes is not None
        ]
        return sum(file_sizes)


def _read_fragments_with_retry(
    fragment_ids: list[int],
    uri: str,
    version: int,
    storage_options: Optional[dict[str, str]],
    manifest: Optional[bytes],
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
    base_store_params: Optional[dict[str, dict[str, Any]]],
    scanner_options: dict[str, Any],
    retry_params: dict[str, Any],
    with_metadata: bool = False,
    blob_ranges: Optional[dict[str, tuple[int, int]]] = None,
    blob_io_buffer_size: Optional[int] = None,
) -> Iterator[pa.Table]:
    namespace_kwargs = get_namespace_kwargs(
        namespace_impl, namespace_properties, table_id
    )
    base_store_params_kwargs: dict[str, Any] = {}
    if base_store_params:
        base_store_params_kwargs = {"base_store_params": base_store_params}

    import lance

    ds_kwargs: dict[str, Any] = {
        "uri": uri,
        "version": version,
        "storage_options": storage_options,
    }
    if manifest is not None:
        ds_kwargs["serialized_manifest"] = manifest
    ds_kwargs.update(namespace_kwargs)
    ds_kwargs.update(base_store_params_kwargs)

    lance_ds = lance.LanceDataset(**ds_kwargs)

    return call_with_retry(
        partial(
            _read_fragments,
            fragment_ids,
            lance_ds,
            scanner_options,
            with_metadata,
            blob_ranges,
            blob_io_buffer_size,
        ),
        **retry_params,
    )


def _raw_dataset_schema(lance_ds: lance.LanceDataset) -> pa.Schema:
    raw_dataset = getattr(lance_ds, "_ds", None)
    return cast(pa.Schema, getattr(raw_dataset, "schema", lance_ds.schema))


def _is_blob_field(f: pa.Field[Any]) -> Optional[str]:
    """Detect Lance blob columns.

    Returns:
        "v2" for blob v2 extension columns,
        "legacy" for legacy metadata-based blob columns,
        or None if the field is not a blob.
    """
    field_type = f.type

    # Blob v2: extension type `lance.blob.v2`
    if isinstance(field_type, pa.ExtensionType):
        ext_name = getattr(field_type, "extension_name", None)
        if ext_name == "lance.blob.v2":
            return "v2"

    # Legacy: LargeBinary with field metadata {"lance-encoding:blob": "true"}
    try:
        is_large_bin = field_type == pa.large_binary()
    except Exception:
        is_large_bin = False
    if not is_large_bin:
        return None

    meta = f.metadata
    if meta is None:
        return None

    # pyarrow may store metadata keys/values as str
    if (meta.get("lance-encoding:blob") == "true") or (  # type: ignore[call-overload]
        meta.get(b"lance-encoding:blob") == b"true"
    ):
        return "legacy"

    return None


_MAX_BLOB_RANGE_END = (1 << 64) - 1


def _normalize_blob_ranges(
    blob_ranges: Optional[dict[str, tuple[int, int]]],
    blob_io_buffer_size: Optional[int],
) -> Optional[dict[str, tuple[int, int]]]:
    if blob_ranges is None:
        if blob_io_buffer_size is not None:
            raise ValueError("'blob_io_buffer_size' requires 'blob_ranges'")
        return None
    if not isinstance(blob_ranges, dict):
        raise ValueError(
            "'blob_ranges' must be a dict mapping column names to "
            f"(offset, length) tuples, got {type(blob_ranges).__name__}"
        )
    if not blob_ranges:
        raise ValueError("'blob_ranges' must contain at least one column")
    if blob_io_buffer_size is not None and (
        isinstance(blob_io_buffer_size, bool)
        or not isinstance(blob_io_buffer_size, int)
        or blob_io_buffer_size <= 0
    ):
        raise ValueError(
            "'blob_io_buffer_size' must be a positive integer, "
            f"got {blob_io_buffer_size!r}"
        )
    normalized: dict[str, tuple[int, int]] = {}
    for column, value in blob_ranges.items():
        if not isinstance(column, str) or not column:
            raise ValueError(
                f"'blob_ranges' column names must be non-empty strings, got {column!r}"
            )
        if (
            not isinstance(value, tuple)
            or len(value) != 2
            or any(
                isinstance(bound, bool) or not isinstance(bound, int) for bound in value
            )
        ):
            raise ValueError(
                f"'blob_ranges'[{column!r}] must be an (offset, length) "
                f"tuple of integers, got {value!r}"
            )
        offset, length = value
        if offset < 0 or length < 0:
            raise ValueError(
                f"'blob_ranges'[{column!r}] offset and length must be "
                f"non-negative, got {value!r}"
            )
        if offset + length > _MAX_BLOB_RANGE_END:
            raise ValueError(
                f"'blob_ranges'[{column!r}] offset + length must fit in "
                f"uint64, got {value!r}"
            )
        normalized[column] = (offset, length)
    if blob_io_buffer_size is not None and blob_io_buffer_size > _MAX_BLOB_RANGE_END:
        raise ValueError(
            f"'blob_io_buffer_size' must fit in uint64, got {blob_io_buffer_size!r}"
        )
    return normalized


def _validate_blob_range_scanner_options(scanner_options: dict[str, Any]) -> None:
    for option in ("blob_handling", "with_row_address"):
        if option in scanner_options:
            raise ValueError(
                f"scanner_options[{option!r}] conflicts with 'blob_ranges'; "
                "blob range reads manage blob_handling and with_row_address"
            )
    if scanner_options.get("include_deleted_rows"):
        raise ValueError(
            "scanner_options['include_deleted_rows'] conflicts with 'blob_ranges'; "
            "deleted rows do not have physical row addresses"
        )


def _contains_blob(field: pa.Field[Any]) -> bool:
    if _is_blob_field(field) is not None:
        return True
    dtype = field.type
    if pa.types.is_struct(dtype):
        struct_type = cast(Any, dtype)
        return any(
            _contains_blob(struct_type.field(index))
            for index in range(struct_type.num_fields)
        )
    if (
        pa.types.is_list(dtype)
        or pa.types.is_large_list(dtype)
        or pa.types.is_fixed_size_list(dtype)
    ):
        return _contains_blob(cast(Any, dtype).value_field)
    if pa.types.is_map(dtype):
        map_type = cast(Any, dtype)
        return _contains_blob(map_type.key_field) or _contains_blob(map_type.item_field)
    return False


def _direct_column_reference(expression: str, field_names: set[str]) -> Optional[str]:
    text = expression.strip()
    if len(text) >= 2 and text[0] == text[-1] == "`":
        text = text[1:-1]
    return text if text in field_names else None


def _sql_path_parts(expression: str) -> Optional[list[str]]:
    """Parse a dotted SQL path, allowing backticks per identifier segment.

    PyLance treats double quotes as string literals, not quoted identifiers.
    """
    text = expression.strip()
    if not text:
        return None
    parts: list[str] = []
    index = 0
    while index < len(text):
        if text[index] == "`":
            end = text.find("`", index + 1)
            if end < 0:
                return None
            part = text[index + 1 : end]
            if not part:
                return None
            index = end + 1
        else:
            end = text.find(".", index)
            if end < 0:
                end = len(text)
            part = text[index:end]
            if not part.isidentifier():
                return None
            index = end
        parts.append(part)
        if index == len(text):
            break
        if text[index] != ".":
            return None
        index += 1
        if index == len(text):
            return None
    return parts


def _resolve_schema_path(
    schema: pa.Schema, parts: list[str]
) -> Optional[pa.Field[Any]]:
    if not parts or parts[0] not in schema.names:
        return None
    field: pa.Field[Any] = schema.field(parts[0])
    for part in parts[1:]:
        dtype = field.type
        if not pa.types.is_struct(dtype):
            return None
        struct_type = cast(Any, dtype)
        next_field: Optional[pa.Field[Any]] = None
        for index in range(struct_type.num_fields):
            candidate: pa.Field[Any] = struct_type.field(index)
            if candidate.name == part:
                next_field = candidate
                break
        if next_field is None:
            return None
        field = next_field
    return field


def _resolve_blob_range_plan(
    schema: pa.Schema,
    columns: Any,
    blob_ranges: dict[str, tuple[int, int]],
    with_metadata: bool = False,
) -> dict[str, str]:
    """Map each ranged source column to its projected output column name."""
    field_names = set(schema.names)
    for column in blob_ranges:
        if column not in field_names:
            raise ValueError(
                f"blob_ranges column {column!r} is not a top-level column "
                "of the Lance dataset"
            )
        if _is_blob_field(schema.field(column)) != "v2":
            raise ValueError(f"blob_ranges column {column!r} is not a Blob v2 column")

    # (output_name, direct source column if the projection is a direct reference)
    projections: list[tuple[str, Optional[str]]] = []
    expressions: list[tuple[str, str, Optional[list[str]]]] = []
    if columns is None:
        projections.extend((field.name, field.name) for field in schema)
    elif isinstance(columns, dict):
        for output_name, expression in columns.items():
            if not isinstance(output_name, str) or not output_name:
                raise ValueError(
                    "columns mapping keys must be non-empty strings, "
                    f"got {output_name!r}"
                )
            if not isinstance(expression, str):
                raise ValueError(
                    f"columns[{output_name!r}] must be an expression string, "
                    f"got {expression!r}"
                )
            source = _direct_column_reference(expression, field_names)
            projections.append((output_name, source))
            if source is None:
                expressions.append(
                    (output_name, expression, _sql_path_parts(expression))
                )
    elif isinstance(columns, list | tuple):
        for entry in columns:
            if not isinstance(entry, str):
                raise ValueError(f"columns entries must be strings, got {entry!r}")
            if entry == "*":
                projections.extend((field.name, field.name) for field in schema)
                continue
            source = entry if entry in field_names else None
            projections.append((entry, source))
            if source is None and entry != "_rowid":
                expressions.append((entry, entry, entry.split(".")))
    else:
        raise ValueError(
            "columns must be a list, tuple, or dict when blob_ranges is set, "
            f"got {type(columns).__name__}"
        )

    for output_name, _ in projections:
        if output_name == "_rowaddr" or (with_metadata and output_name == "_fragid"):
            raise ValueError(
                f"projected output column {output_name!r} conflicts with "
                "Lance row metadata when blob_ranges is set"
            )

    projected_v2: dict[str, list[str]] = {}
    projected_nested_blob: list[str] = []
    for output_name, source in projections:
        if source is None:
            continue
        field = schema.field(source)
        kind = _is_blob_field(field)
        if kind == "legacy":
            raise ValueError(
                f"column {source!r} is a legacy blob column; legacy blob columns "
                "are not supported with blob_ranges"
            )
        if kind == "v2":
            projected_v2.setdefault(source, []).append(output_name)
        elif _contains_blob(field):
            projected_nested_blob.append(output_name)
    if projected_nested_blob:
        raise ValueError(
            "nested Blob v2 columns cannot be used with blob_ranges: "
            f"{projected_nested_blob!r}"
        )

    for output_name, expression, path_parts in expressions:
        path_field = (
            _resolve_schema_path(schema, path_parts) if path_parts is not None else None
        )
        if path_field is None:
            raise ValueError(
                f"columns[{output_name!r}] expression {expression!r} cannot be "
                "statically proven free of Blob v2 columns; project Blob v2 "
                "columns directly instead"
            )
        if _contains_blob(path_field):
            raise ValueError(
                f"columns[{output_name!r}] expression {expression!r} must not "
                "reference a blob column; project Blob v2 columns directly instead"
            )

    for source, outputs in projected_v2.items():
        if source not in blob_ranges:
            raise ValueError(
                f"projected Blob v2 column {outputs[0]!r} is missing from "
                "blob_ranges; list every projected Blob v2 column"
            )
    plan: dict[str, str] = {}
    for column in blob_ranges:
        outputs = projected_v2.get(column, [])
        if not outputs:
            raise ValueError(f"blob_ranges column {column!r} is not projected directly")
        if len(outputs) > 1:
            raise ValueError(
                f"blob_ranges column {column!r} is projected more than once "
                f"({outputs!r})"
            )
        plan[column] = outputs[0]
    return plan


def _read_blob_range_values(
    lance_ds: lance.LanceDataset,
    blob_column: str,
    requests: list[tuple[int, int, int]],
    io_buffer_size: Optional[int],
) -> list[Optional[bytes]]:
    results = lance_ds.read_blob_ranges(
        blob_column,
        requests,
        selector="addresses",
        io_buffer_size=io_buffer_size,
        preserve_order=True,
    )
    if len(results) != len(requests):
        raise RuntimeError(
            f"read_blob_ranges for column {blob_column!r} returned "
            f"{len(results)} results for {len(requests)} requests"
        )
    values: list[Optional[bytes]] = [None] * len(requests)
    seen = [False] * len(requests)
    for request_index, row_address, data in results:
        if (
            isinstance(request_index, bool)
            or not isinstance(request_index, int)
            or not 0 <= request_index < len(requests)
        ):
            raise RuntimeError(
                f"read_blob_ranges for column {blob_column!r} returned invalid "
                f"request_index {request_index!r}"
            )
        if seen[request_index]:
            raise RuntimeError(
                f"read_blob_ranges for column {blob_column!r} returned duplicate "
                f"request_index {request_index}"
            )
        expected_address = requests[request_index][0]
        if row_address != expected_address:
            raise RuntimeError(
                f"read_blob_ranges for column {blob_column!r} returned "
                f"row_address {row_address!r} for request {request_index}, "
                f"expected {expected_address!r}"
            )
        seen[request_index] = True
        values[request_index] = data
    if not all(seen):
        missing = seen.index(False)
        raise RuntimeError(
            f"read_blob_ranges for column {blob_column!r} returned no result "
            f"for request_index {missing}"
        )
    return values


def _read_fragments(
    fragment_ids: list[int],
    lance_ds: lance.LanceDataset,
    scanner_options: dict[str, Any],
    with_metadata: bool = False,
    blob_ranges: Optional[dict[str, tuple[int, int]]] = None,
    blob_io_buffer_size: Optional[int] = None,
) -> Iterator[pa.Table]:
    """Read Lance fragments in batches.

    By default Lance blob columns are returned as raw bytes by
    ``blob_handling="all_binary"`` rather than struct-based descriptors. That
    keeps the scan's own row ordering, so no ``take_blobs`` pass and no temporary
    row-ID column are needed.

    When ``blob_ranges`` is set, the scan returns descriptor structs plus row
    addresses and each batch replaces every ranged Blob v2 column with a plain
    ``large_binary`` column materialized by ``read_blob_ranges``.

    NOTE: Use fragment ids, instead of fragments as parameter, because pickling
    :class:`lance.LanceFragment` is expensive.
    """
    # Resolve fragments
    fragments = [lance_ds.get_fragment(id) for id in fragment_ids]

    # Copy scanner options so we can safely mutate
    scan_opts: dict[str, Any] = dict(scanner_options)
    scan_opts["fragments"] = fragments
    blob_range_plan: Optional[dict[str, str]] = None
    if blob_ranges is not None:
        _validate_blob_range_scanner_options(scan_opts)
        if isinstance(scan_opts.get("columns"), tuple):
            scan_opts["columns"] = list(scan_opts["columns"])
        scan_opts["blob_handling"] = "blobs_descriptions"
        scan_opts["with_row_address"] = True
        blob_range_plan = _resolve_blob_range_plan(
            _raw_dataset_schema(lance_ds),
            scan_opts.get("columns"),
            blob_ranges,
            with_metadata=with_metadata,
        )
    else:
        if any(_is_blob_field(field) for field in lance_ds.schema):
            scan_opts.setdefault("blob_handling", "all_binary")
        if with_metadata:
            scan_opts["with_row_address"] = True

    scanner = lance_ds.scanner(**scan_opts)

    for batch in scanner.to_reader():
        table = pa.Table.from_batches([batch])

        # ``all_binary`` exposes blob v2 bytes as LargeBinary carrying an
        # unnamed Arrow extension marker. Ray should see a plain LargeBinary
        # field. Strip only that exact marker: a named extension's metadata
        # also contains ARROW:extension:name, and dropping it would lose the
        # extension's identity. The legacy blob marker stays as well.
        for index, field in enumerate(table.schema):
            if (
                field.type == pa.large_binary()
                and field.metadata == _BLOB_V2_SCAN_METADATA
            ):
                table = table.set_column(
                    index,
                    pa.field(field.name, pa.large_binary(), nullable=field.nullable),
                    table.column(index),
                )

        if blob_range_plan is not None and blob_ranges is not None:
            if "_rowaddr" not in table.column_names:
                raise RuntimeError(
                    "blob_ranges scan did not return the _rowaddr column"
                )
            row_addresses = cast("list[int]", table.column("_rowaddr").to_pylist())
            for source_column, output_column in blob_range_plan.items():
                offset, length = blob_ranges[source_column]
                requests = [
                    (row_address, offset, length) for row_address in row_addresses
                ]
                values = (
                    _read_blob_range_values(
                        lance_ds, source_column, requests, blob_io_buffer_size
                    )
                    if requests
                    else []
                )
                output_index = table.schema.get_field_index(output_column)
                if output_index == -1:
                    raise RuntimeError(
                        "blob_ranges projection did not return output column "
                        f"{output_column!r}"
                    )
                output_field = table.schema.field(output_index)
                table = table.set_column(
                    output_index,
                    pa.field(
                        output_field.name,
                        pa.large_binary(),
                        nullable=_raw_dataset_schema(lance_ds)
                        .field(source_column)
                        .nullable,
                    ),
                    pa.array(values, type=pa.large_binary()),
                )

        if with_metadata and "_rowaddr" in table.column_names:
            rowaddr_col = table.column("_rowaddr")
            # Keep the shift unsigned: a plain Python int would box as int64
            # and cast _rowaddr's uint64 values to signed int64.
            fragid_values = pc.shift_right(rowaddr_col, pa.scalar(32, type=pa.uint64()))
            table = table.append_column("_fragid", fragid_values)

        if not with_metadata and "_rowaddr" in table.column_names:
            table = table.drop_columns(["_rowaddr"])

        yield table
