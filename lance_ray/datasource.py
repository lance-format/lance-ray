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
    DatasetAnchor,
    array_split,
    open_anchor,
    open_dataset,
    share_anchor,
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
        columns: Optional[list[str]] = None,
        filter: Optional[str] = None,
        storage_options: Optional[dict[str, str]] = None,
        scanner_options: Optional[dict[str, Any]] = None,
        dataset_options: Optional[dict[str, Any]] = None,
        base_store_params: Optional[dict[str, dict[str, Any]]] = None,
        fragment_ids: Optional[list[int]] = None,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[dict[str, str]] = None,
        with_metadata: bool = False,
    ):
        _check_import(self, module="lance", package="pylance")

        options = dict(dataset_options or {})
        dataset_base_store_params = options.pop("base_store_params", None)
        if (
            base_store_params is not None
            and dataset_base_store_params is not None
            and base_store_params != dataset_base_store_params
        ):
            raise ValueError(
                "'base_store_params' conflicts with "
                "dataset_options['base_store_params']"
            )
        base_store_params = (
            base_store_params
            if base_store_params is not None
            else dataset_base_store_params
        )
        self._scanner_options = scanner_options or {}
        if columns is not None:
            self._scanner_options["columns"] = columns
        if filter is not None:
            self._scanner_options["filter"] = filter

        worker_options = {
            key: options[key]
            for key in (
                "block_size",
                "metadata_cache_size_bytes",
                "index_cache_size_bytes",
                "index_cache_size",
            )
            if key in options
        }
        self._lance_ds: Optional[lance.LanceDataset] = open_dataset(
            uri,
            storage_options,
            namespace_impl,
            namespace_properties,
            table_id,
            base_store_params=base_store_params,
            dataset_options=options,
        )
        self.anchor_ref = share_anchor(
            DatasetAnchor.from_dataset(
                self._lance_ds,
                namespace_impl,
                namespace_properties,
                table_id,
                **worker_options,
            )
        )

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

        self._fragments: Optional[list[lance.LanceFragment]] = None

    def __getstate__(self) -> dict[str, Any]:
        # Ray may plan read tasks in another process. Rebuild local handles
        # there from the same snapshot, including the namespace credential provider.
        return {**self.__dict__, "_lance_ds": None, "_fragments": None}

    @property
    def lance_dataset(self) -> lance.LanceDataset:
        if self._lance_ds is None:
            self._lance_ds = open_anchor(self.anchor_ref)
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

    def get_read_tasks(
        self, parallelism: int, *args: Any, **kwargs: Any
    ) -> list[ReadTask]:
        if not self.fragments:
            return []

        read_tasks: list[ReadTask] = []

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

            # Ray 2.48+ no longer has the schema argument...
            if "schema" in inspect.signature(BlockMetadata.__init__).parameters:
                # TODO(chengsu): Take column projection into consideration for schema.
                metadata = BlockMetadata(
                    num_rows=num_rows,
                    schema=fragments[0].schema,  # type: ignore[call-arg]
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
                    self.anchor_ref,
                    self._scanner_options,
                    self._retry_params,
                    self._with_metadata,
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
    anchor_ref: Any,
    scanner_options: dict[str, Any],
    retry_params: dict[str, Any],
    with_metadata: bool = False,
) -> Iterator[pa.Table]:
    lance_ds = open_anchor(anchor_ref)

    return call_with_retry(
        partial(
            _read_fragments, fragment_ids, lance_ds, scanner_options, with_metadata
        ),
        **retry_params,
    )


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


def _read_fragments(
    fragment_ids: list[int],
    lance_ds: lance.LanceDataset,
    scanner_options: dict[str, Any],
    with_metadata: bool = False,
) -> Iterator[pa.Table]:
    """Read Lance fragments in batches.

    Lance blob columns are returned as raw bytes by ``blob_handling="all_binary"``
    rather than struct-based descriptors. That keeps the scan's own row ordering,
    so no ``take_blobs`` pass and no temporary row-ID column are needed.

    NOTE: Use fragment ids, instead of fragments as parameter, because pickling
    :class:`lance.LanceFragment` is expensive.
    """
    # Resolve fragments
    fragments = [lance_ds.get_fragment(id) for id in fragment_ids]

    # Copy scanner options so we can safely mutate
    scan_opts: dict[str, Any] = dict(scanner_options)
    scan_opts["fragments"] = fragments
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

        if with_metadata and "_rowaddr" in table.column_names:
            rowaddr_col = table.column("_rowaddr")
            # pyarrow-stubs has no overload for shifting an array by a
            # plain Python int, and types the result as a scalar.
            fragid_values = cast(
                "pa.ChunkedArray[Any]",
                pc.cast(pc.shift_right(rowaddr_col, 32), pa.uint64()),
            )
            table = table.append_column("_fragid", fragid_values)

        if not with_metadata:
            for col in ("_rowaddr", "_fragid"):
                if col in table.column_names:
                    table = table.drop_columns([col])

        yield table
