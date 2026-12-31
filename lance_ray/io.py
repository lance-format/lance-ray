"""
I/O operations for Lance-Ray integration.
"""

import pickle
from collections.abc import Callable, Iterator
from itertools import chain
from typing import TYPE_CHECKING, Any, Literal, Optional, cast

import pyarrow as pa
import pyarrow.compute as pc
import ray
from lance.blob import BlobType
from lance.dataset import LanceDataset, LanceOperation
from lance.fragment import LanceFragment
from lance.udf import BatchUDF
from ray.data import Dataset, read_datasource
from ray.util.multiprocessing import Pool

from .datasink import LanceDatasink
from .datasource import LanceDatasource
from .fragment import prepare_fragment_write_options
from .utils import (
    APPEND_URI_NAMESPACE_CONFLICT,
    absolute_uri,
    get_namespace_kwargs,
    has_namespace_params,
    materialize_initial_bases,
    normalize_initial_bases,
    resolve_namespace_table,
    resolve_namespace_table_details,
    validate_uri_or_namespace,
    with_resolved_uri,
)

if TYPE_CHECKING:
    from lance.types import ReaderLike

    TransformType = (
        dict[str, str]
        | BatchUDF
        | ReaderLike
        | Callable[[pa.RecordBatch], pa.RecordBatch]
    )

    #: ``add_columns_from`` hands each batch to the transform as a mapping of
    #: column name to a list of Python values, and expects only the new columns
    #: back. See the ``add_columns_from`` docstring.
    BatchDictTransform = Callable[
        [dict[str, list[Any]]], dict[str, Any] | pa.RecordBatch | pa.Table
    ]
    TransformFromType = dict[str, str] | BatchUDF | ReaderLike | BatchDictTransform


def read_lance(
    uri: Optional[str] = None,
    *,
    table_id: Optional[list[str]] = None,
    columns: Optional[list[str] | dict[str, str]] = None,
    filter: Optional[str] = None,
    storage_options: Optional[dict[str, Any]] = None,
    base_store_params: Optional[dict[str, dict[str, Any]]] = None,
    scanner_options: Optional[dict[str, Any]] = None,
    dataset_options: Optional[dict[str, Any]] = None,
    fragment_ids: Optional[list[int]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    with_metadata: bool = False,
    blob_ranges: Optional[dict[str, tuple[int, int]]] = None,
    blob_io_buffer_size: Optional[int] = None,
) -> Dataset:
    """
    Create a :class:`~ray.data.Dataset` from a
    `Lance Dataset <https://lancedb.github.io/lance-python-doc/all-modules.html#lance.LanceDataset>`_.

    Examples:
        Using a URI directly:
        >>> import lance_ray as lr
        >>> ds = lr.read_lance( # doctest: +SKIP
        ...     uri="./db_name.lance",
        ...     columns=["image", "label"],
        ...     filter="label = 2 AND text IS NOT NULL",
        ... )

        Using namespace_impl and namespace_properties:
        >>> ds = lr.read_lance( # doctest: +SKIP
        ...     namespace_impl="dir",
        ...     namespace_properties={"root": "/path/to/tables"},
        ...     table_id=["my_table"],
        ...     columns=["image", "label"],
        ... )

    Args:
        uri: The URI of the Lance dataset to read from. Local file paths, S3, and GCS
            are supported. Either uri OR (namespace_impl + namespace_properties + table_id)
            must be provided.
        table_id: The table identifier as a list of strings. Must be provided together
            with namespace_impl and namespace_properties.
        columns: The columns to read, either a list of names or a mapping from
            output names to SQL expressions. By default, all columns are read.
        filter: Read returns only the rows matching the filter. By default, no
            filter is applied.
        storage_options: Extra options that make sense for a particular storage
            connection. This is used to store connection parameters like credentials,
            endpoint, etc. For more information, see `Object Store Configuration <https://lancedb.github.io/lance/guide/object_store/>`_.
        base_store_params: Runtime-only storage options keyed by registered
            base path URI. Used for BlobV2 references that live outside the
            dataset root.
        scanner_options: Additional options to configure the `LanceDataset.scanner()`
            method, such as `batch_size`. For more information,
            see `Lance API doc <https://lancedb.github.io/lance-python-doc/all-modules.html#lance.LanceDataset.scanner>`_
        dataset_options: Additional options to configure the `LanceDataset` instance.
            This can include options like `version`, `block_size`, etc. For more
            information, see `Lance API doc <https://lancedb.github.io/lance-python-doc/all-modules.html#lance.LanceDataset>`_.
        fragment_ids: The fragment IDs to read. If provided, only the fragments with the given IDs will be read.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with namespace_properties and table_id.
        namespace_properties: Properties for connecting to the namespace.
            Used together with namespace_impl and table_id.
        ray_remote_args: kwargs passed to :func:`ray.remote` in the read tasks.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        with_metadata: If True, include ``_rowaddr`` and ``_fragid`` columns in the
            output. ``_rowaddr`` is a ``UInt64`` encoding ``(fragment_id << 32) |
            row_offset``. ``_fragid`` is the fragment ID derived from ``_rowaddr``.
            These columns are needed for :func:`add_columns_from`. Default is False.
        blob_ranges: Opt-in byte-range reads for Blob v2 columns. Maps each
            top-level Blob v2 column name in the Lance dataset to a constant
            ``(offset, length)`` window read for every row. Keys are source column
            names, not output aliases. Every projected Blob v2 column must be
            listed, and each ranged column must be projected directly (an
            unaliased column name or a direct alias such as
            ``{"payload": "blob"}``). Other projected fields must be direct
            columns or simple column paths; complex expressions and wildcards
            are rejected because they cannot be proven free of Blob v2.
            Legacy blob columns and nested Blob v2 columns are not supported
            with ``blob_ranges``. Null blobs return
            null, empty ranges on non-null blobs return ``b""``, and ranges on
            non-null blobs must fit within the blob size or the read fails.
            Ranged columns are returned as plain ``large_binary`` columns.
            ``blob_handling`` and ``with_row_address`` cannot be set in
            ``scanner_options``. Each worker materializes one batch of ranges at
            a time per ranged column, so peak worker memory grows with the
            requested bytes of a batch; lower ``scanner_options["batch_size"]``
            to bound it. Default is None, which keeps full-payload reads.
        blob_io_buffer_size: Positive integer overriding the I/O buffer size
            pylance uses while materializing ``blob_ranges``. Requires
            ``blob_ranges``. Default is None, which uses pylance's default.

    Returns:
        A :class:`~ray.data.Dataset` producing records read from the Lance dataset.
    """  # noqa: E501
    validate_uri_or_namespace(uri, namespace_impl, table_id)

    datasource = LanceDatasource(
        uri=uri,
        table_id=table_id,
        columns=columns,
        filter=filter,
        storage_options=storage_options,
        base_store_params=base_store_params,
        scanner_options=scanner_options,
        dataset_options=dataset_options,
        fragment_ids=fragment_ids,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
        with_metadata=with_metadata,
        blob_ranges=blob_ranges,
        blob_io_buffer_size=blob_io_buffer_size,
    )

    return cast(
        Dataset,
        read_datasource(
            datasource=datasource,
            ray_remote_args=ray_remote_args or {},
            concurrency=concurrency,
            override_num_blocks=override_num_blocks,
        ),
    )


def write_lance(
    ds: Dataset,
    uri: Optional[str] = None,
    *,
    table_id: Optional[list[str]] = None,
    schema: Optional[pa.Schema] = None,
    mode: Literal["create", "append", "overwrite"] = "create",
    min_rows_per_file: int = 1024 * 1024,
    max_rows_per_file: int = 64 * 1024 * 1024,
    max_bytes_per_file: Optional[int] = None,
    data_storage_version: Optional[str] = None,
    enable_stable_row_ids: bool = False,
    storage_options: Optional[dict[str, Any]] = None,
    base_store_params: Optional[dict[str, dict[str, Any]]] = None,
    initial_bases: Optional[list[Any]] = None,
    target_bases: Optional[list[str]] = None,
    target_all_bases: Optional[bool] = None,
    external_blob_mode: Literal["reference", "ingest"] = "reference",
    allow_external_blob_outside_bases: bool = False,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    concurrency: Optional[int] = None,
    # Streaming parameters (only effective when stream=True)
    stream: bool = False,
    batch_size: Optional[int] = None,
    resume_rows: int = 0,
) -> None:
    """Write the dataset to a Lance dataset.

    Examples:
        Using a URI directly:
        .. testcode::
            import lance_ray as lr
            import pandas as pd

            docs = [{"title": "Lance data sink test"} for key in range(4)]
            ds = ray.data.from_pandas(pd.DataFrame(docs))
            lr.write_lance(ds, "/tmp/data/")

        Using namespace_impl and namespace_properties:
        .. testcode::
            import lance_ray as lr
            import pandas as pd

            docs = [{"title": "Lance data sink test"} for key in range(4)]
            ds = ray.data.from_pandas(pd.DataFrame(docs))
            lr.write_lance(  # doctest: +SKIP
                ds,
                namespace_impl="dir",
                namespace_properties={"root": "/tmp/tables"},
                table_id=["my_table"],
            )

    Args:
        ds: The Ray dataset to write.
        uri: The path to the destination Lance dataset. Can only be provided together
            with namespace parameters when creating a new dataset (mode='create' or
            'overwrite'), where it is used as the requested table location and must
            match the location the namespace reports.
        table_id: The table identifier as a list of strings. Must be provided together
            with namespace_impl and namespace_properties.
        schema: The schema of the dataset. If not provided, it is inferred from the data.
        mode: The write mode. Can be "create", "append", or "overwrite".
        min_rows_per_file: The minimum number of rows per file.
        max_rows_per_file: The maximum number of rows per file.
        max_bytes_per_file: The maximum number of bytes per file. This is a soft
            limit. If not provided, the PyLance default is used.
        data_storage_version: The version of the data storage format to use. Newer versions are more
            efficient but require newer versions of lance to read. The default
            (None) uses PyLance's stable format. Legacy blob columns require an
            explicit compatible version such as "2.1".
        enable_stable_row_ids: Enable stable row IDs for the dataset and all
            fragments written by this operation. Default is False.
        storage_options: The storage options for the writer. Default is None.
        base_store_params: Runtime-only storage options keyed by registered
            base path URI. Used for BlobV2 references that live outside the
            dataset root.
        initial_bases: Lance DatasetBasePath objects to register when creating
            a new dataset.
        target_bases: References to base paths where data should be written.
            Each string is resolved by matching base name or base path URI
            from registered bases.  In CREATE mode, references must match
            bases in ``initial_bases``.  In APPEND/OVERWRITE modes,
            references must match bases in the existing manifest.
        target_all_bases: Select all registered bases, including primary storage
            when True and excluding it when False. None preserves the default.
            Mutually exclusive with non-empty target_bases. Round-robin restarts
            for each write task or streaming batch, not across the dataset.
        external_blob_mode: How external blob URIs are handled on write.
            ``"reference"`` stores external blob references, while ``"ingest"``
            reads external bytes and writes them into Lance-managed storage.
        allow_external_blob_outside_bases: Allow external blob references that
            do not map to a registered non-dataset-root base path. Only applies
            when ``external_blob_mode="reference"``.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with namespace_properties and table_id.
        namespace_properties: Properties for connecting to the namespace.
            Used together with namespace_impl and table_id.
        stream: Enable incremental batch streaming write. Default False.
        batch_size: Batch size when streaming. If None, defaults to 1024.
        resume_rows: Number of leading rows to skip when streaming (for resume).
    """
    _validate_write_args(uri, namespace_impl, table_id, mode)
    if initial_bases and mode != "create":
        raise ValueError("'initial_bases' can only be used with mode='create'")
    allow_external_blob_outside_bases = prepare_fragment_write_options(
        target_bases=target_bases,
        target_all_bases=target_all_bases,
        base_store_params=base_store_params,
        external_blob_mode=external_blob_mode,
        allow_external_blob_outside_bases=allow_external_blob_outside_bases,
        stacklevel=2,
    )
    initial_bases = normalize_initial_bases(initial_bases)
    if data_storage_version is None:
        write_schema = schema
        if write_schema is None:
            ray_schema = ds.schema()
            if ray_schema is not None and isinstance(ray_schema.base_schema, pa.Schema):
                write_schema = ray_schema.base_schema
        _validate_legacy_blob_storage_version(write_schema)

    # Fast path: non-streaming write using the Datasink API.
    if not stream:
        datasink = LanceDatasink(
            uri,
            table_id=table_id,
            schema=schema,
            mode=mode,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
            max_bytes_per_file=max_bytes_per_file,
            data_storage_version=data_storage_version,
            enable_stable_row_ids=enable_stable_row_ids,
            storage_options=storage_options,
            base_store_params=base_store_params,
            initial_bases=initial_bases,
            target_bases=target_bases,
            target_all_bases=target_all_bases,
            external_blob_mode=external_blob_mode,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
        )

        ds.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args or {},
            concurrency=concurrency,
        )
        return

    # Streaming path: commit one fragment per batch to minimize memory usage.
    import lance

    if (namespace_impl is not None or namespace_properties is not None) and table_id:
        raise ValueError(
            "Streaming write with 'namespace_impl' + 'table_id' is not supported; "
            "use non-stream mode or provide a direct 'uri'.",
        )

    if uri is None:
        raise ValueError(
            "Streaming write requires 'uri' to be provided when no namespace is used.",
        )

    dest_uri: str = uri
    dest_exists = False
    dest_version: Optional[int] = None
    base_store_params_kwargs: dict[str, Any] = {}
    if base_store_params:
        base_store_params_kwargs = {"base_store_params": base_store_params}

    try:
        _dest = lance.LanceDataset(
            dest_uri,
            storage_options=storage_options,
            **base_store_params_kwargs,
        )
        dest_exists = True
        dest_version = _dest.version
    except Exception:
        dest_exists = False
        dest_version = None

    # Enforce mode semantics.
    if mode == "create" and dest_exists:
        raise ValueError("Destination exists but mode='create' was specified.")
    if mode == "append" and not dest_exists:
        raise ValueError("Destination does not exist but mode='append' was specified.")

    from .fragment import LanceFragmentWriter

    effective_batch_size = batch_size if batch_size is not None else 1024

    rows_seen = 0
    first_commit_done = False

    for batch in ds.iter_batches(
        batch_size=effective_batch_size, batch_format="pyarrow"
    ):
        # Convert to pyarrow.Table if needed.
        # ``batch_format="pyarrow"`` yields ``pa.Table``; the mapping branch is
        # only a safeguard for older Ray releases.
        tbl = (
            batch
            if isinstance(batch, pa.Table)
            else pa.Table.from_pydict(cast("dict[str, Any]", batch))
        )

        # Apply resume_rows skipping across batches.
        if resume_rows > rows_seen:
            to_skip = min(resume_rows - rows_seen, tbl.num_rows)
            rows_seen += to_skip
            if to_skip >= tbl.num_rows:
                # Whole batch skipped.
                continue
            tbl = tbl.slice(to_skip)

        # Skip empty batches (possible after slicing).
        if tbl.num_rows == 0:
            continue

        # Write this batch as one fragment and collect metadata.
        fragment_initial_bases = (
            initial_bases if mode == "create" and not first_commit_done else None
        )
        writer = LanceFragmentWriter(
            uri=dest_uri,
            schema=schema,  # if None, writer infers from first batch (preserves Arrow metadata)
            max_rows_per_file=max_rows_per_file,
            max_bytes_per_file=max_bytes_per_file,
            max_rows_per_group=min_rows_per_file,  # keep naming aligned with v1 semantics
            data_storage_version=data_storage_version,
            enable_stable_row_ids=enable_stable_row_ids,
            storage_options=storage_options,
            base_store_params=base_store_params,
            initial_bases=fragment_initial_bases,
            target_bases=target_bases,
            target_all_bases=target_all_bases,
            external_blob_mode=external_blob_mode,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            namespace_impl=None,
            namespace_properties=None,
            table_id=None,
        )
        frag_tbl = writer(tbl)
        fragments: list[Any] = []
        schema_obj: Optional[pa.Schema] = None
        frag_col = cast("list[bytes]", frag_tbl.column("fragment").to_pylist())
        sch_col = cast("list[bytes]", frag_tbl.column("schema").to_pylist())
        for frag_bytes, schema_bytes in zip(frag_col, sch_col, strict=False):
            fragment = pickle.loads(frag_bytes)
            fragments.append(fragment)
            schema_obj = pickle.loads(schema_bytes)

        if schema_obj is None:
            raise RuntimeError(
                "LanceFragmentWriter returned no fragments for a non-empty batch"
            )

        # Commit after each batch.
        op: LanceOperation.BaseOperation
        if not first_commit_done:
            # First commit: respect mode.
            if mode in ("create", "overwrite") or not dest_exists:
                op = LanceOperation.Overwrite(
                    schema_obj,
                    fragments,
                    initial_bases=(
                        materialize_initial_bases(initial_bases)
                        if mode == "create"
                        else None
                    ),
                )
                LanceDataset.commit(
                    dest_uri,
                    op,
                    read_version=None,
                    storage_options=storage_options,
                    enable_stable_row_ids=enable_stable_row_ids,
                    **base_store_params_kwargs,
                )
                first_commit_done = True
                dest_exists = True
                try:
                    _dest = lance.LanceDataset(
                        dest_uri,
                        storage_options=storage_options,
                        **base_store_params_kwargs,
                    )
                    dest_version = _dest.version
                except Exception:
                    dest_version = None
            elif mode == "append":
                op = LanceOperation.Append(fragments)
                LanceDataset.commit(
                    dest_uri,
                    op,
                    read_version=dest_version,
                    storage_options=storage_options,
                    enable_stable_row_ids=enable_stable_row_ids,
                    **base_store_params_kwargs,
                )
                first_commit_done = True
                try:
                    _dest = lance.LanceDataset(
                        dest_uri,
                        storage_options=storage_options,
                        **base_store_params_kwargs,
                    )
                    dest_version = _dest.version
                except Exception:
                    pass
            else:
                # Fallback: overwrite.
                op = LanceOperation.Overwrite(
                    schema_obj,
                    fragments,
                    initial_bases=(
                        materialize_initial_bases(initial_bases)
                        if mode == "create"
                        else None
                    ),
                )
                LanceDataset.commit(
                    dest_uri,
                    op,
                    read_version=None,
                    storage_options=storage_options,
                    enable_stable_row_ids=enable_stable_row_ids,
                    **base_store_params_kwargs,
                )
                first_commit_done = True
        else:
            # Subsequent commits always append.
            op = LanceOperation.Append(fragments)
            LanceDataset.commit(
                dest_uri,
                op,
                read_version=dest_version,
                storage_options=storage_options,
                enable_stable_row_ids=enable_stable_row_ids,
                **base_store_params_kwargs,
            )
            try:
                _dest = lance.LanceDataset(
                    dest_uri,
                    storage_options=storage_options,
                    **base_store_params_kwargs,
                )
                dest_version = _dest.version
            except Exception:
                pass

        rows_seen += tbl.num_rows


def _projects_blob_v2(dataset: LanceDataset, columns: Optional[list[str]]) -> bool:
    def contains_blob(field: "pa.Field[Any]") -> bool:
        dtype = field.type
        if isinstance(dtype, BlobType):
            return True
        # Lance projects a V2 Blob as a packed descriptor struct.
        metadata = field.metadata or {}
        if metadata.get(b"lance-encoding:blob") == b"true":
            return (
                pa.types.is_struct(dtype)
                and metadata.get(b"lance-encoding:packed") == b"true"
            )
        return any(contains_blob(dtype.field(i)) for i in range(dtype.num_fields))

    if not any(contains_blob(field) for field in dataset.schema):
        return False
    if columns is None:
        return True
    return any(
        contains_blob(field)
        for field in dataset.scanner(columns=columns).projected_schema
    )


def _blob_transform_reader(
    fragment: LanceFragment,
    transform: Callable[[pa.RecordBatch], Any],
    columns: Optional[list[str]],
    batch_size: Optional[int],
) -> pa.RecordBatchReader:
    output_schema = transform.output_schema if isinstance(transform, BatchUDF) else None
    if isinstance(transform, BatchUDF) and transform.cache is not None:
        raise ValueError("A checkpoint file cannot be used with fragment-level UDFs")
    # Open the scanner before merge_columns borrows the native fragment.
    batches = fragment.to_batches(
        columns=columns,
        batch_size=batch_size,
        blob_handling="all_binary",
        batch_readahead=1,
    )

    def transformed_batches() -> Iterator[pa.RecordBatch]:
        nonlocal output_schema
        for batch in batches:
            if not batch.num_rows:
                continue
            output = transform(batch)
            if not isinstance(output, pa.RecordBatch):
                import pandas as pd

                if not isinstance(output, pd.DataFrame):
                    raise TypeError(
                        "A column transform must return a RecordBatch or DataFrame"
                    )
                output = pa.RecordBatch.from_pandas(output)
            if output.num_rows != batch.num_rows:
                raise ValueError("A column transform must return one row per input row")
            if output_schema is None:
                output_schema = output.schema
            elif output.schema != output_schema:
                raise ValueError(
                    f"Expected transform schema {output_schema}, got {output.schema}"
                )
            yield output

    outputs = transformed_batches()
    first = next(outputs, None)
    if output_schema is None:
        raise ValueError("Cannot infer the transform schema from an empty fragment")
    return pa.RecordBatchReader.from_batches(
        output_schema, chain((first,), outputs) if first is not None else ()
    )


def _handle_fragment(
    uri: str,
    transform: "TransformType",
    read_columns: Optional[list[str]] = None,
    batch_size: Optional[int] = None,
    reader_schema: Optional[pa.Schema] = None,
    read_version: Optional[int | str] = None,
    storage_options: Optional[dict[str, Any]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    read_blob_payloads: bool = False,
) -> Callable[[int], tuple[bytes, bytes]]:
    """
    Handle a fragment of a Lance dataset.
    """

    def func(fragment_id: int) -> tuple[bytes, bytes]:
        namespace_kwargs = get_namespace_kwargs(
            namespace_impl, namespace_properties, table_id
        )

        lance_ds = LanceDataset(
            uri=uri,
            storage_options=storage_options,
            version=read_version,
            **namespace_kwargs,
        )
        fragment = lance_ds.get_fragment(fragment_id)
        if fragment is None:
            raise ValueError(f"Fragment {fragment_id} does not exist in {uri}")
        values = transform
        if read_blob_payloads and callable(transform):
            values = _blob_transform_reader(
                fragment, transform, read_columns, batch_size
            )
        fragment_meta, schema = cast(
            "tuple[Any, Any]",
            fragment.merge_columns(values, read_columns, batch_size, reader_schema),
        )
        return pickle.dumps(fragment_meta), pickle.dumps(schema)

    return func


def add_columns(
    uri: Optional[str] = None,
    *,
    transform: "TransformType",
    filter: Optional[str] = None,
    read_columns: Optional[list[str]] = None,
    reader_schema: Optional[pa.Schema] = None,
    read_version: Optional[int | str] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    storage_options: Optional[dict[str, Any]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    batch_size: int = 1024,
    concurrency: Optional[int] = None,
) -> None:
    """
    Add columns to a Lance dataset, currently use ray.util.multiprocessing.Pool to implement it. ray.data API is hard to implement.

    Examples:
        Using a URI directly:
        >>> import lance_ray as lr
        >>> import pyarrow as pa
        >>> import pandas as pd
        >>> ds = ray.data.from_pandas(pd.DataFrame({"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"]}))
        >>> lr.write_lance(ds, "/tmp/data/")
        >>> def double_score(x: pa.RecordBatch) -> pa.RecordBatch:
        ...     df = x.to_pandas()
        ...     return pa.RecordBatch.from_pandas(
        ...         pd.DataFrame({"new_column": df["score"] * 2}),
        ...         schema=pa.schema([pa.field("new_column", pa.float64())]),
        ...     )
        >>> lr.add_columns("/tmp/data/", transform=double_score, concurrency=2)

    Args:
        uri: The path to the destination Lance dataset. If omitted, provide
            ``namespace_impl`` and ``table_id`` to resolve the location from
            the namespace.
        transform: The transform to apply to the dataset. It support a lot of types,
            see `LanceDB API doc https://lancedb.github.io/lance-python-doc/data-evolution.html ` for more details.
            When a callable reads Blob v2 columns, its input batches contain
            binary payloads. It must return one output row per input row.
        filter: The filter to apply to the dataset. It is not supported yet, will be
            supported when `get_fragments` support filter see
            `LanceDB API doc <https://lancedb.github.io/lance-python-doc/all-modules.html#lance.LanceDataset.get_fragments>`_.
        read_columns: The columns from the original dataset to read.
        reader_schema: The schema to use for the reader.
        read_version: The version to read.
        ray_remote_args: The arguments to pass to the ray remote function.
        storage_options: The storage options to use for the dataset.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with namespace_properties and table_id for credentials
            vending in distributed workers.
        namespace_properties: Properties for connecting to the namespace.
            Used together with namespace_impl and table_id for credentials vending.
        table_id: The table identifier as a list of strings.
            Used together with namespace_impl and namespace_properties for
            credentials vending.
        batch_size: The batch size to use for the reader.
        concurrency: The number of processes to use for the pool.
    """
    validate_uri_or_namespace(uri, namespace_impl, table_id)

    uri, storage_options = resolve_namespace_table(
        uri,
        storage_options,
        namespace_impl,
        namespace_properties,
        table_id,
    )

    namespace_kwargs = get_namespace_kwargs(
        namespace_impl, namespace_properties, table_id
    )

    lance_ds = LanceDataset(
        uri=uri,
        storage_options=storage_options,
        version=read_version,
        **namespace_kwargs,
    )
    fragment_ids = [f.metadata.id for f in lance_ds.get_fragments()]
    if isinstance(read_version, str):
        uri = with_resolved_uri(lance_ds).uri
    read_blob_payloads = callable(transform) and _projects_blob_v2(
        lance_ds, read_columns
    )
    pool = Pool(processes=concurrency, ray_remote_args=ray_remote_args)
    rst_futures = pool.map_async(
        _handle_fragment(
            uri,
            transform,
            read_columns,
            batch_size,
            reader_schema,
            lance_ds.version,
            storage_options,
            namespace_impl,
            namespace_properties,
            table_id,
            read_blob_payloads=read_blob_payloads,
        ),
        fragment_ids,
        chunksize=1,
    )
    try:
        result = rst_futures.get()
    except Exception as exc:
        raise RuntimeError(f"Failed to add columns: {exc}") from exc
    finally:
        pool.close()
        pool.join()

    commit_messages = []
    new_schema = None
    for fragment_meta, schema in result:
        commit_messages.append(pickle.loads(fragment_meta))
        schema = pickle.loads(schema)
        if new_schema is None:
            new_schema = schema
            continue
        if new_schema != schema:
            raise ValueError(
                f"Schema mismatch, previous schema: {new_schema}, new schema: {schema}"
            )
    if new_schema is None:
        raise ValueError("No schema for new fragment found")
    op = LanceOperation.Merge(commit_messages, new_schema)
    lance_ds.commit(
        uri,
        op,
        read_version=lance_ds.version,
        storage_options=storage_options,
        **namespace_kwargs,
    )


def _derive_fragid_from_rowaddr(batch: pa.Table) -> pa.Table:
    fragid = pc.shift_right(batch.column("_rowaddr"), pa.scalar(32, type=pa.uint64()))
    return batch.append_column("_fragid", fragid)


_COMMIT_MAX_RETRIES = 3
_COMMIT_RETRY_DELAY_S = 1.0


def _commit_with_retry(
    uri: str,
    op: LanceOperation.Merge,
    read_version: int,
    storage_options: dict[str, str],
    namespace_kwargs: dict[str, Any],
    original_fragments: set[int],
) -> None:
    last_exc = None
    for attempt in range(_COMMIT_MAX_RETRIES):
        try:
            LanceDataset.commit(
                uri,
                op,
                read_version=read_version,
                storage_options=storage_options,
                **namespace_kwargs,
            )
            return
        except Exception as exc:
            last_exc = exc
            if attempt < _COMMIT_MAX_RETRIES - 1:
                import time

                time.sleep(_COMMIT_RETRY_DELAY_S * (2**attempt))
                try:
                    current_ds = LanceDataset(
                        uri=uri, storage_options=storage_options, **namespace_kwargs
                    )
                    current_fragments = {
                        f.metadata.id for f in current_ds.get_fragments()
                    }
                    if current_fragments != original_fragments:
                        raise ValueError(
                            f"Concurrent write detected: fragment set changed from "
                            f"{sorted(original_fragments)} to {sorted(current_fragments)}. "
                            f"Cannot safely retry commit."
                        ) from exc
                except ValueError:
                    raise
                except Exception:
                    pass
    if last_exc is None:  # pragma: no cover - the loop always sets it
        raise RuntimeError("Commit failed without raising an exception")
    raise last_exc


@ray.remote
def _fill_null_fragment(
    uri: str,
    storage_options: dict[str, str],
    read_version: int,
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
    frag_id: int,
    null_udf: BatchUDF,
    batch_size: int,
) -> tuple[Any, Any]:
    ns_kwargs = get_namespace_kwargs(namespace_impl, namespace_properties, table_id)
    local_ds = LanceDataset(
        uri=uri,
        storage_options=storage_options,
        version=read_version,
        **ns_kwargs,
    )
    fragment = local_ds.get_fragment(frag_id)
    if fragment is None:
        raise ValueError(f"Fragment {frag_id} not found in Lance dataset at {uri}")
    return cast(
        "tuple[Any, Any]",
        fragment.merge_columns(null_udf, columns=None, batch_size=batch_size),
    )


def add_columns_from(
    uri: Optional[str] = None,
    *,
    transform: "TransformFromType",
    read_columns: Optional[list[str]] = None,
    read_version: Optional[int | str] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    storage_options: Optional[dict[str, Any]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    batch_size: int = 1024,
) -> None:
    """
    Add columns to a Lance dataset by applying a transform via Ray Data.

    Unlike :func:`add_columns` (which uses ``ray.util.multiprocessing.Pool``),
    this function uses Ray Data's distributed ``groupby().map_groups()`` so
    that per-fragment data stays on workers and the driver only collects small
    per-fragment commit metadata. This avoids materializing the entire dataset
    on the driver.

    The transform receives the original columns (plus ``_rowaddr`` / ``_fragid``
    for row alignment) and must return **only the new columns**. Row-address
    columns are handled automatically — you do not need to forward them.

    Examples:
        >>> import lance_ray as lr
        >>> import pyarrow as pa
        >>> import pandas as pd
        >>> ds = ray.data.from_pandas(pd.DataFrame({"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"]}))
        >>> lr.write_lance(ds, "/tmp/data/", max_rows_per_file=2)
        >>> def compute_name_len(batch):
        ...     return {"name_len": [len(x) for x in batch["name"]]}
        >>> lr.add_columns_from("/tmp/data/", transform=compute_name_len)

    Args:
        uri: The path to the destination Lance dataset. If omitted, provide
            ``namespace_impl`` and ``table_id`` to resolve the location from
            the namespace.
        transform: The transform to apply to each batch. It receives a dict
            mapping column names to Python lists (metadata columns like
            ``_rowaddr`` are excluded) and must return only the new columns
            as a dict or ``pa.RecordBatch``. Supported types are the same as
            :func:`add_columns`.
        read_columns: The columns from the original dataset to read and pass
            to the transform. If None, all columns are read.
        read_version: The version to read. If None, uses the latest version.
        ray_remote_args: kwargs passed to ``ray.remote`` for map_groups tasks.
        storage_options: The storage options to use for the dataset.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
        namespace_properties: Properties for connecting to the namespace.
        table_id: The table identifier as a list of strings.
        batch_size: The batch size to use for the reader inside merge_columns.
    """
    dataset_options: dict[str, Any] = {}
    if read_version is not None:
        dataset_options["version"] = read_version

    validate_uri_or_namespace(uri, namespace_impl, table_id)

    source = LanceDatasource(
        uri,
        columns=read_columns,
        dataset_options=dataset_options or None,
        storage_options=storage_options,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
        table_id=table_id,
        with_metadata=True,
    )
    planned = source.lance_dataset
    ray_ds = cast(
        Dataset, read_datasource(source, ray_remote_args=ray_remote_args or {})
    )

    _metadata_cols = {"_rowaddr", "_fragid", "_rowid"}

    def _wrap_transform(batch: pa.Table) -> pa.Table:
        rowaddr = batch.column("_rowaddr") if "_rowaddr" in batch.column_names else None

        new_cols: dict[str, Any] | pa.Table | pa.RecordBatch | Any
        if isinstance(transform, dict):
            new_cols = transform
        elif isinstance(transform, BatchUDF):
            result_batches = []
            for rb in batch.to_batches(max_chunksize=batch_size):
                result_batches.append(transform(rb))
            new_cols = pa.Table.from_batches(result_batches)
        elif callable(transform):
            batch_dict = {
                col: batch.column(col).to_pylist()
                for col in batch.column_names
                if col not in _metadata_cols
            }
            result = transform(batch_dict)
            if isinstance(result, pa.RecordBatch):
                new_cols = pa.Table.from_batches([result])
            elif isinstance(result, pa.Table | dict):
                new_cols = result
            else:
                new_cols = result
        else:
            reader = pa.RecordBatchReader.from_batches(
                batch.schema, batch.to_batches(max_chunksize=batch_size)
            )
            result_batches = []
            # A reader-consuming callable is not part of ``TransformType``; the
            # ``callable()`` branch above only covers the record-batch variant.
            for rb in transform(reader):  # type: ignore[operator]
                result_batches.append(rb)
            new_cols = pa.Table.from_batches(result_batches)

        if isinstance(new_cols, dict):
            new_table = pa.table(new_cols)
        elif isinstance(new_cols, pa.RecordBatch):
            new_table = pa.Table.from_batches([new_cols])
        else:
            new_table = new_cols

        if rowaddr is not None:
            new_table = new_table.append_column("_rowaddr", rowaddr)

        return new_table

    # ``batch_format="pyarrow"`` means the callable only ever sees ``pa.Table``,
    # which is narrower than the union Ray's signature declares.
    ray_ds = ray_ds.map_batches(_wrap_transform, batch_format="pyarrow")  # type: ignore[arg-type]

    _merge_columns_from(
        planned,
        ray_ds,
        ray_remote_args=ray_remote_args,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
        table_id=table_id,
        batch_size=batch_size,
        require_full_coverage=True,
    )


def merge_columns_from(
    uri: Optional[str] = None,
    ds: Optional[Dataset] = None,
    *,
    read_version: Optional[int | str] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    storage_options: Optional[dict[str, Any]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    batch_size: int = 1024,
    require_full_coverage: bool = True,
) -> None:
    """
    Merge new columns into a Lance dataset from a Ray Dataset that contains
    ``_rowaddr`` and the new column(s).

    This is the low-level counterpart of :func:`add_columns_from`. Use it when
    you need full control over the Ray Data pipeline (e.g. joins, filters,
    multi-step transforms) and are willing to manage ``_rowaddr`` yourself.

    The Ray Dataset **must** contain ``_rowaddr`` (and optionally ``_fragid``;
    if absent it will be auto-derived). Every fragment in the target Lance
    dataset must be represented unless ``require_full_coverage=False``.

    The implementation uses Ray's distributed ``groupby("_fragid").map_groups``
    so that per-fragment data stays on workers and the driver only collects
    small per-fragment commit metadata.

    Examples:
        >>> import lance_ray as lr
        >>> ray_ds = lr.read_lance("/tmp/data/", with_metadata=True)
        >>> ray_ds = ray_ds.map_batches(my_udf)  # must forward _rowaddr
        >>> lr.merge_columns_from("/tmp/data/", ray_ds)

    Args:
        uri: The path to the destination Lance dataset. If omitted, provide
            ``namespace_impl`` and ``table_id`` to resolve the location from
            the namespace.
        ds: A Ray Dataset containing ``_rowaddr`` and the new column(s) to add.
            Every fragment in the target Lance dataset must be represented
            (unless ``require_full_coverage=False``).
        read_version: The version to read. If None, uses the latest version.
        ray_remote_args: kwargs passed to ``ray.remote`` for map_groups tasks.
        storage_options: The storage options to use for the dataset.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
        namespace_properties: Properties for connecting to the namespace.
        table_id: The table identifier as a list of strings.
        batch_size: The batch size to use for the reader inside merge_columns.
        require_full_coverage: If True (default), raise ValueError when the
            input Ray Dataset does not contain rows for every fragment in the
            target Lance dataset. Set to False to allow merging new columns
            into a subset of fragments only.
    """
    if ds is None:
        raise ValueError("'ds' must be provided")

    validate_uri_or_namespace(uri, namespace_impl, table_id)

    uri, storage_options = resolve_namespace_table(
        uri,
        storage_options,
        namespace_impl,
        namespace_properties,
        table_id,
    )
    namespace_kwargs = get_namespace_kwargs(
        namespace_impl, namespace_properties, table_id
    )

    lance_ds = LanceDataset(
        uri=uri,
        storage_options=storage_options,
        version=read_version,
        **namespace_kwargs,
    )
    _merge_columns_from(
        with_resolved_uri(lance_ds) if isinstance(read_version, str) else lance_ds,
        ds,
        ray_remote_args,
        namespace_impl,
        namespace_properties,
        table_id,
        batch_size,
        require_full_coverage,
    )


def _merge_columns_from(
    lance_ds: LanceDataset,
    ds: Dataset,
    ray_remote_args: Optional[dict[str, Any]],
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
    batch_size: int,
    require_full_coverage: bool,
) -> None:
    uri = lance_ds.uri
    storage_options = lance_ds.initial_storage_options or {}
    ray_schema = ds.schema()
    if "_rowaddr" not in ray_schema.names:
        raise ValueError(
            "Input Dataset must contain '_rowaddr' column. "
            "Use read_lance(uri, with_metadata=True) to include it."
        )

    if "_fragid" not in ray_schema.names:
        ds = ds.map_batches(
            _derive_fragid_from_rowaddr,  # type: ignore[arg-type]
            batch_format="pyarrow",
        )
        ray_schema = ds.schema()

    pa_schema = ray_schema.base_schema

    resolved_read_version = lance_ds.version

    original_columns = set(lance_ds.schema.names)
    metadata_columns = {"_rowaddr", "_fragid", "_rowid"}
    new_columns = [
        name
        for name in pa_schema.names
        if name not in original_columns and name not in metadata_columns
    ]
    if not new_columns:
        raise ValueError("No new columns found in the input Dataset.")

    fragments_in_lance = {f.metadata.id for f in lance_ds.get_fragments()}

    # Capture closure variables for worker tasks.
    _uri = uri
    _storage_options = storage_options
    _namespace_impl = namespace_impl
    _namespace_properties = namespace_properties
    _table_id = table_id
    _read_version = resolved_read_version
    _new_columns = list(new_columns)
    _batch_size = batch_size

    _first_fragment = True

    def _merge_one_fragment(group: pa.Table) -> pa.Table:
        nonlocal _first_fragment
        if group.num_rows == 0:
            return pa.table(
                {
                    "frag_id": pa.array([], type=pa.int64()),
                    "fragment_meta": pa.array([], type=pa.binary()),
                    "result_schema": pa.array([], type=pa.binary()),
                }
            )

        frag_id = int(group.column("_fragid")[0].as_py())

        order = pc.sort_indices(group, sort_keys=[("_rowaddr", "ascending")])
        sorted_group = group.take(order)
        new_data = sorted_group.select(_new_columns).combine_chunks()

        local_ns_kwargs = get_namespace_kwargs(
            _namespace_impl, _namespace_properties, _table_id
        )
        local_ds = LanceDataset(
            uri=_uri,
            storage_options=_storage_options,
            version=_read_version,
            **local_ns_kwargs,
        )
        fragment = local_ds.get_fragment(frag_id)
        if fragment is None:
            raise ValueError(f"Fragment {frag_id} not found in Lance dataset at {_uri}")

        frag_row_count = fragment.metadata.num_rows
        new_data_schema = new_data.schema

        if new_data.num_rows == frag_row_count:
            reader = pa.RecordBatchReader.from_batches(
                new_data_schema,
                new_data.to_batches(max_chunksize=_batch_size),
            )
            fragment_meta, result_schema = cast(
                "tuple[Any, Any]",
                fragment.merge_columns(reader, columns=None, batch_size=_batch_size),
            )
        elif new_data.num_rows < frag_row_count:
            raise ValueError(
                f"Fragment {frag_id} has {frag_row_count} rows but the "
                f"input Dataset only contains {new_data.num_rows} rows for "
                f"this fragment. Partial-row coverage of a fragment is not "
                f"supported. Ensure the input Dataset includes all rows for "
                f"each fragment it covers."
            )
        else:
            raise ValueError(
                f"Fragment {frag_id} has {frag_row_count} rows but the "
                f"input Dataset contains {new_data.num_rows} rows for this "
                f"fragment, which exceeds the fragment size. This indicates "
                f"a data integrity issue."
            )

        schema_bytes = pickle.dumps(result_schema) if _first_fragment else b""
        _first_fragment = False

        return pa.table(
            {
                "frag_id": pa.array([frag_id], type=pa.int64()),
                "fragment_meta": pa.array(
                    [pickle.dumps(fragment_meta)], type=pa.binary()
                ),
                "result_schema": pa.array([schema_bytes], type=pa.binary()),
            }
        )

    map_groups_kwargs: dict[str, Any] = {}
    if ray_remote_args:
        map_groups_kwargs["ray_remote_args"] = ray_remote_args

    result_ds = ds.groupby("_fragid").map_groups(
        _merge_one_fragment,  # type: ignore[arg-type]
        batch_format="pyarrow",
        **map_groups_kwargs,
    )

    rows = result_ds.take_all()
    if not rows:
        raise ValueError("No fragments were processed")

    commit_messages = []
    new_schema = None
    seen_frag_ids: set[int] = set()
    for row in rows:
        frag_id = int(row["frag_id"])
        if frag_id not in fragments_in_lance:
            raise ValueError(
                f"_fragid {frag_id} from input Dataset is not present in the "
                f"Lance dataset at {uri}"
            )
        if frag_id in seen_frag_ids:
            raise ValueError(
                f"Duplicate _fragid {frag_id} encountered in map_groups output"
            )
        seen_frag_ids.add(frag_id)

        fragment_meta = pickle.loads(row["fragment_meta"])
        commit_messages.append(fragment_meta)
        schema_bytes = row["result_schema"]
        if schema_bytes:
            result_schema = pickle.loads(schema_bytes)
            if new_schema is None:
                new_schema = result_schema
            elif new_schema != result_schema:
                raise ValueError(f"Schema mismatch: {new_schema} vs {result_schema}")

    if require_full_coverage:
        missing = fragments_in_lance - seen_frag_ids
        if missing:
            raise ValueError(
                "Input Ray Dataset does not cover all fragments. Missing "
                f"fragment ids: {sorted(missing)}. Pass "
                "require_full_coverage=False to allow merging into a subset "
                "of fragments."
            )
    else:
        missing_frag_ids = sorted(fragments_in_lance - seen_frag_ids)
        if missing_frag_ids:
            new_data_arrow_schema = pa.schema(
                [pa.field(name, pa_schema.field(name).type) for name in _new_columns]
            )

            def _null_udf(in_batch: pa.RecordBatch) -> pa.RecordBatch:
                return pa.RecordBatch.from_pydict(
                    {
                        name: pa.nulls(
                            in_batch.num_rows,
                            type=new_data_arrow_schema.field(name).type,
                        )
                        for name in new_data_arrow_schema.names
                    },
                    schema=new_data_arrow_schema,
                )

            null_udf = BatchUDF(_null_udf, output_schema=new_data_arrow_schema)

            null_results = ray.get(
                [
                    _fill_null_fragment.remote(
                        uri,
                        storage_options,
                        resolved_read_version,
                        namespace_impl,
                        namespace_properties,
                        table_id,
                        fid,
                        null_udf,
                        batch_size,
                    )
                    for fid in missing_frag_ids
                ]
            )
            for fragment_meta, result_schema in null_results:
                commit_messages.append(fragment_meta)
                if new_schema is None:
                    new_schema = result_schema

    if new_schema is None:
        raise ValueError("No fragments were processed")

    op = LanceOperation.Merge(commit_messages, new_schema)
    _commit_with_retry(
        uri=uri,
        op=op,
        read_version=resolved_read_version,
        storage_options=storage_options,
        namespace_kwargs=get_namespace_kwargs(
            namespace_impl, namespace_properties, table_id
        ),
        original_fragments=fragments_in_lance,
    )


_UPDATE_METADATA_COLUMNS = {"_rowaddr", "_fragid", "_rowid"}

# ``map_batches`` options that the whole-fragment task fixes internally. They
# are not ``ray.remote`` options and would silently change the update contract.
_UPDATE_RESERVED_MAP_BATCHES_ARGS = frozenset(
    {
        "batch_size",
        "batch_format",
        "compute",
        "concurrency",
        "fn_args",
        "fn_constructor_args",
        "fn_constructor_kwargs",
        "fn_kwargs",
        "ray_remote_args_fn",
        "udf_modifying_row_count",
        "zero_copy_batch",
    }
)


def _validate_update_ray_remote_args(ray_remote_args: Optional[dict[str, Any]]) -> None:
    if ray_remote_args is None:
        return
    if not isinstance(ray_remote_args, dict):
        raise TypeError("'ray_remote_args' must be a dict.")
    reserved = sorted(_UPDATE_RESERVED_MAP_BATCHES_ARGS.intersection(ray_remote_args))
    if reserved:
        raise ValueError(
            "'ray_remote_args' contains map_batches-only options fixed by "
            f"update_columns_from_stream: {reserved}"
        )
    num_gpus = ray_remote_args.get("num_gpus")
    if num_gpus is not None and num_gpus > 0:
        raise ValueError(
            "'ray_remote_args' cannot request GPUs: whole-fragment tasks "
            "require batch_size=None, which Ray does not allow with num_gpus>0"
        )


def _empty_fragment_update_result() -> pa.Table:
    return pa.table(
        {
            "frag_id": pa.array([], type=pa.int64()),
            "fragment_meta": pa.array([], type=pa.binary()),
            "fields_modified": pa.array([], type=pa.binary()),
            "offsets": pa.array([], type=pa.binary()),
        }
    )


def update_columns_from_stream(
    uri: Optional[str] = None,
    ds: Optional[Dataset] = None,
    *,
    read_version: Optional[int | str] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    storage_options: Optional[dict[str, Any]] = None,
    base_store_params: Optional[dict[str, dict[str, Any]]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    batch_size: int = 1024,
) -> None:
    """
    Rewrite existing columns of every live fragment of a Lance dataset from a
    Ray Dataset aligned by ``_rowaddr``.

    Unlike :func:`merge_columns_from`, which joins new columns by row address,
    this rewrites columns that already exist without reading their old values.
    Each task receives one fragment's block and streams it to PyLance's
    ``Fragment.update_columns_from_stream`` as a ``RecordBatchReader`` in
    ``batch_size``-row batches, so the rewritten column data is consumed batch
    by batch (PyLance retains an alignment bitmap of the live row offsets).
    The driver collects only per-fragment commit metadata and commits once.

    Ray Data materializes one whole sorted fragment per task, so peak worker
    memory scales with the largest fragment rather than ``batch_size``;
    compacting into smaller fragments bounds it.

    The input Ray Dataset **must** contain ``_rowaddr`` (``UInt64``). When Ray
    Data cannot report an Arrow type for ``_rowaddr`` (for example an unmapped
    pandas dtype), the type is validated on the converted PyArrow batch in each
    worker. Every column except ``_rowaddr``, ``_fragid`` and ``_rowid`` is
    rewritten and must already exist in the target schema. Every live row of
    every live fragment must be supplied exactly once; rows may arrive out of
    order.
    Partial fragments and subsets of fragments are rejected.

    The commit uses ``update_mode="rewrite_columns"`` and the rewritten row
    offsets, so a data overlay cannot override the new values and stable row
    IDs advance ``_row_last_updated_at_version``. The commit is attempted once
    against the resolved dataset version: rows appended after that snapshot
    survive with their original values, while an overlapping write on the
    rewritten fragments raises a commit conflict instead of retrying with
    stale column data.

    Blob v2 columns must be supplied as logical blob columns (for example from
    ``lance.blob_array``); plain binary columns are rejected. The legacy file
    format is not supported.

    Examples:
        >>> import lance_ray as lr
        >>> ds = lr.read_lance("/tmp/data/", with_metadata=True)
        >>> def rewrite(batch):
        ...     return {"_rowaddr": batch["_rowaddr"], "id": batch["id"] * 10}
        >>> ds = ds.map_batches(rewrite)
        >>> lr.update_columns_from_stream("/tmp/data/", ds)

    Args:
        uri: The path to the destination Lance dataset. If omitted, provide
            ``namespace_impl`` and ``table_id`` to resolve the location from
            the namespace.
        ds: A Ray Dataset containing ``_rowaddr`` and the columns to rewrite.
        read_version: The version to read and commit against, as an integer
            version or a tag name. If None, uses the latest version. A tag that
            points at a branch commits to the resolved branch.
        ray_remote_args: kwargs passed to ``ray.remote`` for map_batches tasks.
            ``map_batches``-only options (e.g. ``batch_size``, ``batch_format``,
            ``fn_args``, ``compute``, ``concurrency``) and ``num_gpus > 0`` are
            rejected: each task consumes one whole fragment with
            ``batch_size=None``.
        storage_options: The storage options to use for the dataset.
        base_store_params: Runtime-only storage options keyed by registered
            base path URI.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
        namespace_properties: Properties for connecting to the namespace.
        table_id: The table identifier as a list of strings.
        batch_size: Maximum number of rows per batch passed to PyLance's
            ``update_columns_from_stream``.
    """
    if ds is None:
        raise ValueError("'ds' must be provided")
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("'batch_size' must be a positive integer.")
    _validate_update_ray_remote_args(ray_remote_args)

    validate_uri_or_namespace(uri, namespace_impl, table_id)

    resolved_uri, resolved_storage_options, managed_versioning = (
        resolve_namespace_table_details(
            uri,
            storage_options,
            namespace_impl,
            namespace_properties,
            table_id,
        )
    )
    namespace_kwargs = get_namespace_kwargs(
        namespace_impl, namespace_properties, table_id
    )
    base_store_params_kwargs: dict[str, Any] = {}
    if base_store_params:
        base_store_params_kwargs = {"base_store_params": base_store_params}

    lance_ds = LanceDataset(
        uri=resolved_uri,
        storage_options=resolved_storage_options,
        version=read_version,
        namespace_client_managed_versioning=managed_versioning,
        **namespace_kwargs,
        **base_store_params_kwargs,
    )
    if isinstance(read_version, str):
        lance_ds = with_resolved_uri(lance_ds)

    _update_columns_from_stream(
        lance_ds,
        ds,
        uri=absolute_uri(lance_ds.uri),
        storage_options=resolved_storage_options,
        base_store_params=base_store_params,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
        table_id=table_id,
        namespace_client_managed_versioning=managed_versioning,
        batch_size=batch_size,
        ray_remote_args=ray_remote_args,
    )


def _update_columns_from_stream(
    lance_ds: LanceDataset,
    ds: Dataset,
    *,
    uri: str,
    storage_options: dict[str, Any],
    base_store_params: Optional[dict[str, dict[str, Any]]],
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
    namespace_client_managed_versioning: bool,
    batch_size: int,
    ray_remote_args: Optional[dict[str, Any]],
) -> None:
    resolved_version = lance_ds.version
    # Workers only read a fragment and return its commit metadata; they must not
    # resolve a managed version. With a branch tag, an integer version plus
    # namespace_client_managed_versioning makes PyLance describe main's version
    # and load its manifest under the branch URI, so the rewritten fragments
    # reference main's data files and corrupt the branch on commit. Pass the
    # driver's branch-aware manifest instead, as LanceDatasource does for reads.
    try:
        serialized_manifest = lance_ds._ds.serialized_manifest()
    except AttributeError:
        serialized_manifest = None
    namespace_kwargs = get_namespace_kwargs(
        namespace_impl, namespace_properties, table_id
    )
    live_fragment_ids = sorted(
        f.metadata.id for f in lance_ds.get_fragments() if f.count_rows() > 0
    )
    if not live_fragment_ids:
        raise ValueError("Target Lance dataset has no live fragments to update.")

    known_schema = ds.schema(fetch_if_missing=False)
    if known_schema is not None:
        names = list(known_schema.names)
        if "_rowaddr" not in names:
            raise ValueError(
                "Input Dataset must contain '_rowaddr' column. "
                "Use read_lance(uri, with_metadata=True) to include it."
            )
        rowaddr_type = known_schema.types[names.index("_rowaddr")]
        # Ray Data cannot report an Arrow type for unmapped pandas dtypes (None
        # or <class 'object'>). Only fast-fail on a concrete wrong Arrow type;
        # otherwise the worker checks the converted PyArrow batch below.
        if isinstance(rowaddr_type, pa.DataType) and rowaddr_type != pa.uint64():
            raise ValueError(f"'_rowaddr' must have type uint64, got {rowaddr_type}.")
        update_columns = [
            name for name in names if name not in _UPDATE_METADATA_COLUMNS
        ]
        if not update_columns:
            raise ValueError(
                "Input Dataset must contain at least one column to update "
                "besides '_rowaddr'."
            )
        target_columns = set(lance_ds.schema.names)
        unknown = sorted(name for name in update_columns if name not in target_columns)
        if unknown:
            raise ValueError(
                "Input Dataset contains columns not present in the target "
                f"Lance dataset: {unknown}"
            )

    base_store_params_kwargs: dict[str, Any] = {}
    if base_store_params:
        base_store_params_kwargs = {"base_store_params": base_store_params}

    def _update_fragment_block(block: pa.Table) -> pa.Table:
        if block.num_rows == 0:
            return _empty_fragment_update_result()

        if "_rowaddr" not in block.column_names:
            raise ValueError(
                "Input Dataset must contain '_rowaddr' column. "
                "Use read_lance(uri, with_metadata=True) to include it."
            )
        rowaddr = block.column("_rowaddr")
        if rowaddr.type != pa.uint64():
            raise ValueError(f"'_rowaddr' must have type uint64, got {rowaddr.type}.")
        if rowaddr.null_count > 0:
            raise ValueError("Input Dataset contains null '_rowaddr' values.")

        update_columns = [
            name for name in block.column_names if name not in _UPDATE_METADATA_COLUMNS
        ]
        if not update_columns:
            raise ValueError(
                "Input Dataset must contain at least one column to update "
                "besides '_rowaddr'."
            )

        frag_ids = pc.shift_right(rowaddr, pa.scalar(32, type=pa.uint64()))
        minmax = pc.min_max(frag_ids)
        frag_id = int(minmax["min"].as_py())
        max_frag_id = int(minmax["max"].as_py())
        if max_frag_id != frag_id:
            raise ValueError(
                "Input block contains rows from multiple fragments: "
                f"{frag_id}..{max_frag_id}"
            )

        local_ns_kwargs = get_namespace_kwargs(
            namespace_impl, namespace_properties, table_id
        )
        local_ds_kwargs: dict[str, Any] = {
            "uri": uri,
            "storage_options": storage_options,
            "version": resolved_version,
            "namespace_client_managed_versioning": False,
        }
        if serialized_manifest is not None:
            local_ds_kwargs["serialized_manifest"] = serialized_manifest
        # local_ns_kwargs is kept for credential refresh on file operations.
        local_ds = LanceDataset(
            **local_ds_kwargs,
            **local_ns_kwargs,
            **base_store_params_kwargs,
        )
        fragment = local_ds.get_fragment(frag_id)
        if fragment is None:
            raise ValueError(
                f"Fragment {frag_id} is not present in the target Lance dataset."
            )

        target_columns = set(fragment.schema.names)
        unknown = sorted(name for name in update_columns if name not in target_columns)
        if unknown:
            raise ValueError(
                "Input Dataset contains columns not present in the target "
                f"Lance dataset: {unknown}"
            )

        expected_rows = fragment.count_rows()
        if block.num_rows != expected_rows:
            raise ValueError(
                f"Fragment {frag_id} has {expected_rows} live rows but the "
                f"input Dataset contains {block.num_rows} rows for this "
                "fragment. Partial or duplicate fragment coverage is not "
                "supported."
            )

        data = block.select(["_rowaddr", *update_columns])
        reader = pa.RecordBatchReader.from_batches(
            data.schema, data.to_batches(max_chunksize=batch_size)
        )
        result = cast(
            "tuple[Any, list[int], bytes]",
            fragment.update_columns_from_stream(
                reader, batch_size=batch_size, with_offsets=True
            ),
        )
        fragment_meta, fields_modified, offsets = result

        return pa.table(
            {
                "frag_id": pa.array([frag_id], type=pa.int64()),
                "fragment_meta": pa.array(
                    [pickle.dumps(fragment_meta)], type=pa.binary()
                ),
                "fields_modified": pa.array(
                    [pickle.dumps(list(fields_modified))], type=pa.binary()
                ),
                "offsets": pa.array([bytes(offsets)], type=pa.binary()),
            }
        )

    # One boundary per live fragment starts a partition; each sorted partition
    # holds exactly one fragment's rows in ascending _rowaddr order.
    boundaries: list[int | float] = [frag_id << 32 for frag_id in live_fragment_ids]
    sorted_ds = ds.sort("_rowaddr", boundaries=boundaries)

    map_batches_kwargs: dict[str, Any] = dict(ray_remote_args or {})
    updated_ds = sorted_ds.map_batches(
        _update_fragment_block,  # type: ignore[arg-type]
        batch_size=None,
        batch_format="pyarrow",
        **map_batches_kwargs,
    )

    rows = updated_ds.take_all()
    if not rows:
        raise ValueError("No fragments were processed")

    expected_fragments = set(live_fragment_ids)
    seen_fragments: set[int] = set()
    updated_fragments: list[Any] = []
    updated_fragment_offsets: dict[int, bytes] = {}
    fields_modified: set[int] = set()
    first_fields: Optional[frozenset[int]] = None
    for row in rows:
        frag_id = int(row["frag_id"])
        if frag_id not in expected_fragments:
            raise ValueError(
                f"Fragment {frag_id} is not present in the target Lance dataset."
            )
        if frag_id in seen_fragments:
            raise ValueError(f"Duplicate fragment {frag_id} in update results.")
        seen_fragments.add(frag_id)
        fragment_fields = frozenset(
            int(field_id) for field_id in pickle.loads(row["fields_modified"])
        )
        if first_fields is None:
            first_fields = fragment_fields
        elif fragment_fields != first_fields:
            raise ValueError(
                "All fragments must rewrite the same columns: fragment "
                f"{frag_id} reported fields {sorted(fragment_fields)}, while "
                f"another fragment reported {sorted(first_fields)}."
            )
        fragment_meta = pickle.loads(row["fragment_meta"])
        updated_fragments.append(fragment_meta)
        updated_fragment_offsets[fragment_meta.id] = row["offsets"]
        fields_modified.update(fragment_fields)

    missing_fragments = expected_fragments - seen_fragments
    if missing_fragments:
        raise ValueError(
            "Input Dataset does not cover all live fragments. "
            f"Missing fragment ids: {sorted(missing_fragments)}"
        )
    if not fields_modified:
        raise ValueError("No modified fields were reported for the update.")

    updated_fragments.sort(key=lambda meta: meta.id)
    op = LanceOperation.Update(
        updated_fragments=updated_fragments,
        fields_modified=sorted(fields_modified),
        update_mode="rewrite_columns",
        updated_fragment_offsets=updated_fragment_offsets,
    )
    LanceDataset.commit(
        lance_ds,
        op,
        read_version=resolved_version,
        storage_options=storage_options,
        max_retries=0,
        namespace_client_managed_versioning=namespace_client_managed_versioning,
        **namespace_kwargs,
        **base_store_params_kwargs,
    )


def _validate_write_args(
    uri: Optional[str],
    namespace_impl: Optional[str],
    table_id: Optional[list[str]],
    mode: str,
) -> None:
    """Validate write arguments.

    For create/overwrite modes, allows both uri and namespace parameters to be provided
    together (to create at a specific location and register with namespace).
    For append mode, requires exactly one of uri OR namespace parameters.
    """
    has_ns = has_namespace_params(namespace_impl, table_id)

    # For append mode, use the same validation as read operations
    if mode == "append" and uri is not None and has_ns:
        raise ValueError(APPEND_URI_NAMESPACE_CONFLICT)

    # Must provide at least one way to identify the dataset
    if uri is None and not has_ns:
        raise ValueError(
            "Must provide either 'uri' OR ('namespace_impl' + 'table_id')."
        )


def _validate_legacy_blob_storage_version(schema: Optional[pa.Schema]) -> None:
    if schema is None:
        return

    def legacy_blob_paths(field: "pa.Field[Any]", parent: str = "") -> list[str]:
        path = f"{parent}.{field.name}" if parent else field.name
        metadata = field.metadata or {}
        paths = [path] if metadata.get(b"lance-encoding:blob") == b"true" else []
        if pa.types.is_struct(field.type):
            for child in field.type:
                paths.extend(legacy_blob_paths(child, path))
        return paths

    paths = [path for field in schema for path in legacy_blob_paths(field)]
    if paths:
        fields = ", ".join(repr(path) for path in paths)
        raise ValueError(
            f"Legacy blob field(s) {fields} are incompatible with the default "
            'stable data storage version. Set data_storage_version="2.1" to '
            "keep using legacy blob encoding, or migrate the field(s) to Blob v2."
        )
