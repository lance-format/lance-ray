# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

import inspect
import pickle
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from itertools import chain
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Optional,
    TypeAlias,
    Union,
    cast,
    overload,
)

import pyarrow as pa
from ray.data._internal.util import call_with_retry

if TYPE_CHECKING:
    from typing import TypedDict

    from lance.fragment import FragmentMetadata
    from lance.schema import LanceSchema
    from typing_extensions import Unpack

    import pandas as pd

__all__ = [
    "FragmentBlock",
    "FragmentStream",
    "FragmentStreamFactory",
    "LanceFragmentWriter",
    "write_fragment",
]

from .pandas import pd_to_arrow
from .utils import (
    base_spec,
    fragment_target,
    get_or_create_namespace,
    get_write_fragments_kwargs,
    managed_table_has_version,
    managed_transaction_id,
    materialize_initial_bases,
    normalize_initial_bases,
    normalize_table_location,
)

FragmentBlock: TypeAlias = Union[pa.Table, "pd.DataFrame", dict[str, Any]]
FragmentStream: TypeAlias = Iterable[FragmentBlock]
FragmentStreamFactory: TypeAlias = Callable[[], FragmentStream]
FragmentSchema: TypeAlias = Union[pa.Schema, "LanceSchema"]

if TYPE_CHECKING:

    class _FragmentOptions(TypedDict, total=False):
        schema: Optional[pa.Schema]
        max_rows_per_file: int
        max_bytes_per_file: Optional[int]
        max_rows_per_group: Optional[int]
        data_storage_version: Optional[str]
        enable_stable_row_ids: bool
        storage_options: Optional[dict[str, Any]]
        base_store_params: Optional[dict[str, dict[str, Any]]]
        initial_bases: Optional[list[Any]]
        target_bases: Optional[list[str]]
        target_all_bases: Optional[bool]
        external_blob_mode: Literal["reference", "ingest"]
        allow_external_blob_outside_bases: bool
        namespace_impl: Optional[str]
        namespace_properties: Optional[dict[str, str]]
        table_id: Optional[list[str]]
        managed_read_version: Optional[int]
        retry_params: Optional[dict[str, Any]]


@overload
def write_fragment(
    stream: FragmentStream | FragmentStreamFactory,
    uri: str,
    *,
    mode: Literal["append"] = "append",
    **kwargs: "Unpack[_FragmentOptions]",
) -> list[tuple["FragmentMetadata", pa.Schema]]: ...


@overload
def write_fragment(
    stream: FragmentStream | FragmentStreamFactory,
    uri: str,
    *,
    mode: Literal["create", "overwrite"],
    **kwargs: "Unpack[_FragmentOptions]",
) -> list[tuple["FragmentMetadata", "LanceSchema"]]: ...


def write_fragment(
    stream: FragmentStream | FragmentStreamFactory,
    uri: str,
    *,
    mode: Literal["create", "append", "overwrite"] = "append",
    schema: Optional[pa.Schema] = None,
    max_rows_per_file: int = 64 * 1024 * 1024,
    max_bytes_per_file: Optional[int] = None,
    # Only useful for v1 writer. ``None`` defers to the pylance writer default.
    max_rows_per_group: Optional[int] = 1024,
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
    table_id: Optional[list[str]] = None,
    managed_read_version: Optional[int] = None,
    retry_params: Optional[dict[str, Any]] = None,
) -> Sequence[tuple["FragmentMetadata", FragmentSchema]]:
    """Write uncommitted fragments, checking their total row count against input.

    Create and overwrite return the transaction's Lance schema with each
    fragment. Append returns the input Arrow schema as before.

    Without an explicit ``retry_params["max_attempts"]``, consume the input
    once using a streaming reader. Multiple attempts require a replayable
    iterable or a zero-argument factory returning a fresh stream per attempt;
    directly supplied one-shot iterators are rejected before consumption.
    The caller must ensure each iteration produces complete, logically
    equivalent input. A factory returning the same generator is not sufficient.

    Each attempt recreates the reader and infers its schema independently.
    Factory/reiterable-created iterators supporting ``close()`` are closed on
    exit; caller-supplied one-shot iterators remain the caller's responsibility.
    No input is staged or serialized for replay. Row-count validation does not
    check content equivalence or clean up files from failed attempts.
    """
    from lance import LanceDataset, LanceOperation
    from lance.dependencies import _PANDAS_AVAILABLE
    from lance.dependencies import pandas as pd
    from lance.fragment import DEFAULT_MAX_BYTES_PER_FILE, write_fragments

    max_bytes_per_file = (
        DEFAULT_MAX_BYTES_PER_FILE if max_bytes_per_file is None else max_bytes_per_file
    )

    # Use default retry params if not provided
    if retry_params is None:
        retry_params = {
            "description": "write lance fragments",
            "match": [],
            "max_attempts": 1,
            "max_backoff_s": 0,
        }
    else:
        # Override Ray's default of ten attempts without changing the caller's dict.
        retry_params = {"max_attempts": 1, **retry_params}

    if retry_params["max_attempts"] > 1 and isinstance(stream, Iterator):
        raise TypeError(
            "Retry-enabled write_fragment requires a stream factory or a "
            "replayable iterable, not a one-shot Iterator. Pass the generator "
            "function instead of calling it, or use a list or tuple."
        )

    def _write_fragments(
        reader: pa.RecordBatchReader, attempt_schema: pa.Schema
    ) -> tuple[list["FragmentMetadata"], FragmentSchema]:
        write_kwargs = get_write_fragments_kwargs(
            namespace_impl, namespace_properties, table_id
        )
        if managed_read_version is not None:
            from ._managed import guard_worker

            write_kwargs = guard_worker(write_kwargs, storage_options)
        # A URI destination lets PyLance discover the physical latest manifest.
        # Use the planned catalog schema, field IDs and bases for managed writes.
        destination: str | LanceDataset = uri
        if managed_read_version:
            destination = LanceDataset(
                uri,
                version=managed_read_version,
                storage_options=storage_options,
                base_store_params=base_store_params,
                namespace_client_managed_versioning=True,
                **write_kwargs,
            )
        if initial_bases:
            write_kwargs["initial_bases"] = materialize_initial_bases(initial_bases)

        optional_write_kwargs = _get_optional_write_fragments_kwargs(
            write_fragments,
            target_bases=target_bases,
            target_all_bases=target_all_bases,
            base_store_params=base_store_params,
            external_blob_mode=external_blob_mode,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
        )

        write_kwargs.update(
            schema=attempt_schema,
            max_rows_per_file=max_rows_per_file,
            max_rows_per_group=max_rows_per_group,
            max_bytes_per_file=max_bytes_per_file,
            data_storage_version=data_storage_version,
            enable_stable_row_ids=enable_stable_row_ids,
            storage_options=storage_options,
            **optional_write_kwargs,
        )
        if mode == "append":
            fragments = write_fragments(
                reader, destination, return_transaction=False, **write_kwargs
            )
            return fragments, attempt_schema

        transaction = write_fragments(
            reader, destination, mode=mode, return_transaction=True, **write_kwargs
        )
        operation = transaction.operation
        if not isinstance(operation, LanceOperation.Overwrite) or isinstance(
            operation.new_schema, pa.Schema
        ):
            raise ValueError("Expected a native Lance schema for the overwrite")
        if (
            managed_read_version is not None
            and transaction.read_version != managed_read_version
        ):
            raise ValueError("Fragment transaction used a different managed version")
        if (
            initial_bases
            and [base_spec(base) for base in operation.initial_bases or []]
            != initial_bases
        ):
            raise ValueError("Fragment transaction used different initial bases")
        return list(operation.fragments), operation.new_schema

    def write_once() -> tuple[list["FragmentMetadata"], Optional[FragmentSchema], int]:
        with ExitStack() as resources:
            stream_iter = iter(stream() if callable(stream) else stream)
            if callable(stream) or not isinstance(stream, Iterator):
                close = getattr(stream_iter, "close", None)
                if callable(close):
                    resources.callback(close)
            try:
                first = next(stream_iter)
            except StopIteration:
                return [], schema, 0

            attempt_schema = schema
            if attempt_schema is None:
                if _PANDAS_AVAILABLE and isinstance(first, pd.DataFrame):
                    attempt_schema = pa.Schema.from_pandas(first).remove_metadata()
                elif isinstance(first, dict):
                    attempt_schema = pa.Table.from_pydict(
                        first
                    ).schema.remove_metadata()
                else:
                    attempt_schema = cast(pa.Table, first).schema

            if len(attempt_schema.names) == 0:
                return [], attempt_schema, 0

            input_rows = 0

            def record_batch_converter() -> Generator[pa.RecordBatch, None, None]:
                nonlocal input_rows
                for block in chain([first], stream_iter):
                    table = pd_to_arrow(block, attempt_schema)
                    for batch in table.to_batches():
                        input_rows += batch.num_rows
                        yield batch

            batches = record_batch_converter()
            resources.callback(batches.close)
            reader = resources.enter_context(
                pa.RecordBatchReader.from_batches(attempt_schema, batches)
            )
            fragments, fragment_schema = _write_fragments(reader, attempt_schema)
            # Include an unexpected unread remainder so an early return from
            # the writer cannot hide missing rows.
            for _ in reader:
                pass
            return fragments, fragment_schema, input_rows

    fragments, result_schema, input_rows = call_with_retry(write_once, **retry_params)
    fragment_rows = sum(fragment.num_rows for fragment in fragments)
    if fragment_rows != input_rows:
        raise RuntimeError(
            "Lance fragment write row count mismatch: "
            f"expected {input_rows}, wrote {fragment_rows}"
        )
    if result_schema is None:
        return []
    return [(fragment, result_schema) for fragment in fragments]


def _get_optional_write_fragments_kwargs(
    write_fragments: Callable[..., Any],
    *,
    target_bases: Optional[list[str]],
    target_all_bases: Optional[bool],
    base_store_params: Optional[dict[str, dict[str, Any]]],
    external_blob_mode: Literal["reference", "ingest"],
    allow_external_blob_outside_bases: bool,
) -> dict[str, Any]:
    """Return kwargs supported by the installed pylance fragment writer."""
    params, allow_external_blob_outside_bases = _prepare_write_fragments_options(
        write_fragments,
        target_bases=target_bases,
        target_all_bases=target_all_bases,
        base_store_params=base_store_params,
        external_blob_mode=external_blob_mode,
        allow_external_blob_outside_bases=allow_external_blob_outside_bases,
        stacklevel=7,
    )
    kwargs: dict[str, Any] = {}

    if "target_bases" in params and target_bases is not None:
        kwargs["target_bases"] = target_bases

    if "target_all_bases" in params and target_all_bases is not None:
        kwargs["target_all_bases"] = target_all_bases

    if "base_store_params" in params and base_store_params is not None:
        kwargs["base_store_params"] = base_store_params

    if "external_blob_mode" in params:
        kwargs["external_blob_mode"] = external_blob_mode

    if "allow_external_blob_outside_bases" in params:
        kwargs["allow_external_blob_outside_bases"] = allow_external_blob_outside_bases

    return kwargs


def prepare_fragment_write_options(
    *,
    target_bases: Optional[list[str]] = None,
    target_all_bases: Optional[bool] = None,
    base_store_params: Optional[dict[str, dict[str, Any]]] = None,
    external_blob_mode: Literal["reference", "ingest"],
    allow_external_blob_outside_bases: bool,
    stacklevel: int = 2,
) -> bool:
    """Validate fragment write options and return normalized allow flag."""
    if (
        target_bases is None
        and target_all_bases is None
        and base_store_params is None
        and external_blob_mode == "reference"
        and not allow_external_blob_outside_bases
    ):
        return allow_external_blob_outside_bases

    from lance.fragment import write_fragments

    _, allow_external_blob_outside_bases = _prepare_write_fragments_options(
        write_fragments,
        target_bases=target_bases,
        target_all_bases=target_all_bases,
        base_store_params=base_store_params,
        external_blob_mode=external_blob_mode,
        allow_external_blob_outside_bases=allow_external_blob_outside_bases,
        stacklevel=stacklevel + 2,
    )
    return allow_external_blob_outside_bases


def _prepare_write_fragments_options(
    write_fragments: Callable[..., Any],
    *,
    target_bases: Optional[list[str]],
    target_all_bases: Optional[bool],
    base_store_params: Optional[dict[str, dict[str, Any]]],
    external_blob_mode: Literal["reference", "ingest"],
    allow_external_blob_outside_bases: bool,
    stacklevel: int,
) -> tuple[Mapping[str, inspect.Parameter], bool]:
    if target_bases and target_all_bases is not None:
        raise ValueError("'target_bases' and 'target_all_bases' are mutually exclusive")

    params = inspect.signature(write_fragments).parameters

    if target_bases is not None and "target_bases" not in params:
        raise _unsupported_write_fragments_option_error("target_bases")

    if target_all_bases is not None and "target_all_bases" not in params:
        raise _unsupported_write_fragments_option_error("target_all_bases")

    if base_store_params is not None and "base_store_params" not in params:
        raise _unsupported_write_fragments_option_error("base_store_params")

    if "external_blob_mode" not in params and external_blob_mode != "reference":
        raise _unsupported_write_fragments_option_error("external_blob_mode")

    if external_blob_mode == "reference":
        if (
            "allow_external_blob_outside_bases" not in params
            and allow_external_blob_outside_bases
        ):
            raise _unsupported_write_fragments_option_error(
                "allow_external_blob_outside_bases"
            )
    elif external_blob_mode == "ingest" and allow_external_blob_outside_bases:
        warnings.warn(
            "'allow_external_blob_outside_bases' only applies when "
            "'external_blob_mode=\"reference\"' and will be ignored when "
            "'external_blob_mode=\"ingest\"'.",
            stacklevel=stacklevel,
        )
        allow_external_blob_outside_bases = False

    return params, allow_external_blob_outside_bases


def _unsupported_write_fragments_option_error(option: str) -> RuntimeError:
    return RuntimeError(
        f"The installed pylance does not support '{option}' in "
        "lance.fragment.write_fragments. Install a pylance build with the "
        "required fragment write option."
    )


class LanceFragmentWriter:
    """Write a fragment to one of Lance fragment.

    This Writer can be used in case to write large-than-memory data to lance,
    in distributed fashion.

    Parameters
    ----------
    uri : str
        The base URI of the dataset.

        For namespace-based tables, resolve the URI first before distributing the writes:
        - namespace.describe_table(DescribeTableRequest(id=table_id)) to get existing table
        - namespace.create_empty_table(CreateEmptyTableRequest(id=table_id)) to create new table

        Use the returned location as the URI. For a managed table, also pass the
        same namespace configuration, table ID, storage routing options and
        initial bases to this writer and the committer. Environment and
        profile settings must resolve to the same stores on every worker.
        Keep staged files intact until publication. A declared table has
        no transaction ID until its first version is published.
    mode : {"create", "append", "overwrite"}, default "append"
        Use ``overwrite`` on both writer and committer to replace the schema.
        A managed table without a published version is staged as a create.
        Append staging reuses the existing field IDs.
    transform : Callable[[pa.Table], Union[pa.Table, Iterable[pa.Table]]], optional
        A callable to transform the input batch. Default is None. Each retry
        invokes it again with the same original Arrow table. It must produce
        logically equivalent output; callers must handle repeated side effects.
    schema : pyarrow.Schema, optional
        The schema of the dataset.
    max_rows_per_file : int, optional
        The maximum number of rows per file. Default is 1024 * 1024.
    max_bytes_per_file : int, optional
        The maximum number of bytes per file. Default is 90GB.
    max_rows_per_group : int, optional
        The maximum number of rows per group. Default is 1024.
        Only useful for v1 writer.
    data_storage_version: optional, str, default None
        The version of the data storage format to use. Newer versions are more
        efficient but require newer versions of lance to read.  The default
        (None) will use the 2.0 version.  See the user guide for more details.
    enable_stable_row_ids : bool, default False
        Enable stable row IDs for fragments written into a stable-row-ID dataset.
    use_legacy_format : optional, bool, default None
        Deprecated method for setting the data storage version. Use the
        `data_storage_version` parameter instead.
        storage_options : Dict[str, Any], optional
            The storage options for the writer. Default is None.
    initial_bases : list, optional
        Lance DatasetBasePath objects to register when creating a new dataset.
    target_bases : list of str, optional
        References to base paths where data should be written. Each string
        is resolved by matching base name or base path URI from registered
        bases.
    target_all_bases : bool, optional
        Select all registered bases, including primary storage when True and
        excluding it when False. None preserves the default. Mutually exclusive
        with non-empty target_bases. Round-robin restarts on each invocation.
    base_store_params : dict, optional
        Runtime-only storage options keyed by registered base path URI.
    external_blob_mode : {"reference", "ingest"}, default "reference"
        How external blob URIs are handled on write.
    allow_external_blob_outside_bases : bool, default False
        Whether external blob references outside registered bases are allowed.
    namespace_impl : str, optional
        The namespace implementation type (e.g., "rest", "dir").
        Used together with namespace_properties and table_id for credentials
        vending in distributed workers.
    namespace_properties : Dict[str, str], optional
        Properties for connecting to the namespace.
        Used together with namespace_impl and table_id for credentials vending.
    table_id : List[str], optional
        The table identifier as a list of strings.
        Used together with namespace_impl and namespace_properties for
        credentials vending.
    retry_params : Dict[str, Any], optional
        Retry parameters for write operations. Default is None.
        If provided, should contain keys like 'description', 'match',
        'max_attempts', and 'max_backoff_s'.
        None or an omitted 'max_attempts' means a single streaming attempt.
        Multiple attempts recreate the transformed stream from the original
        Arrow table, without IPC staging. The transform may execute more than
        once and must return complete, logically equivalent output each time.

    """

    def __init__(
        self,
        uri: str,
        *,
        mode: Literal["create", "append", "overwrite"] = "append",
        transform: Optional[Callable[[pa.Table], pa.Table | Iterable[pa.Table]]] = None,
        schema: Optional[pa.Schema] = None,
        max_rows_per_file: int = 1024 * 1024,
        max_bytes_per_file: Optional[int] = None,
        max_rows_per_group: Optional[int] = None,  # Only useful for v1 writer.
        data_storage_version: Optional[str] = None,
        enable_stable_row_ids: bool = False,
        use_legacy_format: Optional[bool] = False,
        storage_options: Optional[dict[str, Any]] = None,
        base_store_params: Optional[dict[str, dict[str, Any]]] = None,
        initial_bases: Optional[list[Any]] = None,
        target_bases: Optional[list[str]] = None,
        target_all_bases: Optional[bool] = None,
        external_blob_mode: Literal["reference", "ingest"] = "reference",
        allow_external_blob_outside_bases: bool = False,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[dict[str, str]] = None,
        table_id: Optional[list[str]] = None,
        retry_params: Optional[dict[str, Any]] = None,
    ):
        if use_legacy_format is not None and data_storage_version is None:
            warnings.warn(
                "The `use_legacy_format` parameter is deprecated. Use the "
                "`data_storage_version` parameter instead.",
                DeprecationWarning,
                stacklevel=2,
            )

            data_storage_version = "legacy" if use_legacy_format else "stable"

        allow_external_blob_outside_bases = prepare_fragment_write_options(
            target_bases=target_bases,
            target_all_bases=target_all_bases,
            base_store_params=base_store_params,
            external_blob_mode=external_blob_mode,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            stacklevel=2,
        )

        self.uri = uri
        self.mode = mode
        self.schema = schema
        self.transform = transform if transform is not None else lambda x: x

        self.max_rows_per_group = max_rows_per_group
        self.max_rows_per_file = max_rows_per_file
        self.max_bytes_per_file = max_bytes_per_file
        self.data_storage_version = data_storage_version
        self.enable_stable_row_ids = enable_stable_row_ids
        self.storage_options = storage_options
        self.base_store_params = base_store_params
        self.initial_bases = normalize_initial_bases(
            initial_bases, namespace=namespace_impl is not None and table_id is not None
        )
        self.target_bases = target_bases
        self.target_all_bases = target_all_bases
        self.external_blob_mode = external_blob_mode
        self.allow_external_blob_outside_bases = allow_external_blob_outside_bases
        self.namespace_impl = namespace_impl
        self.namespace_properties = namespace_properties
        self.table_id = table_id
        self.retry_params = retry_params
        self._managed_read_version: Optional[int] = None
        self._transaction_id: Optional[str] = None
        self._target_kind: Literal["uri", "namespace", "managed"] = "namespace"
        if namespace_impl is not None and table_id is not None:
            from lance import LanceDataset
            from lance_namespace import DescribeTableRequest, TableNotFoundError

            namespace = get_or_create_namespace(namespace_impl, namespace_properties)
            if namespace is not None:
                try:
                    table = namespace.describe_table(
                        DescribeTableRequest(id=table_id, check_declared=True)
                    )
                except TableNotFoundError:
                    # A committer may declare this location after the writer
                    # is constructed. Stage a native first-version schema.
                    self._managed_read_version = 0
                    self.mode = "create"
                    return
                if getattr(table, "managed_versioning", None) is True:
                    self._managed_read_version = 0
                    if table.location is None or normalize_table_location(
                        uri
                    ) != normalize_table_location(table.location):
                        # The namespace can vend credentials for another URI.
                        # Its table is not the destination of these fragments.
                        self._target_kind = "uri"
                        return
                    self._target_kind = "managed"
                    self.storage_options = {
                        **(storage_options or {}),
                        **(table.storage_options or {}),
                    }
                    if not managed_table_has_version(namespace, table_id, table):
                        self.mode = "create"
                        return
                    dataset = LanceDataset(
                        uri,
                        storage_options=self.storage_options,
                        base_store_params=base_store_params,
                        namespace_client=namespace,
                        table_id=table_id,
                        namespace_client_managed_versioning=True,
                    )
                    self._managed_read_version = dataset.version
                    self._transaction_id = managed_transaction_id(dataset)

    def __call__(
        self, batch: Union[pa.Table, "pd.DataFrame", dict[str, Any]]
    ) -> pa.Table:
        """Write a Batch to the Lance fragment."""
        # Convert dict/numpy arrays to pyarrow table if needed
        table: pa.Table
        if isinstance(batch, dict):
            table = pa.Table.from_pydict(batch)
        else:
            # Only convert when the input is an actual pandas DataFrame.
            # Some objects (including pyarrow.Table) may implement the
            # dataframe interchange protocol `__dataframe__`, but they are
            # not pandas DataFrames. Using `hasattr(..., "__dataframe__")`
            # incorrectly routes them through `Table.from_pandas` and causes
            # errors. Perform a strict isinstance check instead.
            try:
                from pandas import DataFrame as _PandasDataFrame
            except Exception:
                _PandasDataFrame = None  # type: ignore[assignment,misc]

            if _PandasDataFrame is not None and isinstance(batch, _PandasDataFrame):
                table = pa.Table.from_pandas(batch)
            else:
                # Anything else is handed to the transform unchanged, as an
                # Arrow table is the only remaining documented block type.
                table = cast(pa.Table, batch)

        def stream_factory() -> Iterator[pa.Table]:
            transformed = self.transform(table)
            if isinstance(transformed, pa.Table):
                return iter((transformed,))
            return iter(transformed)

        fragments = write_fragment(
            stream_factory,
            self.uri,
            mode=self.mode,
            schema=self.schema,
            max_rows_per_file=self.max_rows_per_file,
            max_rows_per_group=self.max_rows_per_group,
            max_bytes_per_file=self.max_bytes_per_file,
            data_storage_version=self.data_storage_version,
            enable_stable_row_ids=self.enable_stable_row_ids,
            storage_options=self.storage_options,
            base_store_params=self.base_store_params,
            initial_bases=self.initial_bases,
            target_bases=self.target_bases,
            target_all_bases=self.target_all_bases,
            external_blob_mode=self.external_blob_mode,
            allow_external_blob_outside_bases=self.allow_external_blob_outside_bases,
            namespace_impl=self.namespace_impl,
            namespace_properties=self.namespace_properties,
            table_id=self.table_id,
            managed_read_version=None
            if self._target_kind == "uri"
            else self._managed_read_version,
            retry_params=self.retry_params,
        )
        result = pa.Table.from_pydict(
            {
                "fragment": [pickle.dumps(fragment) for fragment, _ in fragments],
                "schema": [pickle.dumps(schema) for _, schema in fragments],
            }
        )
        if self._managed_read_version is not None:
            snapshot = {
                "target": fragment_target(
                    self.uri,
                    None if self._target_kind == "uri" else self.table_id,
                    self.namespace_impl,
                    self.namespace_properties,
                    self.storage_options,
                    self.base_store_params,
                    self.initial_bases,
                ),
                "version": self._managed_read_version,
                "managed": self._target_kind == "managed",
                "transaction": self._transaction_id,
            }
            snapshot_type = pa.struct(
                [
                    ("target", pa.binary(32)),
                    ("version", pa.uint64()),
                    ("managed", pa.bool_()),
                    ("transaction", pa.string()),
                ]
            )
            result = result.append_column(
                "_lance_managed_snapshot",
                pa.array([snapshot] * len(fragments), type=snapshot_type),
            )
        return result
