import pickle
from collections.abc import Iterable, Iterator, Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Optional,
    Union,
)

import pyarrow as pa
from lance_namespace import (
    DeclareTableResponse,
    DescribeTableRequest,
    DescribeTableResponse,
    TableAlreadyExistsError,
    TableNotFoundError,
)
from ray.data import DataContext
from ray.data._internal.util import _check_import
from ray.data.datasource.datasink import Datasink, WriteResult

from .fragment import (
    FragmentSchema,
    FragmentStream,
    FragmentStreamFactory,
    prepare_fragment_write_options,
    write_fragment,
)
from .utils import (
    APPEND_URI_NAMESPACE_CONFLICT,
    fragment_target,
    get_namespace_kwargs,
    get_or_create_namespace,
    managed_table_has_version,
    managed_transaction_id,
    materialize_initial_bases,
    normalize_initial_bases,
    normalize_table_location,
)

if TYPE_CHECKING:
    from lance import LanceDataset
    from lance.fragment import FragmentMetadata
    from lance.schema import LanceSchema
    from lance_namespace import LanceNamespace

    import pandas as pd

#: Staged managed fragments also carry their original read version.
WriteReceipt = tuple[bytes, bytes] | tuple[bytes, bytes, int, Optional[str]]
WriteReturn = Sequence[WriteReceipt]


def _same_lance_schema(left: "LanceSchema", right: "LanceSchema") -> bool:
    # Lance equality checks field IDs but ignores top-level schema metadata.
    return left == right and left.to_pyarrow().equals(
        right.to_pyarrow(), check_metadata=True
    )


def _declare_table_with_fallback(
    namespace: "LanceNamespace",
    table_id: list[str],
    location: Optional[str] = None,
) -> DeclareTableResponse:
    """Declare a table using declare_table, falling back to create_empty_table.

    ``location`` is the caller-requested table location. The namespace spec
    treats it as optional, so implementations that manage their own layout may
    reject or ignore it; ``create_empty_table`` has no location field at all,
    which is why the fallback can only report the location it chose.

    """
    try:
        from lance_namespace import DeclareTableRequest

        declare_request = DeclareTableRequest(id=table_id, location=location)
        return namespace.declare_table(declare_request)
    except (AttributeError, NotImplementedError):
        # Fallback for older namespace implementations without declare_table
        if location is not None:
            raise ValueError(
                "This namespace implementation does not support declaring a "
                "table at a requested location, so 'uri' cannot be validated "
                "before registration. Omit 'uri' to let the namespace choose "
                "the location, or use a namespace implementation that supports "
                "'declare_table'."
            ) from None
        from lance_namespace import CreateEmptyTableRequest

        create_request = CreateEmptyTableRequest(id=table_id)
        create_response = namespace.create_empty_table(create_request)
        # The legacy create response has no versioning policy.
        described = _describe_table_if_present(namespace, table_id)
        return DeclareTableResponse(
            location=create_response.location,
            storage_options=create_response.storage_options,
            managed_versioning=getattr(described, "managed_versioning", None),
        )


def _describe_table(
    namespace: "LanceNamespace", table_id: list[str]
) -> DescribeTableResponse:
    """Return the namespace's write location and policy for an existing table."""
    return namespace.describe_table(
        DescribeTableRequest(id=table_id, check_declared=True)
    )


def _describe_table_if_present(
    namespace: "LanceNamespace", table_id: list[str]
) -> Optional[DescribeTableResponse]:
    """Return an existing table's metadata without mutating the namespace."""
    try:
        return _describe_table(namespace, table_id)
    except TableNotFoundError:
        return None


def _locations_conflict(uri: Optional[str], namespace_location: Optional[str]) -> bool:
    """Whether a caller uri and a namespace location denote different places."""
    if uri is None or namespace_location is None:
        return False
    return normalize_table_location(uri) != normalize_table_location(namespace_location)


def _location_conflict_error(
    uri: Optional[str],
    namespace_location: Optional[str],
    table_id: list[str],
    note: str = "",
) -> ValueError:
    return ValueError(
        f"The namespace resolved table {table_id} to location "
        f"{namespace_location!r}, which conflicts with the provided uri "
        f"{uri!r}. Drop 'uri' to write to the namespace location, or pass a "
        f"uri that matches it.{note}"
    )


def _deregister_declared_table(
    namespace: "LanceNamespace",
    table_id: list[str],
    namespace_location: Optional[str],
) -> str:
    """Remove a registration without deleting its data; return a failure note."""
    try:
        from lance_namespace import DeregisterTableRequest

        namespace.deregister_table(DeregisterTableRequest(id=table_id))
    except Exception as exc:
        return (
            f" The table was left registered at {namespace_location!r} because"
            f" deregistering it failed ({exc}); inspect or remove the"
            " registration before retrying."
        )
    return ""


def _declare_table_at_location(
    namespace: "LanceNamespace",
    table_id: list[str],
    uri: Optional[str],
) -> DeclareTableResponse:
    """Declare a table, undoing the registration when the location conflicts.

    A successful declare call created the registration, so a namespace that
    ignores the requested location leaves a catalog entry behind. The namespace
    API has no dry-run that resolves a new table's location before registration;
    use deregistration, never drop_table, because the latter also deletes data.
    """
    table = _declare_table_with_fallback(namespace, table_id, uri)
    if _locations_conflict(uri, table.location):
        note = _deregister_declared_table(namespace, table_id, table.location)
        raise _location_conflict_error(uri, table.location, table_id, note)
    return table


def _resolve_table_location(
    uri: Optional[str],
    namespace_location: Optional[str],
    table_id: list[str],
) -> Optional[str]:
    """Pick the write location from the caller uri and the namespace location.

    Data must land where the catalog points, so a caller uri that disagrees with
    the namespace location is an error instead of a value to drop: writing to
    the uri would leave the catalog resolving to a table without data, and
    writing to the namespace location would silently ignore the caller.
    """
    if _locations_conflict(uri, namespace_location):
        raise _location_conflict_error(uri, namespace_location, table_id)
    if uri is not None and namespace_location is None:
        return uri
    return namespace_location


class _BaseLanceDatasink(Datasink[WriteReturn]):
    """Base class for Lance Datasink."""

    def __init__(
        self,
        uri: Optional[str] = None,
        table_id: Optional[list[str]] = None,
        *args: Any,
        schema: Optional[pa.Schema] = None,
        mode: Literal["create", "append", "overwrite"] = "create",
        enable_stable_row_ids: bool = False,
        storage_options: Optional[dict[str, Any]] = None,
        base_store_params: Optional[dict[str, dict[str, Any]]] = None,
        initial_bases: Optional[list[Any]] = None,
        target_bases: Optional[list[str]] = None,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[dict[str, str]] = None,
        **kwargs: Any,
    ):
        super().__init__(*args, **kwargs)

        if initial_bases and mode != "create":
            raise ValueError("'initial_bases' can only be used with mode='create'")
        self.initial_bases = normalize_initial_bases(
            initial_bases, namespace=namespace_impl is not None and table_id is not None
        )

        self._caller_storage_options = dict(storage_options or {})
        merged_storage_options = self._caller_storage_options.copy()

        # Store namespace_impl and namespace_properties for worker reconstruction
        self._namespace_impl = namespace_impl
        self._namespace_properties = dict(namespace_properties or {})

        # Construct namespace from impl and properties (cached per worker)
        namespace = get_or_create_namespace(namespace_impl, namespace_properties)

        self.table_id: Optional[list[str]]
        self.uri: Optional[str]
        self._managed_versioning = False
        self._stage_existing = False
        self._overwrite_schema: Optional[LanceSchema] = None
        self._planned_transaction: Optional[str] = None
        if namespace is not None and table_id is not None:
            self.table_id = list(table_id)

            table: DescribeTableResponse | DeclareTableResponse
            if mode == "append":
                if uri is not None:
                    raise ValueError(APPEND_URI_NAMESPACE_CONFLICT)
                table = _describe_table(namespace, table_id)
            elif mode == "overwrite":
                # Validate an existing registration before creating metadata.
                existing = _describe_table_if_present(namespace, table_id)
                if existing is None:
                    table = _declare_table_at_location(namespace, table_id, uri)
                else:
                    table = existing
                    self._stage_existing = managed_table_has_version(
                        namespace, table_id, existing
                    )
            else:
                if _describe_table_if_present(namespace, table_id) is not None:
                    raise TableAlreadyExistsError(f"Table {table_id!r} already exists.")
                table = _declare_table_at_location(namespace, table_id, uri)

            if table.storage_options:
                merged_storage_options.update(table.storage_options)
            self.uri = _resolve_table_location(uri, table.location, table_id)
            self._managed_versioning = (
                getattr(table, "managed_versioning", None) is True
            )
        else:
            self.table_id = None
            self.uri = uri

        self.schema = schema
        self.mode = mode
        self.enable_stable_row_ids = enable_stable_row_ids
        self.read_version: Optional[int] = None
        self.storage_options = merged_storage_options
        self.base_store_params = base_store_params
        self.target_bases = target_bases

    @property
    def namespace_kwargs(self) -> dict[str, Any]:
        """Arguments for opening and publishing the driver's dataset."""
        kwargs = get_namespace_kwargs(
            self._namespace_impl, self._namespace_properties, self.table_id
        )
        if self._managed_versioning:
            kwargs["namespace_client_managed_versioning"] = True
        return kwargs

    @property
    def dataset_uri(self) -> str:
        """The resolved dataset URI, which every write/commit step requires."""
        if self.uri is None:
            raise ValueError(
                "No dataset location is available. Provide 'uri', or "
                "'namespace_impl' + 'table_id' pointing at a table whose "
                "namespace reports a location."
            )
        return self.uri

    @property
    def supports_distributed_writes(self) -> bool:
        return True

    def _open_dataset(self, version: Optional[int] = None) -> "LanceDataset":
        from lance import LanceDataset

        return LanceDataset(
            self.dataset_uri,
            version=version,
            storage_options=self.storage_options,
            base_store_params=self.base_store_params,
            **self.namespace_kwargs,
        )

    def on_write_start(self, schema: Optional[pa.Schema] = None) -> None:
        _check_import(self, module="lance", package="pylance")
        if self.mode == "append" or self._stage_existing:
            ds = self._open_dataset()
            self.read_version = ds.version
            if self._managed_versioning:
                self._planned_transaction = managed_transaction_id(ds)
            if self._stage_existing:
                self._overwrite_schema = ds.lance_schema
            if self.mode == "append" and self.schema is None:
                self.schema = ds.schema

    def _check_fragment_schema(
        self, previous: Optional[FragmentSchema], schema: FragmentSchema
    ) -> None:
        if self.mode == "append":
            if not isinstance(schema, pa.Schema):
                raise ValueError("Cannot append fragments staged for overwrite")
            return
        if previous is None:
            return
        if isinstance(previous, pa.Schema) and isinstance(schema, pa.Schema):
            if not self._managed_versioning or previous.equals(
                schema, check_metadata=True
            ):
                return
        elif (
            not isinstance(previous, pa.Schema)
            and not isinstance(schema, pa.Schema)
            and _same_lance_schema(previous, schema)
        ):
            return
        raise ValueError(
            "Cannot publish fragments with different schemas or write modes"
        )

    def _schema_for_append_fragments(self, schema: pa.Schema) -> "LanceSchema":
        # Default staged writers use append IDs. They can replace the data
        # only when the entire original schema is still in effect.
        planned = self._overwrite_schema
        if planned is None or not planned.to_pyarrow().equals(
            schema, check_metadata=True
        ):
            raise ValueError(
                "Restage with LanceFragmentWriter(mode='overwrite') "
                "to replace the managed table schema."
            )
        return planned

    def on_write_complete(
        self,
        write_result: WriteResult[WriteReturn] | list[WriteReturn],
    ) -> None:
        import warnings

        import lance

        if not write_result:
            warnings.warn(
                "write_results is empty.",
                DeprecationWarning,
                stacklevel=2,
            )
            return

        # Older Ray releases pass the raw per-task return values, newer ones
        # pass an aggregated ``WriteResult``; support both.
        write_results: list[WriteReturn]
        if hasattr(write_result, "write_returns"):
            write_results = write_result.write_returns
        else:
            write_results = write_result

        if len(write_results) == 0:
            warnings.warn(
                "write results is empty. please check ray version or internal error",
                DeprecationWarning,
                stacklevel=2,
            )
            return

        fragments: list[FragmentMetadata] = []
        schema: Optional[FragmentSchema] = None
        schema_bytes: Optional[bytes] = None
        staged: set[tuple[int, Optional[str]]] = set()
        read_version = self.read_version
        for batch in write_results:
            for receipt in batch:
                fragments.append(pickle.loads(receipt[0]))
                # A task can return many fragments sharing the same schema.
                if receipt[1] != schema_bytes:
                    schema_bytes = receipt[1]
                    candidate = pickle.loads(schema_bytes)
                    self._check_fragment_schema(schema, candidate)
                    schema = candidate
                if len(receipt) == 4 and receipt[2]:
                    staged.add((receipt[2], receipt[3]))
        if schema is None:
            return
        if self._managed_versioning and self.table_id is not None:
            from ._managed import storage_route

            table = _describe_table(
                self.namespace_kwargs["namespace_client"], self.table_id
            )
            # Rebuild from caller options so a removed override cannot survive
            # in the options used to stage the fragments.
            options = {**self._caller_storage_options, **(table.storage_options or {})}
            if (
                table.managed_versioning is not True
                or not table.location
                or _locations_conflict(self.dataset_uri, table.location)
                or storage_route(options) != storage_route(self.storage_options)
            ):
                raise ValueError("The managed table changed while staging fragments")
            self.storage_options = options
        if self.read_version is not None and self._planned_transaction is not None:
            staged.add((self.read_version, self._planned_transaction))
        has_bases = False
        oldest: Optional[LanceDataset] = None
        for version, transaction_id in staged:
            # Check each staged snapshot once, including a reused version
            # number after a table has been dropped and recreated.
            source = self._open_dataset(version)
            if self.mode == "overwrite" and source.base_paths():
                has_bases = True
            if managed_transaction_id(source) != transaction_id:
                raise ValueError(
                    "Fragments were staged against a different managed snapshot"
                )
            if (
                self._overwrite_schema is not None
                and isinstance(schema, pa.Schema)
                and not _same_lance_schema(source.lance_schema, self._overwrite_schema)
            ):
                raise ValueError(
                    "Staged fragments have different Lance field identities "
                    "from the planned managed overwrite."
                )
            # Native conflict checks must cover the oldest staged version.
            if oldest is None or version < oldest.version:
                oldest = source
        namespace = self.namespace_kwargs
        if oldest is not None:
            from ._managed import guard_publication, verify_managed_history

            read_version = oldest.version
            namespace = guard_publication(namespace, self._caller_storage_options)
            verify_managed_history(oldest, namespace)
        elif self._managed_versioning:
            from ._managed import guard_worker

            namespace = guard_worker(namespace, self.storage_options)
        commit_kwargs: dict[str, Any] = {}
        if self._managed_versioning and self.read_version is None:
            # An overwrite based on version zero must never rebase over a
            # concurrent first publication.
            read_version = 0
            commit_kwargs["max_retries"] = 0
        elif has_bases:
            # A restore can remove or rebind bases referenced by data files
            # or by Blob descriptors embedded in primary storage.
            commit_kwargs["max_retries"] = 0
        op: Optional[lance.LanceOperation.BaseOperation] = None
        if self.mode in {"create", "overwrite"}:
            if self._managed_versioning and isinstance(schema, pa.Schema):
                schema = self._schema_for_append_fragments(schema)
            op = lance.LanceOperation.Overwrite(
                schema,
                fragments,
                initial_bases=(
                    materialize_initial_bases(self.initial_bases)
                    if self.mode == "create"
                    else None
                ),
            )
        elif self.mode == "append":
            op = lance.LanceOperation.Append(fragments)
        if op:
            if self.base_store_params:
                commit_kwargs["base_store_params"] = self.base_store_params
            lance.LanceDataset.commit(
                self.dataset_uri,
                op,
                read_version=read_version,
                storage_options=self.storage_options,
                enable_stable_row_ids=self.enable_stable_row_ids,
                **namespace,
                **commit_kwargs,
            )


class LanceDatasink(_BaseLanceDatasink):
    """Lance Ray Datasink.

    Write a Ray dataset to lance.

    If we expect to write larger-than-memory files,
    we can use `LanceFragmentWriter` and `LanceFragmentCommitter`.

    Args:
        uri : the base URI of the dataset.
            Together with ``namespace_impl`` + ``table_id`` in ``create`` or
            ``overwrite`` mode, this is the requested table location: it is
            forwarded to the namespace when the table is declared and must match
            the location the namespace reports for an existing table.
            ``append`` mode rejects the combination, since the registered table
            already owns its location.
        table_id : List[str], optional
            The table identifier as a list of strings.
            Used together with namespace_impl and namespace_properties.
        schema : pyarrow.Schema, optional.
            The schema of the dataset.
        mode : str, optional
            The write mode. Default is 'append'.
            Choices are 'append', 'create', 'overwrite'.
        min_rows_per_file : int, optional
            The minimum number of rows per file. Default is 1024 * 1024.
        max_rows_per_file : int, optional
            The maximum number of rows per file. Default is 64 * 1024 * 1024.
        max_bytes_per_file : int, optional
            The maximum number of bytes per file. This is a soft limit. If not
            provided, the PyLance default is used.
        data_storage_version: optional, str, default None
            The version of the data storage format to use. Newer versions are more
            efficient but require newer versions of lance to read.  The default is
            "legacy" which will use the legacy v1 version.  See the user guide
            for more details.
        enable_stable_row_ids : bool, default False
            Enable stable row IDs for the dataset and all written fragments.
        storage_options : Dict[str, Any], optional
            The storage options for the writer. Default is None.
        base_store_params : dict, optional
            Runtime-only storage options keyed by registered base path URI.
            Used for BlobV2 references that live outside the dataset root.
        initial_bases : list, optional
            Lance DatasetBasePath objects to register when creating a new dataset.
        target_bases : list of str, optional
            References to base paths where data should be written. Each string
            is resolved by matching base name or base path URI from registered
            bases.
        target_all_bases : bool, optional
            Select all registered bases, including primary storage when True
            and excluding it when False. None preserves the default. Mutually
            exclusive with non-empty target_bases. Round-robin restarts for
            each write task; it is not coordinated across workers.
        external_blob_mode : {"reference", "ingest"}, default "reference"
            How external blob URIs are handled on write. ``"reference"`` stores
            external blob references, while ``"ingest"`` reads external bytes
            and writes them into Lance-managed storage.
        allow_external_blob_outside_bases : bool, default False
            Whether external blob references outside registered bases are allowed.
            Only applies when ``external_blob_mode="reference"``.
        namespace_impl : str, optional
            The namespace implementation type (e.g., "rest", "dir").
            Used together with namespace_properties and table_id for credentials
            vending in distributed workers.
        namespace_properties : Dict[str, str], optional
            Properties for connecting to the namespace.
            Used together with namespace_impl and table_id for credentials vending.
    """

    NAME = "Lance"
    WRITE_FRAGMENTS_ERRORS_TO_RETRY = ["LanceError(IO)"]
    WRITE_FRAGMENTS_MAX_ATTEMPTS = 10
    WRITE_FRAGMENTS_RETRY_MAX_BACKOFF_SECONDS = 32

    def __init__(
        self,
        uri: Optional[str] = None,
        table_id: Optional[list[str]] = None,
        *args: Any,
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
        **kwargs: Any,
    ):
        allow_external_blob_outside_bases = prepare_fragment_write_options(
            target_bases=target_bases,
            target_all_bases=target_all_bases,
            base_store_params=base_store_params,
            external_blob_mode=external_blob_mode,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            stacklevel=2,
        )

        super().__init__(
            uri,
            table_id,
            *args,
            schema=schema,
            mode=mode,
            enable_stable_row_ids=enable_stable_row_ids,
            storage_options=storage_options,
            base_store_params=base_store_params,
            initial_bases=initial_bases,
            target_bases=target_bases,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
            **kwargs,
        )

        if min_rows_per_file is None or min_rows_per_file <= 0:
            raise ValueError("min_rows_per_file must not be None and must be positive")
        if max_rows_per_file is None or max_rows_per_file <= 0:
            raise ValueError("max_rows_per_file must not be None and must be positive")
        if min_rows_per_file > max_rows_per_file:
            raise ValueError(
                f"min_rows_per_file: {min_rows_per_file} must be less than max_rows_per_file: {max_rows_per_file}"
            )
        self.min_rows_per_file = min_rows_per_file
        self.max_rows_per_file = max_rows_per_file
        self.max_bytes_per_file = max_bytes_per_file
        self.data_storage_version = data_storage_version
        self.target_all_bases = target_all_bases
        self.external_blob_mode = external_blob_mode
        self.allow_external_blob_outside_bases = allow_external_blob_outside_bases
        # if mode is append, read_version is read from existing dataset.
        self.read_version: Optional[int] = None

        match = []
        match.extend(self.WRITE_FRAGMENTS_ERRORS_TO_RETRY)
        match.extend(DataContext.get_current().retried_io_errors)
        self._retry_params: dict[str, Any] = {
            "description": "write lance fragments",
            "match": match,
            "max_attempts": self.WRITE_FRAGMENTS_MAX_ATTEMPTS,
            "max_backoff_s": self.WRITE_FRAGMENTS_RETRY_MAX_BACKOFF_SECONDS,
        }

    @property
    def min_rows_per_write(self) -> int:
        return self.min_rows_per_file

    def get_name(self) -> str:
        return self.NAME

    def write(
        self,
        blocks: Iterable[Union[pa.Table, "pd.DataFrame"]],
        ctx: Any,
    ) -> list[tuple[bytes, bytes]]:
        stream: FragmentStream | FragmentStreamFactory = blocks
        if self._retry_params.get("max_attempts", 1) > 1:
            # Retain the existing block objects, without copying their Arrow data.
            replayable_blocks = list(blocks)

            def stream_factory() -> Iterator[Union[pa.Table, "pd.DataFrame"]]:
                return iter(replayable_blocks)

            stream = stream_factory

        mode: Literal["create", "append", "overwrite"] = "append"
        if self._managed_versioning:
            mode = "create" if self.read_version is None else self.mode
        fragments_and_schema = write_fragment(
            stream,
            self.dataset_uri,
            mode=mode,
            schema=self.schema,
            max_rows_per_file=self.max_rows_per_file,
            max_bytes_per_file=self.max_bytes_per_file,
            data_storage_version=self.data_storage_version,
            enable_stable_row_ids=self.enable_stable_row_ids,
            storage_options=self.storage_options,
            base_store_params=self.base_store_params,
            initial_bases=self.initial_bases if self.mode == "create" else None,
            target_bases=self.target_bases,
            target_all_bases=self.target_all_bases,
            external_blob_mode=self.external_blob_mode,
            allow_external_blob_outside_bases=self.allow_external_blob_outside_bases,
            namespace_impl=self._namespace_impl,
            namespace_properties=self._namespace_properties,
            table_id=self.table_id,
            managed_read_version=(self.read_version or 0)
            if self._managed_versioning
            else None,
            retry_params=self._retry_params,
        )
        return [
            (pickle.dumps(fragment), pickle.dumps(schema))
            for fragment, schema in fragments_and_schema
        ]


class LanceFragmentCommitter(_BaseLanceDatasink):
    """Lance Committer as Ray Datasink.

    This is used with `LanceFragmentWriter` to write large-than-memory data to
    lance file.

    A managed table requires fragments staged with the same namespace,
    table ID, storage routing options and initial bases. Published versions
    must have a readable transaction ID. Restage legacy two-column receipts
    before publishing to a managed table. Do not drop the table or delete
    uncommitted files during a write, including before the first publication.
    """

    @property
    def num_rows_per_write(self) -> int:
        return 1

    def get_name(self) -> str:
        return f"LanceCommitter({self.mode})"

    def write(
        self,
        blocks: Iterable[Union[pa.Table, "pd.DataFrame"]],
        _ctx: Any,
    ) -> WriteReturn:
        """Passthrough the fragments to commit phase"""
        receipts: list[WriteReceipt] = []
        target: Optional[bytes] = None
        for block in blocks:
            # If block is empty, skip to get "fragment" and "schema" filed
            if len(block) == 0:
                continue

            if not isinstance(block, pa.Table):
                block = pa.Table.from_pandas(block)
            columns = ["fragment", "schema"]
            if "_lance_managed_snapshot" in block.column_names:
                columns.append("_lance_managed_snapshot")
            for row in block.select(columns).to_pylist():
                snapshot = row.get("_lance_managed_snapshot")
                if snapshot is None:
                    if not self._managed_versioning:
                        receipts.append((row["fragment"], row["schema"]))
                        continue
                    raise ValueError(
                        "Missing managed table snapshot. Restage the fragments "
                        "using LanceFragmentWriter with the same namespace and table ID."
                    )
                if target is None:
                    target = fragment_target(
                        self.dataset_uri,
                        self.table_id,
                        self._namespace_impl,
                        self._namespace_properties,
                        self.storage_options,
                        self.base_store_params,
                        self.initial_bases,
                    )
                if target != snapshot.get("target") or (
                    snapshot["managed"] and not self._managed_versioning
                ):
                    raise ValueError(
                        "Fragments were staged for a different managed table"
                    )
                if not self._managed_versioning:
                    receipts.append((row["fragment"], row["schema"]))
                    continue
                if snapshot["version"] == 0 and self.read_version is not None:
                    raise ValueError(
                        "Fragments were staged before the managed table's first version"
                    )
                if snapshot["version"] > 0 and self.read_version is None:
                    raise ValueError(
                        "Fragments were staged after the managed table's first version. "
                        "Recreate the committer for the published table."
                    )
                receipts.append(
                    (
                        row["fragment"],
                        row["schema"],
                        snapshot["version"],
                        snapshot["transaction"],
                    )
                )
        return receipts
