import pickle
from collections.abc import Iterable, Iterator
from copy import deepcopy
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Optional,
    Union,
)

import pyarrow as pa
from lance_namespace import (
    DescribeTableRequest,
    TableAlreadyExistsError,
    TableNotFoundError,
)
from ray.data import DataContext
from ray.data._internal.util import _check_import
from ray.data.datasource.datasink import Datasink, WriteResult

from .fragment import (
    _TARGET_TRAILER,
    FragmentStream,
    FragmentStreamFactory,
    prepare_fragment_write_options,
    write_fragment,
)
from .utils import (
    APPEND_URI_NAMESPACE_CONFLICT,
    DatasetAnchor,
    _absolute_uri,
    _normalize_location,
    copy_base_store_params,
    find_write_dataset,
    fragment_target_id,
    get_namespace_kwargs,
    get_or_create_namespace,
    materialize_initial_bases,
    namespace_manages_versions,
    normalize_initial_bases,
)

if TYPE_CHECKING:
    from lance import LanceDataset
    from lance.fragment import FragmentMetadata
    from lance_namespace import LanceNamespace

    import pandas as pd

#: What a Lance write task hands back to the commit phase: one
#: ``(pickled fragment, pickled schema)`` pair per written fragment.
WriteReturn = list[tuple[bytes, bytes]]


def _declare_table_with_fallback(
    namespace: "LanceNamespace",
    table_id: list[str],
    location: Optional[str] = None,
) -> tuple[Optional[str], Optional[dict[str, str]]]:
    """Declare a table using declare_table, falling back to create_empty_table.

    ``location`` is the caller-requested table location. The namespace spec
    treats it as optional, so implementations that manage their own layout may
    reject or ignore it; ``create_empty_table`` has no location field at all,
    which is why the fallback can only report the location it chose.

    Returns:
        Tuple of (uri, storage_options). The namespace protocol marks the
        location as optional, so ``uri`` may be ``None``; the datasink raises
        when it later needs a location it does not have.
    """
    try:
        from lance_namespace import DeclareTableRequest

        declare_request = DeclareTableRequest(id=table_id, location=location)
        declare_response = namespace.declare_table(declare_request)
        return declare_response.location, declare_response.storage_options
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
        return create_response.location, create_response.storage_options


def _describe_table(
    namespace: "LanceNamespace", table_id: list[str]
) -> tuple[Optional[str], Optional[dict[str, str]]]:
    """Return the location and storage options of an already registered table."""
    describe_response = namespace.describe_table(
        DescribeTableRequest(id=table_id, check_declared=True)
    )
    return describe_response.location, describe_response.storage_options


def _describe_table_if_present(
    namespace: "LanceNamespace", table_id: list[str]
) -> Optional[tuple[Optional[str], Optional[dict[str, str]]]]:
    """Return an existing table's metadata without mutating the namespace."""
    try:
        return _describe_table(namespace, table_id)
    except TableNotFoundError:
        return None


def _locations_conflict(uri: Optional[str], namespace_location: Optional[str]) -> bool:
    """Whether a caller uri and a namespace location denote different places."""
    if uri is None or namespace_location is None:
        return False
    return _normalize_location(uri) != _normalize_location(namespace_location)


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
) -> tuple[Optional[str], Optional[dict[str, str]]]:
    """Declare a table, undoing the registration when the location conflicts.

    A successful declare call created the registration, so a namespace that
    ignores the requested location leaves a catalog entry behind. The namespace
    API has no dry-run that resolves a new table's location before registration;
    use deregistration, never drop_table, because the latter also deletes data.
    """
    ns_location, ns_storage_options = _declare_table_with_fallback(
        namespace, table_id, uri
    )
    if _locations_conflict(uri, ns_location):
        note = _deregister_declared_table(namespace, table_id, ns_location)
        raise _location_conflict_error(uri, ns_location, table_id, note)
    return ns_location, ns_storage_options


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

        if mode not in ("create", "append", "overwrite"):
            raise ValueError(f"Unknown write mode {mode!r}")
        if initial_bases and mode != "create":
            raise ValueError("'initial_bases' can only be used with mode='create'")

        merged_storage_options = deepcopy(storage_options) if storage_options else {}
        namespace_properties = deepcopy(namespace_properties)
        table_id = deepcopy(table_id)

        # Store namespace_impl and namespace_properties for worker reconstruction
        self._namespace_impl = namespace_impl
        self._namespace_properties = namespace_properties

        # Construct namespace from impl and properties (cached per worker)
        namespace = get_or_create_namespace(namespace_impl, namespace_properties)

        self.table_id: Optional[list[str]]
        self.uri: Optional[str]
        self._declared = False
        if namespace is not None and table_id is not None:
            self.table_id = table_id

            ns_location: Optional[str]
            ns_storage_options: Optional[dict[str, str]]
            if mode == "append":
                if uri is not None:
                    raise ValueError(APPEND_URI_NAMESPACE_CONFLICT)
                ns_location, ns_storage_options = _describe_table(namespace, table_id)
            elif mode == "overwrite":
                # Validate an existing registration before creating metadata.
                existing = _describe_table_if_present(namespace, table_id)
                if existing is None:
                    ns_location, ns_storage_options = _declare_table_at_location(
                        namespace, table_id, uri
                    )
                    self._declared = True
                else:
                    ns_location, ns_storage_options = existing
            else:
                if _describe_table_if_present(namespace, table_id) is not None:
                    raise TableAlreadyExistsError(f"Table {table_id!r} already exists.")
                ns_location, ns_storage_options = _declare_table_at_location(
                    namespace, table_id, uri
                )
                self._declared = True

            if ns_storage_options:
                merged_storage_options.update(ns_storage_options)
            self.uri = _resolve_table_location(uri, ns_location, table_id)
        else:
            self.table_id = None
            self.uri = _absolute_uri(uri) if uri is not None else None

        self.schema = schema
        self.mode = mode
        self.enable_stable_row_ids = enable_stable_row_ids
        self._anchor: Optional[DatasetAnchor] = None
        self._managed_versioning = False
        self.storage_options = merged_storage_options
        self.base_store_params = copy_base_store_params(
            base_store_params, creating_bases=bool(initial_bases)
        )
        self.initial_bases = normalize_initial_bases(initial_bases)
        self.target_bases = deepcopy(target_bases)

    @property
    def namespace_kwargs(self) -> dict[str, Any]:
        """Namespace wiring for pylance credential refresh."""
        return get_namespace_kwargs(
            self._namespace_impl, self._namespace_properties, self.table_id
        )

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

    def on_write_start(self, schema: Optional[pa.Schema] = None) -> None:
        _check_import(self, module="lance", package="pylance")

        namespace_kwargs = self.namespace_kwargs
        if self.table_id is not None:
            self._managed_versioning = namespace_manages_versions(
                namespace_kwargs["namespace_client"],
                self.table_id,
                self.dataset_uri,
                declared=True,
            )
        if self._declared:
            return
        ds = find_write_dataset(
            self.dataset_uri,
            storage_options=self.storage_options,
            base_store_params=self.base_store_params,
            namespace_client_managed_versioning=self._managed_versioning,
            **namespace_kwargs,
        )
        if ds is None:
            if self.mode == "append":
                raise ValueError(
                    "Destination does not exist but mode='append' was specified."
                )
            return
        if self.mode == "create":
            raise ValueError("Destination exists but mode='create' was specified.")
        self._set_snapshot(ds)
        if self.mode == "append" and self.schema is None:
            self.schema = ds.schema

    def _set_snapshot(self, ds: "LanceDataset") -> None:
        self._anchor = DatasetAnchor.from_dataset(
            ds, self._namespace_impl, self._namespace_properties, self.table_id
        )

    def on_write_complete(
        self,
        write_result: WriteResult[WriteReturn] | list[WriteReturn],
    ) -> None:
        import warnings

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
        schema: Optional[pa.Schema] = None
        for batch in write_results:
            for fragment_str, schema_str in batch:
                fragment = pickle.loads(fragment_str)
                fragments.append(fragment)
                schema = pickle.loads(schema_str)
        # Check weather writer has fragments or not.
        # Skip commit when there are no fragments.
        if not schema:
            return
        self._commit_fragments(schema, fragments)

    def _commit_fragments(
        self, schema: pa.Schema, fragments: list["FragmentMetadata"]
    ) -> "LanceDataset":
        import lance

        op: lance.LanceOperation.BaseOperation
        if self.mode in {"create", "overwrite"}:
            op = lance.LanceOperation.Overwrite(
                schema,
                fragments,
                initial_bases=(
                    materialize_initial_bases(self.initial_bases)
                    if self.mode == "create"
                    else None
                ),
            )
        else:
            op = lance.LanceOperation.Append(fragments)
        target = self._anchor.open() if self._anchor is not None else None
        commit_kwargs = self.namespace_kwargs
        if (
            target is None
            and self.table_id is not None
            and (
                namespace_manages_versions(
                    commit_kwargs["namespace_client"],
                    self.table_id,
                    self.dataset_uri,
                    declared=True,
                )
                != self._managed_versioning
            )
        ):
            raise RuntimeError(
                "Namespace version management changed since write planning"
            )
        if self.mode != "append":
            commit_kwargs["max_retries"] = 0
        return lance.LanceDataset.commit(
            target if target is not None else self.dataset_uri,
            op,
            read_version=target.version if target is not None else 0,
            storage_options=self.storage_options,
            enable_stable_row_ids=self.enable_stable_row_ids,
            base_store_params=self.base_store_params,
            namespace_client_managed_versioning=self._managed_versioning,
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
    ) -> WriteReturn:
        stream: FragmentStream | FragmentStreamFactory = blocks
        if self._retry_params.get("max_attempts", 1) > 1:
            # Retain the existing block objects, without copying their Arrow data.
            replayable_blocks = list(blocks)

            def stream_factory() -> Iterator[Union[pa.Table, "pd.DataFrame"]]:
                return iter(replayable_blocks)

            stream = stream_factory

        fragments_and_schema = self._write_fragments(stream)
        return [
            (pickle.dumps(fragment), pickle.dumps(schema))
            for fragment, schema in fragments_and_schema
        ]

    def _write_fragments(
        self,
        stream: FragmentStream | FragmentStreamFactory,
        *,
        max_rows_per_group: Optional[int] = 1024,
    ) -> list[tuple["FragmentMetadata", pa.Schema]]:
        return write_fragment(
            stream,
            self._anchor.open() if self._anchor is not None else self.dataset_uri,
            mode=self.mode,
            max_rows_per_group=max_rows_per_group,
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
            retry_params=self._retry_params,
        )


class LanceFragmentCommitter(_BaseLanceDatasink):
    """Lance Committer as Ray Datasink.

    This is used with `LanceFragmentWriter` to write large-than-memory data to
    lance file.

    Results from LanceFragmentWriter carry their planned destination and write
    mode inside the serialized fragment. For externally generated or legacy
    fragments, the caller is responsible for supplying matching metadata.
    Use matching explicit store configurations for both stages. Every node
    must resolve shared profiles, credential files and mounts to the same storage.
    """

    _existing_target_id: Optional[bytes] = None

    def _set_snapshot(self, ds: "LanceDataset") -> None:
        super()._set_snapshot(ds)
        self._existing_target_id = self._fragment_target_id(ds)

    def _fragment_target_id(self, ds: Optional["LanceDataset"] = None) -> bytes:
        return fragment_target_id(
            self.dataset_uri,
            self._anchor,
            self.mode,
            self.initial_bases,
            self.storage_options,
            self.base_store_params,
            ds,
        )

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
        v: WriteReturn = []
        expected = self._existing_target_id or self._fragment_target_id()
        trailer_size = len(_TARGET_TRAILER) + len(expected)
        for block in blocks:
            # If block is empty, skip to get "fragment" and "schema" filed
            if len(block) == 0:
                continue

            if not isinstance(block, pa.Table):
                block = pa.Table.from_pandas(block)
            for fragment, schema in zip(
                block["fragment"].to_pylist(), block["schema"].to_pylist(), strict=False
            ):
                if not isinstance(fragment, bytes) or not isinstance(schema, bytes):
                    raise ValueError("Expected serialized fragment metadata and schema")
                trailer = fragment[-trailer_size:]
                if (
                    trailer.startswith(_TARGET_TRAILER)
                    and trailer != _TARGET_TRAILER + expected
                ):
                    raise ValueError(
                        "Fragments were staged for a different destination snapshot, "
                        "storage location, or write mode"
                    )
                v.append((fragment, schema))
        return v
