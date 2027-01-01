from __future__ import annotations

import inspect
from collections.abc import Iterator
from functools import cached_property, partial
from typing import TYPE_CHECKING, Any, NamedTuple, Optional

import pyarrow as pa
import pyarrow.compute as pc
from ray.data._internal.util import _check_import, call_with_retry
from ray.data.block import BlockMetadata
from ray.data.context import DataContext
from ray.data.datasource import Datasource
from ray.data.datasource.datasource import ReadTask

from .utils import array_split, get_namespace_kwargs, has_namespace_params

if TYPE_CHECKING:
    import lance


# pylance 15 returns Blob v2 bytes as LargeBinary with this unnamed extension
# marker. A named Arrow extension carries ARROW:extension:name as well.
_BLOB_V2_SCAN_METADATA = {b"ARROW:extension:metadata": b""}


def _snapshot_timestamp(dataset: lance.LanceDataset) -> float:
    # PyLance converts the stored timestamp to a local datetime. Compare
    # instants even when the driver and worker use different time zones.
    timestamp = dataset.get_version()["timestamp"]
    return float(timestamp) if isinstance(timestamp, int) else timestamp.timestamp()


def _snapshot_transaction(dataset: lance.LanceDataset) -> str:
    transaction = dataset.read_transaction(dataset.version)
    if transaction is None or not transaction.uuid:
        raise ValueError("Cannot verify the table or branch snapshot")
    return transaction.uuid


class _FragmentSnapshot(NamedTuple):
    uri: str
    version: int
    branch: str | None
    transaction_id: str | None
    timestamp: float | None
    storage_options: dict[str, str] | None
    caller_options: dict[str, str] | None
    namespace_impl: str | None
    namespace_properties: dict[str, str] | None
    table_id: list[str] | None
    managed_versioning: bool
    base_store_params: dict[str, dict[str, Any]] | None
    route: dict[str, str] | None = None
    open_route: dict[str, str] | None = None

    def open(
        self,
        manifest: bytes | None = None,
        dataset_options: dict[str, Any] | None = None,
        *,
        for_commit: bool = False,
    ) -> lance.LanceDataset:
        import lance

        from ._managed import dataset_open

        kwargs = dict(dataset_options or {})
        kwargs.pop("asof", None)
        kwargs.update(
            get_namespace_kwargs(
                self.namespace_impl, self.namespace_properties, self.table_id
            )
        )
        has_ns = has_namespace_params(self.namespace_impl, self.table_id)
        named_snapshot = has_ns and (self.managed_versioning or self.branch is not None)
        if has_ns:
            from ._managed import guard_worker

            kwargs = guard_worker(
                kwargs,
                self.storage_options,
                self.route,
                self.open_route,
                self.caller_options if named_snapshot else None,
            )
        if for_commit and self.managed_versioning:
            from ._managed import guard_publication

            kwargs = guard_publication(kwargs, self.caller_options, self.route)
        kwargs["storage_options"] = (
            self.caller_options if named_snapshot else self.storage_options
        )
        if self.base_store_params:
            kwargs["base_store_params"] = self.base_store_params
        with dataset_open(kwargs):
            if self.branch is None and not self.managed_versioning:
                kwargs.update(
                    uri=self.uri,
                    version=self.version,
                    serialized_manifest=manifest,
                    namespace_client_managed_versioning=self.managed_versioning,
                )
                return lance.LanceDataset(**kwargs)
            if not has_ns:
                kwargs["uri"] = self.uri
            if self.branch is None:
                kwargs["version"] = self.version
                planned = lance.dataset(**kwargs)
            else:
                # The namespace client is bound to the table root, including when
                # the tag points into a branch with its own version numbers.
                kwargs.pop("version", None)
                root = lance.dataset(**kwargs)
                planned = root.checkout_version((self.branch, self.version))
        # A recreated table or branch can reuse the same name and version.
        if (
            planned.uri != self.uri
            or planned._namespace_client_managed_versioning != self.managed_versioning
            or _snapshot_timestamp(planned) != self.timestamp
            or _snapshot_transaction(planned) != self.transaction_id
        ):
            raise ValueError("The table or branch snapshot changed after planning")
        if named_snapshot:
            from ._managed import same_route, storage_route, verify_managed_history

            options = {
                **(planned.initial_storage_options or {}),
                **(planned._storage_options or {}),
            }
            # Compare the non-vending open route only: the vended refresh
            # route never re-injects keys a dataset open dropped.
            if not same_route(
                storage_route(options), storage_route(self.storage_options)
            ):
                raise ValueError("The managed storage route changed after planning")
            if for_commit and self.managed_versioning:
                verify_managed_history(planned, kwargs, self.branch)
        return planned


def _plan_fragment_snapshot(
    uri: str | None,
    storage_options: dict[str, str] | None,
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
    base_store_params: dict[str, dict[str, Any]] | None = None,
    dataset_options: dict[str, Any] | None = None,
) -> tuple[lance.LanceDataset, _FragmentSnapshot]:
    import lance

    table_id = table_id.copy() if table_id is not None else None
    namespace_properties = dict(namespace_properties or {})
    # A named open needs an initial mapping for PyLance to vend credentials.
    if namespace_impl or storage_options is not None:
        storage_options = dict(storage_options or {})
    kwargs = dict(dataset_options or {})
    kwargs.update(uri=uri, storage_options=storage_options)
    namespace = get_namespace_kwargs(namespace_impl, namespace_properties, table_id)
    has_ns = has_namespace_params(namespace_impl, table_id)
    if has_ns:
        from ._managed import guard_publication

        # Both tag resolution and an unmanaged commit can refresh the
        # planning handle's credentials before any worker is involved.
        kwargs.update(guard_publication(namespace, storage_options))
    if base_store_params:
        base_store_params = {uri: dict(opts) for uri, opts in base_store_params.items()}
        kwargs["base_store_params"] = base_store_params
    version = kwargs.get("version")
    branch = None
    from ._managed import dataset_open

    with dataset_open(kwargs):
        if isinstance(version, str):
            from lance_namespace import GetTableTagVersionRequest

            kwargs.pop("version")
            kwargs.pop("asof", None)
            root = lance.dataset(**kwargs)
            client = namespace.get("namespace_client")
            if root._namespace_client_managed_versioning and client is not None:
                # Every managed namespace resolves tags through the catalog, not
                # only REST: storage may have no such tag, or point it at a
                # different branch.
                ref = client.get_table_tag_version(
                    GetTableTagVersionRequest(id=table_id, tag=version)
                )
                branch, resolved_version = ref.branch, ref.version
            else:
                tag = root.tags.get(version)
                branch, resolved_version = tag["branch"], tag["version"]
            # A table's location may itself point to a branch. A tag on main
            # must stay distinguishable from a version relative to that location.
            branch = branch or "main"
            planned = root.checkout_version((branch, resolved_version))
        else:
            planned = lance.dataset(**kwargs)
    if planned._namespace_client_managed_versioning:
        from ._managed import require_published

        require_published(kwargs, planned.version, branch)
    # PyLance extracts per-base options from its native store configuration.
    # Keep the original base_<id> entries when recreating the worker store.
    options = {
        **(planned.initial_storage_options or {}),
        **(planned._storage_options or {}),
    }
    route = None
    open_route = None
    if has_ns:
        from ._managed import pin_storage_route

        # A single vend_credentials probe seeds the refresh route shared by
        # workers, publication and the planning handle itself; opens keep their
        # own non-vending route.
        client = kwargs.get("namespace_client")
        route = getattr(client, "pinned_route", None)
        if route is None:
            route = pin_storage_route(planned, namespace)
            pin_route = getattr(client, "pin_route", None)
            if pin_route is not None:
                pin_route(route)
        learned = getattr(client, "_open_route", None)
        open_route = dict(learned) if learned is not None else None
    verify = branch is not None or planned._namespace_client_managed_versioning
    return planned, _FragmentSnapshot(
        planned.uri,
        planned.version,
        branch,
        _snapshot_transaction(planned) if verify else None,
        _snapshot_timestamp(planned) if verify else None,
        options if has_ns else options or None,
        storage_options,
        namespace_impl,
        namespace_properties,
        table_id,
        planned._namespace_client_managed_versioning,
        base_store_params,
        route,
        open_route,
    )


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
        self._scanner_options = scanner_options or {}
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

        self._snapshot: _FragmentSnapshot | None = None
        self._fragments: Optional[list[lance.LanceFragment]] = None

    def __getstate__(self) -> dict[str, Any]:
        # Older Ray releases serialize the datasource along with grouped reads.
        # PyLance pickles native handles without the namespace commit handler.
        state = self.__dict__.copy()
        plan = state.pop("_plan", None)
        if plan is not None:
            state["_snapshot"] = plan[1]
        state["_fragments"] = None
        return state

    @cached_property
    def _plan(self) -> tuple[lance.LanceDataset, _FragmentSnapshot]:
        if self._snapshot is not None:
            return self._snapshot.open(
                dataset_options=self._dataset_options
            ), self._snapshot
        return _plan_fragment_snapshot(
            self._uri,
            self._storage_options,
            self._namespace_impl,
            self._namespace_properties,
            self._table_id,
            self._base_store_params,
            self._dataset_options,
        )

    @property
    def lance_dataset(self) -> lance.LanceDataset:
        return self._plan[0]

    @property
    def fragment_snapshot(self) -> _FragmentSnapshot:
        return self._plan[1]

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
        snapshot = self.fragment_snapshot
        serialized_manifest = (
            self._get_serialized_manifest()
            if snapshot.branch is None and not snapshot.managed_versioning
            else None
        )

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
                    snapshot,
                    serialized_manifest,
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
    snapshot: _FragmentSnapshot,
    manifest: Optional[bytes],
    scanner_options: dict[str, Any],
    retry_params: dict[str, Any],
    with_metadata: bool = False,
) -> Iterator[pa.Table]:
    lance_ds = snapshot.open(manifest)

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
            # Keep the shift unsigned: a plain Python int would box as int64
            # and cast _rowaddr's uint64 values to signed int64.
            fragid_values = pc.shift_right(rowaddr_col, pa.scalar(32, type=pa.uint64()))
            table = table.append_column("_fragid", fragid_values)

        if not with_metadata:
            for col in ("_rowaddr", "_fragid"):
                if col in table.column_names:
                    table = table.drop_columns([col])

        yield table
