import json
import os
import re
import sys
from collections.abc import Iterable, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
from functools import lru_cache
from hashlib import sha256
from typing import TYPE_CHECKING, Any, Optional, TypeVar
from urllib.parse import unquote, urlparse, urlsplit

from ._snapshot import manifest_digest

if TYPE_CHECKING:
    import lance
    from lance_namespace import LanceNamespace

T = TypeVar("T")

# Cache size for namespace clients per worker, configurable via environment variable
_NAMESPACE_CACHE_SIZE = int(os.environ.get("LANCE_RAY_NAMESPACE_CACHE_SIZE", "16"))

_PYLANCE_5 = (5, 0, 0)


def _absolute_uri(uri: str) -> str:
    path = os.fspath(uri)
    if urlsplit(path).scheme and not os.path.splitdrive(path)[0]:
        return path
    if path == "~" or path.startswith(("~/", "~" + os.sep)):
        path = os.path.expanduser(path)
    return os.path.abspath(path)


def _normalize_location(location: str) -> str:
    """Normalize a location so equivalent spellings compare equal.

    Local paths and ``file://`` URIs are compared in normalized filesystem
    form, so ``/tmp/t.lance``, ``file:///tmp/t.lance`` and ``/tmp/./t.lance``
    all denote the same dataset. Every other scheme only loses a trailing
    slash: object-store keys are literal, so a ``.`` segment is key data
    rather than navigation and must not be collapsed.
    """
    parsed = urlparse(location)
    if parsed.scheme and parsed.scheme.lower() != "file":
        return location.rstrip("/")
    path = unquote(parsed.path) if parsed.scheme else location
    return os.path.normpath(path)


def namespace_manages_versions(
    client: "LanceNamespace",
    table_id: list[str],
    expected_uri: Optional[str],
    *,
    declared: bool = False,
) -> bool:
    from lance_namespace import DescribeTableRequest

    info = client.describe_table(
        DescribeTableRequest(id=table_id, check_declared=declared)
    )
    if (
        expected_uri is None
        or info.location is None
        or _normalize_location(info.location) != _normalize_location(expected_uri)
    ):
        raise RuntimeError("Table location changed since snapshot planning")
    return info.managed_versioning is True


def find_write_dataset(uri: str, **options: Any) -> Optional["lance.LanceDataset"]:
    import lance

    try:
        return lance.LanceDataset(uri, **options)
    except ValueError as exc:
        # PyLance 15 maps DatasetNotFound to ValueError.
        if str(exc).startswith("Dataset at path ") and " was not found:" in str(exc):
            return None
        raise


def normalize_initial_bases(
    initial_bases: Optional[list[Any]],
) -> Optional[list[dict[str, Any]]]:
    """Convert Lance DatasetBasePath objects into Ray-serializable specs.

    If a base path does not specify an ``id`` (or uses the pylance
    default of 0), a unique id is auto-assigned starting from 1
    (id 0 is reserved for the dataset root).  This mirrors the
    auto-assignment that pylance's Rust layer performs inside
    ``write_dataset`` / ``write_fragments(return_transaction=True)``,
    which lance-ray bypasses by splitting write and commit into
    separate steps.
    """
    if not initial_bases:
        return None

    specs: list[dict[str, Any]] = []
    next_auto_id = 1
    for base in initial_bases:
        raw_id = base.get("id", 0) if isinstance(base, dict) else base.id
        is_root = (
            base.get("is_dataset_root", False)
            if isinstance(base, dict)
            else base.is_dataset_root
        )
        if is_root:
            assigned_id = 0
        elif raw_id not in (0, None):
            assigned_id = raw_id
        else:
            assigned_id = next_auto_id
            next_auto_id += 1
        specs.append(
            {
                "path": _absolute_uri(
                    base["path"] if isinstance(base, dict) else base.path
                ),
                "name": base.get("name") if isinstance(base, dict) else base.name,
                "is_dataset_root": is_root,
                "id": assigned_id,
            }
        )

    seen_ids: set[int] = set()
    for spec in specs:
        if spec["id"] in seen_ids:
            raise ValueError(
                f"Duplicate base path ID {spec['id']} detected. "
                "Base path IDs must be unique."
            )
        seen_ids.add(spec["id"])

    return specs


def copy_base_store_params(
    params: Optional[dict[str, dict[str, Any]]], *, creating_bases: bool
) -> Optional[dict[str, dict[str, Any]]]:
    if params is None:
        return None
    # Newly registered local bases get an absolute path. Lance looks up their
    # store options by the exact string persisted in the manifest.
    copied = {
        (_absolute_uri(path) if creating_bases else path): deepcopy(options)
        for path, options in params.items()
    }
    if len(copied) != len(params):
        raise ValueError("Multiple base-store bindings resolve to the same local path")
    return copied


def materialize_initial_bases(
    initial_bases: Optional[list[dict[str, Any]]],
) -> Optional[list[Any]]:
    """Rebuild Lance DatasetBasePath objects from serializable specs."""
    if not initial_bases:
        return None

    from lance import DatasetBasePath

    bases = []
    for base in initial_bases:
        if not isinstance(base, dict):
            raise TypeError("initial_bases must be normalized before materialization")
        if "id" not in base:
            raise ValueError(
                "Normalized base spec is missing 'id'. "
                "Ensure normalize_initial_bases() is called first."
            )
        bases.append(
            DatasetBasePath(
                base["path"],
                name=base.get("name"),
                is_dataset_root=base.get("is_dataset_root", False),
                id=base["id"],
            )
        )
    return bases


@lru_cache(maxsize=1)
def _pylance_version() -> tuple[int, ...]:
    """Return the installed pylance version as a comparable tuple."""
    import lance
    from packaging.version import parse

    v = parse(lance.__version__)
    return (v.major, v.minor, v.micro)


def has_namespace_params(
    namespace_impl: Optional[str],
    table_id: Optional[list[str]],
) -> bool:
    """Check if namespace parameters are provided.

    Only namespace_impl and table_id are required; namespace_properties can be None.

    Args:
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
        table_id: The table identifier as a list of strings.

    Returns:
        True if both namespace_impl and table_id are provided, False otherwise.
    """
    return namespace_impl is not None and table_id is not None


#: Append extends an already registered table, so the namespace owns its
#: location and a caller uri could not be honored. Shared by every entry point
#: that rejects the combination so the wording cannot drift apart.
APPEND_URI_NAMESPACE_CONFLICT = (
    "For append mode, cannot provide both 'uri' and namespace parameters. "
    "Use either 'uri' OR ('namespace_impl' + 'table_id')."
)


def validate_uri_or_namespace(
    uri: Optional[str],
    namespace_impl: Optional[str],
    table_id: Optional[list[str]],
) -> None:
    """Validate that either uri OR (namespace_impl + table_id) is provided.

    Args:
        uri: The URI of the dataset.
        namespace_impl: The namespace implementation type.
        table_id: The table identifier.

    Raises:
        ValueError: If both uri and namespace params are provided, or neither.
    """
    has_ns = has_namespace_params(namespace_impl, table_id)

    if uri is not None and has_ns:
        raise ValueError(
            "Cannot provide both 'uri' and namespace parameters. "
            "Use either 'uri' OR ('namespace_impl' + 'table_id')."
        )

    if uri is None and not has_ns:
        raise ValueError(
            "Must provide either 'uri' OR ('namespace_impl' + 'table_id')."
        )


@lru_cache(maxsize=_NAMESPACE_CACHE_SIZE)
def _get_cached_namespace(
    namespace_impl: str,
    namespace_properties_tuple: Optional[tuple[tuple[str, str], ...]],
) -> "LanceNamespace":
    """Internal cached namespace loader. Use get_or_create_namespace() instead."""
    import lance_namespace as ln

    namespace_properties = (
        dict(namespace_properties_tuple) if namespace_properties_tuple else {}
    )
    return ln.connect(namespace_impl, namespace_properties)


def get_or_create_namespace(
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
) -> Optional["LanceNamespace"]:
    """Get or create a cached namespace client.

    This function loads a namespace client from cache or creates a new one.
    The namespace client is cached per-worker using lru_cache. Module-level state
    persists across task invocations within the same Ray worker process, avoiding
    redundant network calls to recreate namespace connections.

    Args:
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
        namespace_properties: Properties for connecting to the namespace (can be None).

    Returns:
        A namespace client instance, or None if namespace_impl is not provided.
    """
    if namespace_impl is None:
        return None

    # Convert dict to hashable tuple for lru_cache (None if no properties)
    namespace_properties_tuple = (
        tuple(sorted(namespace_properties.items())) if namespace_properties else None
    )
    return _get_cached_namespace(namespace_impl, namespace_properties_tuple)


def resolve_namespace_table(
    uri: Optional[str],
    storage_options: Optional[dict[str, Any]],
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
) -> tuple[str, dict[str, Any]]:
    """Resolve a dataset location and merge namespace-vended storage options.

    Resolution rules:

    - When ``uri`` is provided it is returned as-is and the namespace is *not*
      consulted for location or storage options. The namespace client is still
      wired separately (via :func:`get_namespace_kwargs`) for credential
      refresh, so an explicit ``uri`` never picks up another table's
      credentials. Callers should additionally call
      :func:`validate_uri_or_namespace` to reject the ``uri`` + namespace
      combination up front.
    - When ``uri`` is ``None`` and namespace parameters are present, the table
      location is fetched from the namespace via ``describe_table`` and any
      namespace-returned storage options are merged on top of the caller's
      (namespace values win).

    Returns:
        A ``(uri, merged_storage_options)`` tuple with a non-None ``uri``.

    Raises:
        ValueError: If neither ``uri`` nor a resolvable namespace location is
            available.
    """
    merged_storage_options = dict(storage_options or {})

    if uri is not None:
        return uri, merged_storage_options

    if has_namespace_params(namespace_impl, table_id):
        namespace = get_or_create_namespace(namespace_impl, namespace_properties)
        if namespace is not None:
            from lance_namespace import DescribeTableRequest

            describe_response = namespace.describe_table(
                DescribeTableRequest(id=table_id)
            )
            location = describe_response.location
            if location is None:
                raise ValueError("Namespace did not return a 'location' for the table")
            if describe_response.storage_options:
                merged_storage_options.update(describe_response.storage_options)
            return location, merged_storage_options

    raise ValueError("Must provide either 'uri' OR ('namespace_impl' + 'table_id').")


def _create_storage_options_provider(
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
) -> Optional[Any]:
    """Create a LanceNamespaceStorageOptionsProvider (pylance 4.x only).

    Returns ``Any`` because ``LanceNamespaceStorageOptionsProvider`` no longer
    exists on pylance 5.0+, so it cannot be named as a static type here.
    """
    if not has_namespace_params(namespace_impl, table_id):
        return None

    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None:
        return None

    import lance

    if not hasattr(lance, "LanceNamespaceStorageOptionsProvider"):
        return None

    return lance.LanceNamespaceStorageOptionsProvider(
        namespace=namespace, table_id=table_id
    )


def get_namespace_kwargs(
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
) -> dict[str, Any]:
    """Return kwargs for pylance namespace / auth integration.

    Handles API differences between pylance versions:
    - pylance 4.x: ``namespace``, ``table_id``, ``storage_options_provider``
    - pylance 5.0+: ``namespace_client``, ``table_id``
    """
    if not has_namespace_params(namespace_impl, table_id):
        return {}

    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None:
        return {}

    kwargs: dict[str, Any] = {"table_id": table_id}

    if _pylance_version() >= _PYLANCE_5:
        kwargs["namespace_client"] = namespace
    else:
        kwargs["namespace"] = namespace
        provider = _create_storage_options_provider(
            namespace_impl, namespace_properties, table_id
        )
        if provider is not None:
            kwargs["storage_options_provider"] = provider

    return kwargs


def open_dataset(
    uri: Optional[str],
    storage_options: Optional[dict[str, Any]],
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
    *,
    dataset_options: Optional[dict[str, Any]] = None,
    **options: Any,
) -> "lance.LanceDataset":
    import lance

    if (namespace_impl is None) != (table_id is None):
        raise ValueError("namespace_impl and table_id must be provided together")
    if namespace_properties is not None and namespace_impl is None:
        raise ValueError("namespace_properties requires namespace_impl and table_id")
    validate_uri_or_namespace(uri, namespace_impl, table_id)
    kwargs = dict(dataset_options or {})
    kwargs.update(options, uri=uri, storage_options=storage_options)
    kwargs.update(get_namespace_kwargs(namespace_impl, namespace_properties, table_id))
    dataset = lance.dataset(**kwargs)
    # PyLance 15's as-of reopen drops the Python scanner defaults.
    if (
        kwargs.get("asof") is not None
        and kwargs.get("default_scan_options") is not None
    ):
        dataset._default_scan_options = kwargs["default_scan_options"]
    return dataset


@dataclass(frozen=True)
class DatasetAnchor:
    """Serializable worker open for the exact snapshot selected by the driver."""

    uri: str = field(repr=False)
    version: int
    options: dict[str, Any] = field(repr=False)
    namespace_impl: Optional[str] = field(default=None, repr=False)
    namespace_properties: Optional[dict[str, str]] = field(default=None, repr=False)
    table_id: Optional[list[str]] = field(default=None, repr=False)

    # PyLance 15 needs the table root to route managed manifest lookups to a branch.
    managed_branch: Optional[tuple[str, str]] = field(default=None, repr=False)
    manifest_digest: bytes = field(default=b"", repr=False)
    namespace_root: Optional[str] = field(default=None, repr=False)
    relative_base_cwd: Optional[str] = field(default=None, repr=False)

    @classmethod
    def from_dataset(
        cls,
        ds: "lance.LanceDataset",
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[dict[str, str]] = None,
        table_id: Optional[list[str]] = None,
        **open_options: Any,
    ) -> "DatasetAnchor":
        reconnect = any(
            value is not None
            for value in (namespace_impl, namespace_properties, table_id)
        )
        if reconnect:
            if ds._namespace_client is None:
                raise ValueError(
                    "Namespace arguments require a namespace-backed dataset"
                )
            if table_id != ds._table_id or namespace_impl is None:
                raise ValueError(
                    "Pass namespace_impl, namespace_properties and the dataset's "
                    "table_id so workers can reconnect to its namespace"
                )
            client = get_or_create_namespace(namespace_impl, namespace_properties)
            if client is not ds._namespace_client and (
                client is None
                or client.namespace_id() != ds._namespace_client.namespace_id()
            ):
                raise ValueError("The dataset and worker namespace must match")
        # PyLance 15 retains the input URI after a cross-branch checkout.
        # The native handle exposes the resolved branch URI on reconfiguration.
        uri = _absolute_uri(ds._ds._reconfigure().uri)
        managed = ds._namespace_client_managed_versioning
        managed_branch = None
        root_uri = uri
        if ds._namespace_client is not None and "/tree/" in uri.replace("\\", "/"):
            root = ds.checkout_version((None, None))
            root_uri = _absolute_uri(root._ds._reconfigure().uri)
            if managed and root_uri != uri:
                # Lance stores a branch at <root>/tree/<branch>, before any URI query.
                root_path = urlsplit(root_uri.replace("\\", "/")).path.rstrip("/")
                path = urlsplit(uri.replace("\\", "/")).path
                prefix = root_path + "/tree/"
                if not path.startswith(prefix):
                    raise ValueError(
                        "The managed branch does not belong to the planned table"
                    )
                managed_branch = (root_uri, path[len(prefix) :])
        raw_client = ds._namespace_client is not None and not reconnect
        anchor = cls(
            uri=uri,
            version=ds.version,
            options=deepcopy(
                {
                    "storage_options": ds.latest_storage_options()
                    if raw_client
                    else ds.initial_storage_options,
                    "base_store_params": ds._base_store_params,
                    "read_params": ds._read_params,
                    "default_scan_options": ds._default_scan_options,
                    "namespace_client_managed_versioning": managed and reconnect,
                    **open_options,
                }
            ),
            namespace_impl=namespace_impl,
            namespace_properties=deepcopy(namespace_properties),
            table_id=deepcopy(table_id),
            managed_branch=managed_branch,
            namespace_root=_normalize_location(root_uri)
            if ds._namespace_client is not None
            else None,
            manifest_digest=manifest_digest(ds._ds.serialized_manifest()),
            relative_base_cwd=os.getcwd()
            if any(
                not urlsplit(b.path).scheme and not os.path.isabs(b.path)
                for b in ds.base_paths().values()
            )
            else None,
        )
        if raw_client and managed:
            # Native namespace clients cannot be pickled. Preserve storage-only
            # reads where the canonical manifest is independently accessible.
            try:
                anchor.open()
            except (OSError, ValueError, RuntimeError) as exc:
                raise ValueError(
                    "Pass namespace_impl, namespace_properties and table_id "
                    "to read this managed snapshot on workers"
                ) from exc
        return anchor

    def _check_snapshot(self, ds: "lance.LanceDataset") -> None:
        if self.relative_base_cwd is not None and os.getcwd() != self.relative_base_cwd:
            raise RuntimeError(
                "The planned snapshot has a relative base in a different working directory"
            )
        if manifest_digest(ds._ds.serialized_manifest()) == self.manifest_digest:
            return
        raise RuntimeError(
            "The independently opened snapshot differs from the planned one"
        )

    def open(
        self, driver: Optional["lance.LanceDataset"] = None
    ) -> "lance.LanceDataset":
        import lance

        options = {
            **self.options,
            **get_namespace_kwargs(
                self.namespace_impl, self.namespace_properties, self.table_id
            ),
        }
        if driver is not None and driver._namespace_client is not None:
            options.update(
                namespace_client=driver._namespace_client,
                table_id=driver._table_id,
                namespace_client_managed_versioning=driver._namespace_client_managed_versioning,
            )
        client = options.get("namespace_client")
        if client is not None and (
            namespace_manages_versions(client, options["table_id"], self.namespace_root)
            != options["namespace_client_managed_versioning"]
        ):
            raise RuntimeError(
                "Namespace version management changed since snapshot planning"
            )
        if self.managed_branch is not None and options.get(
            "namespace_client_managed_versioning"
        ):
            root_uri, branch = self.managed_branch
            root = lance.LanceDataset(root_uri, **options)
            selected = root.checkout_version((branch, self.version))
        else:
            selected = lance.LanceDataset(self.uri, version=self.version, **options)
        self._check_snapshot(selected)
        return selected


def share_anchor(anchor: DatasetAnchor) -> Any:
    import ray

    return ray.put(anchor)


def _store_location_options(options: dict[str, Any]) -> dict[str, Any]:
    # Include unknown options: a provider can use them to select a backend.
    # Plain credentials and HTTP timeouts may change between the two stages.
    runtime_only = {
        "access_key_id",
        "aws_access_key_id",
        "secret_access_key",
        "aws_secret_access_key",
        "token",
        "aws_token",
        "session_token",
        "aws_session_token",
        "google_storage_token",
        "bearer_token",
        "azure_storage_token",
        "azure_storage_account_key",
        "connect_timeout",
        "timeout",
    }
    bound = {}
    for name, value in options.items():
        if name.lower() in runtime_only:
            continue
        if name.lower() in {"google_service_account_key", "service_account_key"}:
            # GCS credentials can include the object-store URL. Retain all
            # fields except the signing identity when comparing inline JSON.
            try:
                account = json.loads(value)
            except (TypeError, ValueError):
                account = None
            if isinstance(account, dict):
                value = {
                    k: v
                    for k, v in account.items()
                    if k not in {"private_key", "private_key_id", "client_email"}
                }
                if not value:
                    continue
        bound[name] = value
    return bound


def fragment_target_id(
    uri: str,
    anchor: Optional[DatasetAnchor],
    mode: str,
    initial_bases: Optional[list[dict[str, Any]]],
    storage_options: Optional[dict[str, Any]],
    base_store_params: Optional[dict[str, dict[str, Any]]],
    dataset: Optional["lance.LanceDataset"] = None,
) -> bytes:
    """Identify the physical destination and field-ID plan used for staging."""
    # Lance overlays base_<id>.<option> on shared options unless the caller
    # supplied an exact base URI binding, even an empty binding.
    scoped: dict[int, dict[str, Any]] = {}
    shared: dict[str, Any] = {}
    for name, value in (storage_options or {}).items():
        scope = re.fullmatch(r"base_([0-9]+)\.(.+)", name)
        if scope:
            scoped.setdefault(int(scope[1]), {})[scope[2]] = value
        else:
            shared[name] = value
    bases = (
        [(b.id, b.path, b.is_dataset_root) for b in dataset.base_paths().values()]
        if dataset is not None
        else [(b["id"], b["path"], b["is_dataset_root"]) for b in initial_bases or []]
    )
    exact = base_store_params or {}
    # Lance records numeric base IDs in data files. Names only select a base
    # while staging. Once the table exists, its manifest contains the mapping.
    key = (
        _normalize_location(_absolute_uri(uri)),
        mode if anchor else "create",
        (anchor.version, anchor.manifest_digest.hex()) if anchor else None,
        sorted(
            (
                base_id,
                _normalize_location(_absolute_uri(path)),
                root,
                _store_location_options(
                    exact.get(path, {**shared, **scoped.get(base_id, {})})
                ),
            )
            for base_id, path, root in bases
        ),
        _store_location_options(shared),
    )
    return sha256(json.dumps(key, sort_keys=True).encode()).digest()


def open_anchor(anchor_or_ref: Any) -> "lance.LanceDataset":
    import ray

    anchor: DatasetAnchor = (
        ray.get(anchor_or_ref)
        if isinstance(anchor_or_ref, ray.ObjectRef)
        else anchor_or_ref
    )
    return anchor.open()


def get_write_fragments_kwargs(
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
) -> dict[str, Any]:
    """Return kwargs for ``lance.fragment.write_fragments``.

    Handles API differences between pylance versions:
    - pylance 4.x: ``storage_options_provider``
    - pylance 5.0+: ``namespace_client``, ``table_id``
    """
    if not has_namespace_params(namespace_impl, table_id):
        return {}

    if _pylance_version() >= _PYLANCE_5:
        namespace = get_or_create_namespace(namespace_impl, namespace_properties)
        if namespace is None:
            return {}
        return {"namespace_client": namespace, "table_id": table_id}

    provider = _create_storage_options_provider(
        namespace_impl, namespace_properties, table_id
    )
    if provider is None:
        return {}
    return {"storage_options_provider": provider}


if sys.version_info >= (3, 12):
    from itertools import batched

    def array_split(iterable: Iterable[T], n: int) -> list[Sequence[T]]:
        """Split iterable into n chunks."""
        items = list(iterable)
        chunk_size = (len(items) + n - 1) // n
        return list(batched(items, chunk_size))
else:
    from more_itertools import divide

    def array_split(iterable: Iterable[T], n: int) -> list[Sequence[T]]:
        return list(map(list, divide(n, iterable)))
