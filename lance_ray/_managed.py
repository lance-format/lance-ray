# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from copy import copy
from typing import Any, NamedTuple

import lance
from lance.dataset import LanceDataset
from lance.namespace import (
    DescribeTableRequest,
    DescribeTableVersionRequest,
    ListTableVersionsRequest,
)

_ROUTING_SUFFIXES = (
    "endpoint",
    "endpoint_url",
    "endpoint_url_s3",
    "endpoint_url_sts",
    "s3_express",
    "virtual_hosted_style_request",
    "virtual_hosted_style",
    "enable_virtual_host_style",
    "virtual_host_style",
    "profile",
    "region",
    "revision",
    "account_name",
    "use_emulator",
    "base_url",
    "service_url",
    "authority_host",
    "fabric_workload_host",
    "use_opendal",
    "goosefs_master_addr",
    "root",
    "root_certificates",
    "disable_system_certificates",
    "no_system_certificates",
    "default_headers",
    "proxy",
    "proxy_url",
    "proxy_excludes",
    "proxy_ca_certificate",
    "allow_http",
    "allow_invalid_certificates",
    "addressing_style",
    "dualstack",
    "cname",
    "skip_signature",
    "container_credentials_full_uri",
    "container_credentials_relative_uri",
)


def _unscoped_key(key: str) -> str:
    lower = key.lower()
    prefix, sep, rest = lower.partition(".")
    if sep and lower.startswith("base_") and prefix[5:] and rest:
        return rest
    return lower


def _is_routing_key(key: str) -> bool:
    scoped = _unscoped_key(key)
    return scoped.startswith("headers.") or scoped.endswith(_ROUTING_SUFFIXES)


def storage_route(options: dict[str, Any] | None) -> dict[str, str]:
    """Bind the storage target while allowing vended credentials to rotate."""
    return {
        key: str(value)
        for key, value in (options or {}).items()
        if _is_routing_key(key)
    }


def _route_values(route: dict[str, str], message: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for key, value in route.items():
        lower = key.lower()
        text = str(value)
        previous = values.get(lower)
        if previous is not None and previous != text:
            raise ValueError(message)
        values[lower] = text
    return values


def _check_route(
    supplied: dict[str, str], expected: dict[str, str], message: str
) -> None:
    expected_values = _route_values(expected, message)
    supplied_values = _route_values(supplied, message)
    for key, value in supplied_values.items():
        if expected_values.get(key) != value:
            raise ValueError(message)


def same_route(left: dict[str, str], right: dict[str, str]) -> bool:
    message = "Conflicting storage route options"
    try:
        return _route_values(left, message) == _route_values(right, message)
    except ValueError:
        return False


def with_storage_route(
    options: dict[str, str] | None, route: dict[str, str] | None
) -> dict[str, str]:
    merged = dict(options or {})
    if not route:
        return merged
    present = {key.lower() for key in merged}
    for key, value in route.items():
        if key.lower() not in present:
            merged[key] = value
    return merged


def _override_options(
    base: dict[str, Any], override: dict[str, Any], message: str
) -> dict[str, Any]:
    """Overlay options case-insensitively; PyLance merges keys case-sensitively."""
    _route_values({key: str(value) for key, value in base.items()}, message)
    _route_values({key: str(value) for key, value in override.items()}, message)
    merged = dict(base)
    for key, value in override.items():
        for existing in [k for k in merged if k != key and k.lower() == key.lower()]:
            del merged[existing]
        merged[key] = value
    return merged


def _normalize_case_variants(response: Any, caller: dict[str, Any] | None) -> Any:
    # The catalog may override a caller key under a different spelling. Repeat
    # that value under the caller's spelling so PyLance's case-sensitive overlay
    # cannot leave both keys with different values in the merged options.
    supplied = response.storage_options
    if not caller or supplied is None:
        return response
    extras = {
        caller_key: value
        for caller_key in caller
        for key, value in supplied.items()
        if caller_key != key and caller_key.lower() == key.lower()
    }
    if not extras:
        return response
    response = copy(response)
    response.storage_options = {**supplied, **extras}
    return response


def _inject_route(response: Any, route: dict[str, str]) -> Any:
    if response.storage_options is None or not route:
        return response
    present = {key.lower() for key in response.storage_options}
    missing = {key: value for key, value in route.items() if key.lower() not in present}
    if not missing:
        return response
    response = copy(response)
    response.storage_options = {**response.storage_options, **missing}
    return response


def _check_registration(
    client: Any, table_id: list[str], branch: str | None, version: int
) -> None:
    # A versioned dataset open can fall back to a storage manifest.
    # The namespace API omits branch for main; physical checkout still uses it.
    api_branch = None if branch == "main" else branch
    registered = client.describe_table_version(
        DescribeTableVersionRequest(id=table_id, branch=api_branch, version=version)
    )
    if registered.version.version != version:
        raise ValueError("The managed snapshot is no longer registered")


def require_published(
    namespace: dict[str, Any], version: int, branch: str | None = None
) -> int:
    """An empty catalog can still yield a readable storage-only dataset."""
    client = namespace["namespace_client"]
    table_id = namespace["table_id"]
    branch = None if branch == "main" else branch
    versions = client.list_table_versions(
        ListTableVersionsRequest(id=table_id, branch=branch, descending=True, limit=1)
    ).versions
    head = max((v.version for v in versions), default=0)
    if head < version:
        raise ValueError("Cannot use an unpublished managed snapshot")
    _check_registration(client, table_id, branch, version)
    return head


def _vending(request: Any) -> bool:
    # Native callbacks pass a dict, Python callers pass a request model.
    if isinstance(request, dict):
        return request.get("vend_credentials") is True
    return getattr(request, "vend_credentials", None) is True


def _checked_options(response: Any, route: dict[str, str], *, refresh: bool) -> Any:
    supplied = storage_route(response.storage_options)
    expected = route or {}
    message = (
        "Credential refresh changed the planned storage route"
        if refresh
        else "The managed snapshot storage route changed"
    )
    _check_route(supplied, expected, message)
    if refresh and expected and response.storage_options is not None:
        # Lance resolves each refreshed map per base before overlaying it
        # on initial options. Keep scoped routes without retaining old tokens.
        response = _inject_route(response, expected)
    return response


def _check_open_route(
    supplied: dict[str, str], learned: dict[str, str] | None, message: str
) -> None:
    # A non-vending open never re-injects the planned route, so a catalog that
    # replaces or drops a key it returned earlier redirects the dataset.
    if learned is not None and not same_route(supplied, learned):
        raise ValueError(message)


class _WorkerNamespace:
    """Allow refreshed credentials without redirecting worker file I/O."""

    def __init__(
        self,
        client: Any,
        route: dict[str, str] | None,
        open_route: dict[str, str] | None = None,
        caller_options: dict[str, str] | None = None,
    ):
        self._client = client
        # None is unpinned; {} is a pinned empty route. Standard credential
        # vending has no routing keys and must still reject a redirected refresh.
        self._route = dict(route) if route is not None else None
        self._open_route = dict(open_route) if open_route is not None else None
        self._caller_options = caller_options
        self._opening = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    @contextmanager
    def opening(self) -> Iterator[None]:
        self._opening += 1
        try:
            yield
        finally:
            self._opening -= 1

    def describe_table(self, request: Any) -> Any:
        response = _normalize_case_variants(
            self._client.describe_table(request), self._caller_options
        )
        supplied = storage_route(response.storage_options)
        if self._route is None:
            # Pin the first route the namespace exposes, including an empty one.
            self._route = supplied
        refresh = _vending(request) and (not self._opening or isinstance(request, dict))
        if refresh:
            return _checked_options(response, self._route or {}, refresh=True)
        _check_open_route(
            supplied, self._open_route, "The managed snapshot storage route changed"
        )
        self._open_route = supplied
        if self._route:
            return _checked_options(response, self._route, refresh=False)
        return response


def guard_worker(
    namespace: dict[str, Any],
    options: dict[str, str] | None,
    route: dict[str, str] | None = None,
    open_route: dict[str, str] | None = None,
    caller_options: dict[str, str] | None = None,
) -> dict[str, Any]:
    if not namespace.get("namespace_client"):
        return namespace
    # An empty inferred route means "not pinned yet": an on-demand vending
    # response may still supply the route. An explicit {} stays pinned empty.
    bound = dict(route) if route is not None else (storage_route(options) or None)
    return {
        **namespace,
        "namespace_client": _WorkerNamespace(
            namespace["namespace_client"], bound, open_route, caller_options
        ),
    }


def pin_storage_route(
    dataset: LanceDataset, namespace: dict[str, Any]
) -> dict[str, str]:
    """Pin one storage route for planning, workers, and commit publication."""
    route = storage_route(
        {
            **(dataset.initial_storage_options or {}),
            **(dataset._storage_options or {}),
        }
    )
    client = namespace.get("namespace_client")
    table_id = namespace.get("table_id")
    if client is None or table_id is None:
        return route
    # Probe the unwrapped client so the fallback below covers only a namespace
    # that cannot vend credentials, never the guard's own route validation.
    raw = client
    while isinstance(raw, _CommitNamespace | _WorkerNamespace):
        raw = raw._client
    try:
        response = raw.describe_table(
            DescribeTableRequest(id=table_id, vend_credentials=True)
        )
    except Exception:
        # A namespace without on-demand vending keeps the route learned from
        # the planning open and the caller's explicit options.
        return route
    # On-demand keys are learned here, but a key the planning open already
    # returned must not change value under a vending probe.
    message = "The managed snapshot storage route changed"
    known = _route_values(route, message)
    learned = _route_values(getattr(client, "_open_route", None) or {}, message)
    for key, value in _route_values(
        storage_route(response.storage_options), message
    ).items():
        if (key in known and known[key] != value) or (
            key in learned and learned[key] != value
        ):
            raise ValueError(message)
    # Only fill keys the planning open could not see.
    return with_storage_route(route, storage_route(response.storage_options))


def snapshot_transaction_id(dataset: LanceDataset) -> str:
    transaction = dataset.read_transaction(dataset.version)
    if transaction is None or not transaction.uuid:
        raise ValueError("Cannot verify the managed snapshot")
    return str(transaction.uuid)


def _check_replay(
    dataset: LanceDataset,
    namespace: dict[str, Any],
    branch: str | None,
    end: int,
) -> None:
    # Native commits replay physical transactions. Catalog versions with
    # the same number can point to different manifests.
    if end <= dataset.version:
        return
    client = namespace["namespace_client"]
    checked = dataset.version
    if isinstance(client, _CommitNamespace) and client._verified_version is not None:
        checked = max(checked, client._verified_version)
    if end <= checked:
        return
    from .utils import with_resolved_uri

    uri = with_resolved_uri(dataset).uri
    options = dataset.initial_storage_options
    physical_route = client._route if isinstance(client, _CommitNamespace) else None
    physical_namespace = guard_worker(
        {
            "namespace_client": namespace["namespace_client"],
            "table_id": namespace["table_id"],
        },
        options,
        physical_route,
    )
    for version in range(checked + 1, end + 1):
        _check_registration(
            namespace["namespace_client"], namespace["table_id"], branch, version
        )
        with dataset_open(namespace):
            catalog = dataset.checkout_version((branch, version) if branch else version)
        # Keep the namespace credential provider, but resolve the physical
        # manifest from the selected branch without catalog versioning.
        with dataset_open(physical_namespace):
            physical = LanceDataset(
                uri,
                version=version,
                storage_options=options,
                namespace_client_managed_versioning=False,
                **physical_namespace,
            )
        left = catalog.read_transaction(version)
        right = physical.read_transaction(version)
        if (
            left is None
            or right is None
            or not left.uuid
            or left.uuid != right.uuid
            or catalog.get_version()["timestamp"] != physical.get_version()["timestamp"]
        ):
            raise ValueError("Catalog and storage disagree on the managed snapshot")
        if isinstance(client, _CommitNamespace):
            client._verified_version = version


class _Plan(NamedTuple):
    version: int
    uri: str
    timestamp: Any
    route: dict[str, str]
    branch: str | None
    transaction_id: str


class _CommitNamespace:
    """Recheck the snapshot and actual native rebase before forwarding a commit."""

    def __init__(
        self,
        client: Any,
        options: dict[str, str] | None,
        route: dict[str, str] | None = None,
        open_route: dict[str, str] | None = None,
    ):
        self._client = client
        self._options = dict(options or {})
        # None is unpinned; {} is a pinned empty route.
        self._route: dict[str, str] | None = dict(route) if route is not None else None
        self._open_route: dict[str, str] | None = (
            dict(open_route) if open_route is not None else None
        )
        self.planned: _Plan | None = None
        self._verified_version: int | None = None
        self._opening = 0
        # PyLance turns a locally raised guard error into an unknown-commit
        # OSError. Keep the real error for the caller that owns the commit.
        self.error: Exception | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    @contextmanager
    def opening(self) -> Iterator[None]:
        self._opening += 1
        try:
            yield
        finally:
            self._opening -= 1

    @property
    def pinned_route(self) -> dict[str, str] | None:
        return self._route

    def pin_route(self, route: dict[str, str]) -> None:
        """Share the planned refresh route with the planning handle's provider."""
        self._route = dict(route)

    def _ensure_route(self, response: Any) -> dict[str, str]:
        # A non-vending open must not pin a partial route before planning has
        # probed on-demand vending. Catalog values win over case-variant caller
        # keys; internal case conflicts in either map are rejected here.
        if self._route is not None:
            return self._route
        message = "Conflicting storage route options"
        # The catalog's own open route is part of the plan: a refresh may rotate
        # credentials but must keep the target the open already validated.
        base = _override_options(self._options, self._open_route or {}, message)
        base = _override_options(base, response.storage_options or {}, message)
        if self.planned is not None:
            base = _override_options(base, self.planned.route, message)
        return storage_route(base)

    def describe_table(self, request: Any) -> Any:
        response = _normalize_case_variants(
            self._client.describe_table(request), self._options
        )
        # Upstream PyLance sets vend_credentials on dataset opens too. Only a
        # native callback (dict) or a call outside an explicit open is a
        # credential refresh; opens validate the catalog's returned route
        # without re-injecting the planned route.
        refresh = _vending(request) and (not self._opening or isinstance(request, dict))
        supplied = storage_route(response.storage_options)
        if refresh:
            if self._route is None and self._open_route:
                # A redirected vending response still fails against the route
                # the catalog returned when the dataset was opened.
                _check_route(
                    supplied,
                    self._open_route,
                    "Credential refresh changed the planned storage route",
                )
            candidate = (
                self._route
                if self._route is not None
                else with_storage_route(self._ensure_route(response), supplied)
            )
            checked = _checked_options(response, candidate, refresh=True)
            if self._route is None:
                self._route = candidate
            return checked
        _check_open_route(
            supplied, self._open_route, "The managed snapshot storage route changed"
        )
        self._open_route = supplied
        if self._route:
            return _checked_options(response, self._route, refresh=False)
        return response

    def create_table_version(self, request: Any) -> Any:
        # The native callback passes a dict, Python callers can use a model.
        self.error = None
        fields = request if isinstance(request, dict) else request.model_dump()
        try:
            if self.planned is not None:
                version, uri, timestamp, route, branch, transaction_id = self.planned
                # Keep catalog lookups on the same client used for registration.
                namespace = {"namespace_client": self, "table_id": fields["id"]}
                # The planned base version must still be registered: a versioned
                # open otherwise falls back to an unregistered storage manifest.
                require_published(namespace, version, branch)
                with dataset_open(namespace):
                    current = lance.dataset(
                        version=version if branch is None else None,
                        # A route learned only from on-demand vending must bind
                        # the publication open too, not just the workers.
                        storage_options=with_storage_route(self._options, route),
                        **namespace,
                    )
                    if branch is not None:
                        current = current.checkout_version((branch, version))
                if (
                    not current._namespace_client_managed_versioning
                    or current.uri != uri
                    or not same_route(
                        storage_route(current.initial_storage_options), route
                    )
                    or current.get_version()["timestamp"] != timestamp
                    or snapshot_transaction_id(current) != transaction_id
                ):
                    raise ValueError("The managed snapshot changed before publication")
                predecessor = fields["version"] - 1
                if predecessor > version:
                    require_published(namespace, predecessor, branch)
                    _check_replay(current, namespace, branch, predecessor)
        except Exception as exc:
            self.error = exc
            raise
        return self._client.create_table_version(request)


@contextmanager
def dataset_open(namespace: dict[str, Any]) -> Iterator[None]:
    # Publication wraps the worker guard. Mark every layer so a vending request
    # from an upstream PyLance dataset open cannot be mistaken for a refresh.
    client = namespace.get("namespace_client")
    with ExitStack() as stack:
        while isinstance(client, _CommitNamespace | _WorkerNamespace):
            stack.enter_context(client.opening())
            client = client._client
        yield


def guard_publication(
    namespace: dict[str, Any],
    storage_options: dict[str, str] | None,
    route: dict[str, str] | None = None,
    open_route: dict[str, str] | None = None,
) -> dict[str, Any]:
    if not namespace.get("namespace_client"):
        return namespace
    return {
        **namespace,
        "namespace_client": _CommitNamespace(
            namespace["namespace_client"], storage_options, route, open_route
        ),
    }


def verify_managed_history(
    dataset: LanceDataset, namespace: dict[str, Any], branch: str | None = None
) -> None:
    """Check publication before starting a native commit and at submission."""
    # PyLance 15 lists physical versions, even on a managed dataset. Read the
    # physical head first and re-read the catalog head once when it is ahead:
    # a concurrent managed commit can expose its manifest before its catalog
    # version, and that is not an unpublished historical version.
    latest = dataset.versions(descending=True, limit=1)
    physical_latest = latest[0]["version"] if latest else dataset.version
    head = require_published(namespace, dataset.version, branch)
    if physical_latest > head:
        head = require_published(namespace, dataset.version, branch)
    if physical_latest > head:
        raise ValueError("Cannot commit across an unpublished version")
    # Physical replay can already refresh credentials on this client.
    client = namespace["namespace_client"]
    if isinstance(client, _CommitNamespace):
        client.planned = _Plan(
            dataset.version,
            dataset.uri,
            dataset.get_version()["timestamp"],
            storage_route(dataset.initial_storage_options),
            branch,
            snapshot_transaction_id(dataset),
        )
        client._verified_version = dataset.version
    _check_replay(dataset, namespace, branch, head)
