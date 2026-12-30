# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

from copy import copy
from typing import Any, NamedTuple

import lance
from lance.dataset import LanceDataset
from lance.namespace import DescribeTableVersionRequest, ListTableVersionsRequest


def storage_route(options: dict[str, Any] | None) -> dict[str, str]:
    """Bind the storage target while allowing vended credentials to rotate."""
    routing_keys = (
        "endpoint",
        "endpoint_url",
        "endpoint_url_s3",
        "virtual_hosted_style_request",
        "enable_virtual_host_style",
        "profile",
        "region",
        "revision",
        "account_name",
        "use_emulator",
        "base_url",
        "use_opendal",
        "goosefs_master_addr",
        "root",
    )
    return {
        key: str(value)
        for key, value in (options or {}).items()
        if key.lower().endswith(routing_keys)
    }


def _check_registration(
    client: Any, table_id: list[str], branch: str | None, version: int
) -> None:
    # A versioned dataset open can fall back to a storage manifest.
    registered = client.describe_table_version(
        DescribeTableVersionRequest(id=table_id, branch=branch, version=version)
    )
    if registered.version.version != version:
        raise ValueError("The managed snapshot is no longer registered")


def require_published(
    namespace: dict[str, Any], version: int, branch: str | None = None
) -> int:
    """An empty catalog can still yield a readable storage-only dataset."""
    client = namespace["namespace_client"]
    table_id = namespace["table_id"]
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
    if any(route.get(key) != value for key, value in supplied.items()):
        raise ValueError("Credential refresh changed the planned storage route")
    if refresh and route and response.storage_options is not None:
        # Lance resolves each refreshed map per base before overlaying it
        # on initial options. Keep scoped routes without retaining old tokens.
        response = copy(response)
        response.storage_options = {**route, **response.storage_options}
    return response


class _WorkerNamespace:
    """Allow refreshed credentials without redirecting worker file I/O."""

    def __init__(self, client: Any, route: dict[str, str]):
        self._client = client
        self._route = route

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    def describe_table(self, request: Any) -> Any:
        response = self._client.describe_table(request)
        return _checked_options(response, self._route, refresh=_vending(request))


def guard_worker(
    namespace: dict[str, Any], options: dict[str, Any] | None
) -> dict[str, Any]:
    if not namespace.get("namespace_client"):
        return namespace
    return {
        **namespace,
        "namespace_client": _WorkerNamespace(
            namespace["namespace_client"], storage_route(options)
        ),
    }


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
    from .utils import with_resolved_uri

    uri = with_resolved_uri(dataset).uri
    options = dataset.initial_storage_options
    physical_namespace = guard_worker(
        {
            "namespace_client": namespace["namespace_client"],
            "table_id": namespace["table_id"],
        },
        options,
    )
    for version in range(dataset.version + 1, end + 1):
        _check_registration(
            namespace["namespace_client"], namespace["table_id"], branch, version
        )
        catalog = dataset.checkout_version((branch, version) if branch else version)
        # Keep the namespace credential provider, but resolve the physical
        # manifest from the selected branch without catalog versioning.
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


class _Plan(NamedTuple):
    version: int
    uri: str
    timestamp: Any
    route: dict[str, str]
    branch: str | None


class _CommitNamespace:
    """Recheck the snapshot and actual native rebase before forwarding a commit."""

    def __init__(self, client: Any, options: dict[str, str] | None):
        self._client = client
        self._options = dict(options or {})
        self._route: dict[str, str] | None = None
        self.planned: _Plan | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    def describe_table(self, request: Any) -> Any:
        response = self._client.describe_table(request)
        if _vending(request):
            route = self.planned.route if self.planned else self._route
            return _checked_options(response, route or {}, refresh=True)
        if self._route is None:
            # The driver may read data before the first commit is prepared.
            self._route = storage_route(
                {**self._options, **(response.storage_options or {})}
            )
        return response

    def create_table_version(self, request: Any) -> Any:
        # The native callback passes a dict, Python callers can use a model.
        fields = request if isinstance(request, dict) else request.model_dump()
        if self.planned is not None:
            version, uri, timestamp, route, branch = self.planned
            # Keep catalog lookups on the same client used for registration.
            namespace = {"namespace_client": self, "table_id": fields["id"]}
            current = lance.dataset(
                version=version if branch is None else None,
                storage_options=self._options,
                **namespace,
            )
            if branch is not None:
                current = current.checkout_version((branch, version))
            if (
                not current._namespace_client_managed_versioning
                or current.uri != uri
                or storage_route(current.initial_storage_options) != route
                or current.get_version()["timestamp"] != timestamp
            ):
                raise ValueError("The managed snapshot changed before publication")
            predecessor = fields["version"] - 1
            if predecessor > version:
                require_published(namespace, predecessor, branch)
                _check_replay(current, namespace, branch, predecessor)
        return self._client.create_table_version(request)


def guard_publication(
    namespace: dict[str, Any], storage_options: dict[str, str] | None
) -> dict[str, Any]:
    if not namespace.get("namespace_client"):
        return namespace
    return {
        **namespace,
        "namespace_client": _CommitNamespace(
            namespace["namespace_client"], storage_options
        ),
    }


def verify_managed_history(
    dataset: LanceDataset, namespace: dict[str, Any], branch: str | None = None
) -> None:
    """Check publication before starting a native commit and at submission."""
    head = require_published(namespace, dataset.version, branch)
    # PyLance 15 lists physical versions, even on a managed dataset.
    latest = dataset.versions(descending=True, limit=1)
    if latest and latest[0]["version"] > head:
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
        )
    _check_replay(dataset, namespace, branch, head)
