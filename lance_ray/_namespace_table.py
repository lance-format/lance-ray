# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, NamedTuple

import lance
from lance.dataset import LanceDataset

from ._managed import (
    guard_publication,
    guard_worker,
    require_published,
    storage_route,
    verify_managed_history,
)
from .utils import get_namespace_kwargs


def _identity(dataset: LanceDataset) -> tuple[str, float]:
    # A recreated table can reuse the version and the location. Also
    # pin the loaded manifest, since read_transaction can reread its path.
    timestamp = dataset.get_version()["timestamp"]
    transaction = dataset.read_transaction(dataset.version)
    if transaction is None or not transaction.uuid:
        raise ValueError("Cannot verify the managed snapshot")
    instant = float(timestamp) if isinstance(timestamp, int) else timestamp.timestamp()
    return transaction.uuid, instant


class NamedTableSnapshot(NamedTuple):
    uri: str
    version: int
    identity: tuple[str, float]
    route: dict[str, str]
    storage_options: dict[str, Any]
    block_size: int | None
    namespace_impl: str | None
    namespace_properties: dict[str, str]
    table_id: list[str] | None

    def open(self, planned: LanceDataset | None = None) -> LanceDataset:
        # A serialized manifest holds only an offset to its index section.
        # Load both through the same registered version on each worker.
        namespace = get_namespace_kwargs(
            self.namespace_impl, self.namespace_properties, self.table_id
        )
        if planned is None:
            require_published(namespace, self.version)
        current = lance.dataset(
            version=self.version,
            storage_options=self.storage_options,
            block_size=self.block_size,
            **guard_worker(namespace, self.route),
        )
        # Resolve the lazy index section on this handle before checking
        # the transaction. A filter must not mix indexes from a replacement
        # manifest with fragments from the planned table.
        if planned is None:
            current.describe_indices()
        if (
            not current._namespace_client_managed_versioning
            or current.uri != self.uri
            or storage_route(current.initial_storage_options) != self.route
            or _identity(current) != self.identity
        ):
            raise ValueError("The managed snapshot changed after planning")
        if planned is not None:
            if current.lance_schema != planned.lance_schema or [
                f.metadata for f in current.get_fragments()
            ] != [f.metadata for f in planned.get_fragments()]:
                raise ValueError("The managed snapshot changed during the index build")
            verify_managed_history(
                current, {**namespace, "namespace_client": planned._namespace_client}
            )
        return current


@contextmanager
def index_publication(
    dataset: LanceDataset, snapshot: NamedTableSnapshot | None
) -> Iterator[None]:
    if snapshot is None:
        yield
        return
    # PyLance retains the commit handler on the returned mutable handle.
    # A later update must not depend on a retired index build version.
    client = dataset._namespace_client
    assert client is not None
    try:
        snapshot.open(dataset)
        yield
    finally:
        client.planned = None


def open_named_table_for_workers(
    storage_options: dict[str, Any] | None,
    block_size: int | None,
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
) -> tuple[LanceDataset, NamedTableSnapshot | None]:
    # Retain the original caller options separately from vended credentials.
    namespace_properties = dict(namespace_properties or {})
    table_id = list(table_id) if table_id is not None else None
    storage_options = dict(storage_options or {})
    namespace = get_namespace_kwargs(namespace_impl, namespace_properties, table_id)
    dataset = lance.dataset(
        storage_options=storage_options,
        block_size=block_size,
        # Search planning also reads metadata before dispatching any workers.
        **guard_publication(namespace, storage_options),
    )
    if not dataset._namespace_client_managed_versioning:
        return dataset, None
    require_published(namespace, dataset.version)
    return dataset, NamedTableSnapshot(
        dataset.uri,
        dataset.version,
        _identity(dataset),
        storage_route(dataset.initial_storage_options),
        storage_options,
        block_size,
        namespace_impl,
        namespace_properties,
        table_id,
    )
