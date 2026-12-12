# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

from typing import Any, NamedTuple

import lance
import ray
from lance.dataset import LanceDataset

from .utils import get_namespace_kwargs


class NamedTableSnapshot(NamedTuple):
    uri: str
    version: int
    manifest: bytes | ray.ObjectRef[bytes]
    storage_options: dict[str, str]
    block_size: int | None
    namespace_impl: str | None
    namespace_properties: dict[str, str] | None
    table_id: list[str] | None

    def open(self) -> LanceDataset:
        # Native dataset pickling drops the catalog client. An exact-version
        # catalog lookup also locates manifests stored outside the default path.
        return LanceDataset(
            self.uri,
            version=self.version,
            serialized_manifest=self.manifest
            if isinstance(self.manifest, bytes)
            else ray.get(self.manifest),
            storage_options=self.storage_options,
            block_size=self.block_size,
            namespace_client_managed_versioning=True,
            **get_namespace_kwargs(
                self.namespace_impl, self.namespace_properties, self.table_id
            ),
        )


def open_named_table_for_workers(
    storage_options: dict[str, Any] | None,
    block_size: int | None,
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
    *,
    share_manifest: bool = False,
) -> tuple[LanceDataset, NamedTableSnapshot | None]:
    # Preserve the config used to open the driver even if the caller reuses
    # its dictionaries or table ID while workers are being scheduled.
    namespace_properties = dict(namespace_properties or {})
    table_id = list(table_id) if table_id is not None else None
    dataset = lance.dataset(
        storage_options=dict(storage_options or {}),
        block_size=block_size,
        **get_namespace_kwargs(namespace_impl, namespace_properties, table_id),
    )
    if not dataset._namespace_client_managed_versioning:
        return dataset, None
    manifest = dataset._ds.serialized_manifest()
    return dataset, NamedTableSnapshot(
        dataset.uri,
        dataset.version,
        ray.put(manifest) if share_manifest and ray.is_initialized() else manifest,
        dataset._storage_options or {},
        block_size,
        namespace_impl,
        namespace_properties,
        table_id,
    )
