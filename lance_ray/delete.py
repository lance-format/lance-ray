# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

import os
from typing import Any, Optional
from urllib.parse import urlsplit

import lance
from lance.fragment import FragmentMetadata

from .pool import get_or_create_pool
from .utils import get_namespace_kwargs, validate_uri_or_namespace


def _absolute_uri(uri: str) -> str:
    path = os.fspath(uri)
    if urlsplit(path).scheme and not os.path.splitdrive(path)[0]:
        return path
    # Lance expands the current user's home in local paths.
    if path == "~" or path.startswith(("~/", "~" + os.sep)):
        path = os.path.expanduser(path)
    return os.path.abspath(path)


def _partition_fragments(
    workloads: list[tuple[int, Optional[int]]], workers: int
) -> list[list[int]]:
    """Spread fragments over ``workers`` batches by their physical row count.

    Largest fragments go to the lightest batch first, ties break by fragment id,
    so the driver's partition is deterministic. A fragment whose physical row
    count is unknown counts as one row.
    """
    batches: list[list[int]] = [[] for _ in range(workers)]
    loads = [0] * workers
    for fragment_id, physical_rows in sorted(
        workloads, key=lambda item: (-(item[1] or 1), item[0])
    ):
        index = min(range(workers), key=lambda i: (loads[i], i))
        batches[index].append(fragment_id)
        loads[index] += physical_rows or 1
    return [batch for batch in batches if batch]


def _delete_fragments(
    dataset: lance.LanceDataset,
    fragment_ids: list[int],
    predicate: str,
) -> tuple[list[FragmentMetadata], list[int], int]:
    updated, removed = [], []
    count = 0
    for fragment_id in fragment_ids:
        fragment = dataset.get_fragment(fragment_id)
        if fragment is None:
            raise RuntimeError(
                f"Fragment {fragment_id} is missing from the planned version"
            )
        result = fragment.delete(predicate)
        if result is None:
            removed.append(fragment_id)
            count += fragment.count_rows()
        elif result.num_deletions != fragment.metadata.num_deletions:
            updated.append(result)
            count += result.num_deletions - fragment.num_deletions
    return updated, removed, count


def delete(
    uri: Optional[str] = None,
    *,
    predicate: str,
    table_id: Optional[list[str]] = None,
    num_workers: int = 4,
    storage_options: Optional[dict[str, str]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
) -> dict[str, int]:
    """Delete matching rows from one dataset snapshot using Ray workers.

    Supply a URI or a namespace and table ID. Use a deterministic SQL
    predicate: each worker evaluates it on its assigned fragments. Bind
    time-dependent values to literals before calling this function.

    The driver commits one Lance Delete after every worker succeeds, including
    when no rows match. A conflicting write can cause the commit to raise.
    Returns a dictionary with the number of newly deleted rows.
    """
    if (namespace_impl is None) != (table_id is None):
        raise ValueError("namespace_impl and table_id must be provided together")
    if namespace_properties is not None and namespace_impl is None:
        raise ValueError("namespace_properties requires namespace_impl and table_id")
    validate_uri_or_namespace(uri, namespace_impl, table_id)
    if num_workers < 1:
        raise ValueError("num_workers must be positive")
    if not isinstance(predicate, str) or not predicate.strip():
        raise ValueError("predicate must be a non-empty SQL string")
    if uri is not None:
        uri = _absolute_uri(uri)

    def open_dataset(version: Optional[int] = None) -> lance.LanceDataset:
        return lance.dataset(
            uri,
            version=version,
            storage_options=storage_options,
            **get_namespace_kwargs(namespace_impl, namespace_properties, table_id),
        )

    dataset = open_dataset()
    planned_uri, version = _absolute_uri(dataset.uri), dataset.version

    def run(fragment_ids: list[int]) -> tuple[list[FragmentMetadata], list[int], int]:
        snapshot = open_dataset(version)
        if _absolute_uri(snapshot.uri) != planned_uri:
            raise RuntimeError("Table location changed during distributed delete")
        return _delete_fragments(snapshot, fragment_ids, predicate)

    fragments = dataset.get_fragments()
    workloads: list[tuple[int, Optional[int]]] = [
        (fragment.fragment_id, fragment.physical_rows) for fragment in fragments
    ]
    updated: list[FragmentMetadata] = []
    removed: list[int] = []
    deleted = 0
    if workloads:
        workers = min(num_workers, len(workloads))
        with get_or_create_pool(
            processes=workers, ray_remote_args=ray_remote_args
        ) as pool:
            for changes, drops, count in pool.map(
                run, _partition_fragments(workloads, workers)
            ):
                updated.extend(changes)
                removed.extend(drops)
                deleted += count
    else:
        # With no workers, Lance still needs to validate the predicate.
        dataset.count_rows(filter=predicate)
    operation = lance.LanceOperation.Delete(updated, removed, predicate)
    lance.LanceDataset.commit(dataset, operation, read_version=version)
    return {"num_deleted_rows": deleted}
