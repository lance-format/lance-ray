# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

import logging
import math
import os
import time
import uuid
from bisect import bisect_left
from collections import defaultdict, deque
from collections.abc import Callable
from heapq import heappop, heappush
from itertools import accumulate
from typing import Any, Literal, Optional, TypeAlias, cast, get_args
from urllib.parse import urlsplit

import lance
import pyarrow as pa
import ray
from lance import Index
from lance.bitmap import Bitmap
from lance.dataset import IndexConfig, LanceDataset
from lance.indices import IndicesBuilder
from packaging import version
from ray.exceptions import ActorUnavailableError

from .field_path import resolve_arrow_field_path, resolve_dataset_field_path
from .utils import (
    get_namespace_kwargs,
    get_or_create_namespace,
    resolve_namespace_table,
    resolve_namespace_table_for_open,
    validate_uri_or_namespace,
    with_resolved_uri,
)

logger = logging.getLogger(__name__)


# Spelled as strings because pyarrow's classes are not subscriptable at
# runtime, only in the stubs.
_VectorIndexArtifact: TypeAlias = (
    "pa.Array[Any] | pa.FixedSizeListArray[Any] | pa.FixedShapeTensorArray[Any] | None"
)
_VectorIndexArtifactRef: TypeAlias = "_VectorIndexArtifact | ray.ObjectRef[Any]"
_VectorIndexArtifactRefs: TypeAlias = (
    "tuple[_VectorIndexArtifactRef, _VectorIndexArtifactRef]"
)

#: The closure a fragment handler factory hands to the worker pool.
_FragmentHandler: TypeAlias = Callable[[list[int]], dict[str, Any]]


def _dataset_load_kwargs(
    storage_options: Optional[dict[str, Any]],
    namespace_kwargs: dict[str, Any],
    block_size: Optional[int],
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "storage_options": storage_options,
        **namespace_kwargs,
    }
    if block_size is not None:
        kwargs["block_size"] = block_size
    return kwargs


def _index_exists(dataset: LanceDataset, name: str) -> bool:
    return any(index.name == name for index in dataset.describe_indices())


def _distribute_fragments_balanced(
    fragments: list[Any], num_segments: int, logger: logging.Logger
) -> list[list[int]]:
    """Partition fragments into contiguous, row-balanced index segments.

    Preserve dataset fragment order so that segment coverage does not prevent
    adjacent small fragments from being compacted. Binary search finds the
    smallest possible maximum row count across contiguous batches. If that
    partition has fewer segments than requested, repeatedly split the heaviest
    multi-fragment batch near its row-count midpoint. This avoids avoidable
    singleton tails while retaining the optimal maximum workload. Boundaries
    are deterministic for identical inputs.

    Parameters
    ----------
    fragments : list
        List of Lance fragment objects. Fragments are ordered by ID, which is
        their dataset order, before partitioning.
    num_segments : int
        Number of segment batches to distribute fragments across.
    logger : logging.Logger
        Logger instance for debugging information.

    Returns
    -------
    list[list[int]]
        Each inner list contains fragment IDs for one segment batch.
    """
    if num_segments <= 0:
        raise ValueError("num_segments must be positive")
    if not fragments:
        return []
    num_segments = min(num_segments, len(fragments))

    fragment_info: list[dict[str, int]] = []
    for fragment in sorted(fragments, key=lambda fragment: fragment.fragment_id):
        try:
            # Try to get fragment size information
            # fragment.count_rows() gives us the number of rows in the fragment
            row_count = fragment.count_rows()
            fragment_info.append({"id": fragment.fragment_id, "size": row_count})
        except Exception as exc:
            logger.warning(
                "Could not get size for fragment %s: %s. Using 1 as size estimate.",
                fragment.fragment_id,
                exc,
            )
            fragment_info.append({"id": fragment.fragment_id, "size": 1})

    total_size = sum(info["size"] for info in fragment_info)
    lower = max(
        max(info["size"] for info in fragment_info),
        (total_size + num_segments - 1) // num_segments,
    )
    upper = total_size
    while lower < upper:
        limit = (lower + upper) // 2
        batches_needed = 1
        workload = 0
        for info in fragment_info:
            if workload + info["size"] > limit:
                batches_needed += 1
                workload = 0
            workload += info["size"]
        if batches_needed <= num_segments:
            upper = limit
        else:
            lower = limit + 1

    prefix_rows = list(accumulate((info["size"] for info in fragment_info), initial=0))
    # Only multi-fragment runs are eligible for splitting. Prefer longer runs
    # on row-count ties (including zero rows), then the earlier starting point.
    splittable: list[tuple[int, int, int, int]] = []
    singletons: list[tuple[int, int, int, int]] = []

    def add_run(start: int, end: int) -> None:
        run = (-(prefix_rows[end] - prefix_rows[start]), -(end - start), start, end)
        if end - start > 1:
            heappush(splittable, run)
        else:
            singletons.append(run)

    start = 0
    workload = 0
    for i, info in enumerate(fragment_info):
        if i > start and workload + info["size"] > lower:
            add_run(start, i)
            start = i
            workload = 0
        workload += info["size"]
    add_run(start, len(fragment_info))

    # Reserving tail fragments for missing segments creates avoidable
    # singletons. Split the heaviest run without increasing the optimal limit.
    while len(splittable) + len(singletons) < num_segments:
        negative_rows, _, start, end = heappop(splittable)
        rows = -negative_rows
        if rows == 0:
            cut = (start + end + 1) // 2
        else:
            middle = bisect_left(
                prefix_rows,
                prefix_rows[start] + (rows + 1) // 2,
                start + 1,
                end,
            )
            candidates = {max(start + 1, middle - 1), min(end - 1, middle)}
            cut = min(
                candidates,
                key=lambda pos: (
                    abs(2 * (prefix_rows[pos] - prefix_rows[start]) - rows),
                    -pos,
                ),
            )
        add_run(start, cut)
        add_run(cut, end)

    runs = sorted(splittable + singletons, key=lambda run: run[2])
    segment_batches = [
        [info["id"] for info in fragment_info[start:end]] for _, _, start, end in runs
    ]
    segment_workloads = [-negative_rows for negative_rows, _, _, _ in runs]

    logger.info("Fragment distribution statistics:")
    logger.info("  Total fragments: %d", len(fragment_info))
    logger.info("  Total size: %d", total_size)
    logger.info("  Segments: %d", num_segments)

    for i, (batch, workload) in enumerate(
        zip(segment_batches, segment_workloads, strict=False)
    ):
        percentage = (workload / total_size * 100) if total_size > 0 else 0
        logger.info(
            "  Segment %d: %d fragments, workload: %d (%.1f%%)",
            i,
            len(batch),
            workload,
            percentage,
        )

    return segment_batches


class _BatchWorker:
    """Ray actor that runs one fragment-batch handler call at a time."""

    def run(self, handler: _FragmentHandler, fragment_ids: list[int]) -> dict[str, Any]:
        return handler(fragment_ids)


def _map_async_with_pool(
    create_fragment_handler: Callable[[], _FragmentHandler],
    fragment_batches: list[list[int]],
    *,
    num_workers: int,
    ray_remote_args: Optional[dict[str, Any]],
    error_prefix: str,
    max_task_retries: int = 0,
) -> list[dict[str, Any]]:
    """Run fragment batches on a pool of Ray actors, one batch per idle worker.

    Each batch is handed to whichever worker is idle at that moment, so a slow
    node only delays the batches it is actually running. (Ray's
    ``multiprocessing.Pool`` assigns batches round-robin at submission time,
    which makes a map of N batches wait for the slowest worker's fixed share
    of N.) Batches whose handler returned ``{"status": "error"}`` or whose
    Ray task/actor failed are resubmitted immediately, up to
    ``max_task_retries`` times each, rather than after every other batch has
    finished; handlers must therefore be idempotent.

    Workers are actors created with ``ray_remote_args`` (``num_cpus=0`` unless
    given, like Ray's Pool). A worker whose process dies is dropped from the
    pool unless ``{"max_restarts": ...}`` is set, in which case Ray restarts
    it and it keeps receiving batches.
    """
    remote_args = {"num_cpus": 0, **(ray_remote_args or {})}
    worker_cls: Any = ray.remote(**remote_args)(_BatchWorker)
    workers: list[Any] = [worker_cls.remote() for _ in range(num_workers)]
    try:
        fragment_handler = create_fragment_handler()
        results: dict[int, dict[str, Any]] = {}
        pending: deque[tuple[int, int]] = deque(
            (index, 0) for index in range(len(fragment_batches))
        )
        idle: list[Any] = []
        # A worker joins the idle list once Ray has actually started it, so a
        # batch never queues on an actor still waiting for cluster resources.
        starting: dict[Any, Any] = {w.__ray_ready__.remote(): w for w in workers}
        in_flight: dict[Any, tuple[Any, int, int]] = {}
        while pending or in_flight:
            while pending and idle:
                index, attempt = pending.popleft()
                worker = idle.pop()
                ref = worker.run.remote(fragment_handler, fragment_batches[index])
                in_flight[ref] = (worker, index, attempt)
            if not in_flight and not starting:
                raise RuntimeError("every worker has died")
            [ref], _ = ray.wait(list(in_flight) + list(starting), num_returns=1)
            if ref in starting:
                worker = starting.pop(ref)
                try:
                    ray.get(ref)
                    idle.append(worker)
                except ActorUnavailableError:
                    # Restarting under max_restarts: probe again shortly.
                    time.sleep(0.5)
                    starting[worker.__ray_ready__.remote()] = worker
                except Exception as exc:
                    logger.warning(
                        "Worker unavailable (%s); dropping it. Pass max_restarts "
                        "in ray_remote_args to restart dead workers",
                        exc,
                    )
                continue
            worker, index, attempt = in_flight.pop(ref)
            try:
                result = ray.get(ref)
                idle.append(worker)
            except Exception as exc:
                result = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
                # A live worker is ready again at once; a dead one is dropped
                # (or, with max_restarts, restarted) by the start path above.
                starting[worker.__ray_ready__.remote()] = worker
            results[index] = result
            if result.get("status") != "success" and attempt < max_task_retries:
                logger.warning(
                    "Batch %d failed (attempt %d of %d): %s; resubmitting",
                    index,
                    attempt + 1,
                    max_task_retries + 1,
                    result.get("error"),
                )
                pending.append((index, attempt + 1))
        return [results[i] for i in range(len(fragment_batches))]
    except Exception as exc:
        raise RuntimeError(f"{error_prefix}: {exc}") from exc
    finally:
        for worker in workers:
            ray.kill(worker)


def _resolve_num_segments(num_workers: int, num_segments: Optional[int]) -> int:
    if num_workers <= 0:
        raise ValueError(f"num_workers must be positive, got {num_workers}")
    if num_segments is None:
        return num_workers
    if num_segments <= 0:
        raise ValueError(f"num_segments must be positive, got {num_segments}")
    return num_segments


def _is_ray_object_ref(value: Any) -> bool:
    object_ref_type = getattr(ray, "ObjectRef", None)
    return object_ref_type is not None and isinstance(value, object_ref_type)


def _ray_put_index_artifact(value: Any) -> _VectorIndexArtifactRef:
    if value is None or _is_ray_object_ref(value):
        return cast("_VectorIndexArtifactRef", value)
    return ray.put(value)


def _ray_get_index_artifact(value: Any) -> _VectorIndexArtifact:
    if _is_ray_object_ref(value):
        return cast("_VectorIndexArtifact", ray.get(value))
    return cast("_VectorIndexArtifact", value)


def _put_vector_index_artifacts_in_object_store(
    ivf_centroids: _VectorIndexArtifact,
    pq_codebook: _VectorIndexArtifact,
) -> _VectorIndexArtifactRefs:
    return (
        _ray_put_index_artifact(ivf_centroids),
        _ray_put_index_artifact(pq_codebook),
    )


def _build_rabitq_model(*, dimension: int, num_bits: int = 1) -> str:
    """Build one shared RaBitQ rotation model for distributed IVF_RQ shards.

    ``dimension`` is the vector width and must satisfy Lance's IVF_RQ
    requirement that it is divisible by 8. ``num_bits`` controls the number of
    RaBitQ code bits per vector dimension and defaults to Lance's IVF_RQ default
    of 1; supported values are validated by ``lance.lance.indices.build_rq_model``.
    """
    from lance.lance import indices

    return indices.build_rq_model(dimension=dimension, num_bits=num_bits)


_ScalarIndexType: TypeAlias = Literal[
    "BTREE",
    "BITMAP",
    "LABEL_LIST",
    "INVERTED",
    "FTS",
    "NGRAM",
    "ZONEMAP",
    "BLOOMFILTER",
    "RTREE",
]
_SCALAR_INDEX_TYPES = get_args(_ScalarIndexType)
_SCALAR_SEGMENT_INDEX_TYPES = frozenset(_SCALAR_INDEX_TYPES)


def _scalar_index_type_name(index_type: str | IndexConfig) -> str | None:
    if isinstance(index_type, str):
        return index_type.upper()
    if isinstance(index_type, IndexConfig):
        return index_type.index_type.upper()
    return None


def _handle_scalar_segment_index(
    dataset_uri: str,
    read_version: int,
    column: str,
    index_type: _ScalarIndexType | IndexConfig,
    name: str,
    replace: bool,
    train: bool,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    **kwargs: Any,
) -> _FragmentHandler:
    """Create a fragment handler closure for scalar segment index builds."""

    def func(fragment_ids: list[int]) -> dict[str, Any]:
        try:
            if not fragment_ids:
                raise ValueError("fragment_ids cannot be empty")

            for fragment_id in fragment_ids:
                if fragment_id < 0 or fragment_id > 0xFFFFFFFF:
                    raise ValueError(f"Invalid fragment_id: {fragment_id}")

            namespace_kwargs = get_namespace_kwargs(
                namespace_impl, namespace_properties, table_id
            )
            dataset = LanceDataset(
                dataset_uri,
                version=read_version,
                **_dataset_load_kwargs(storage_options, namespace_kwargs, block_size),
            )

            available_fragments = {f.fragment_id for f in dataset.get_fragments()}
            invalid_fragments = set(fragment_ids) - available_fragments
            if invalid_fragments:
                raise ValueError(f"Fragment IDs {invalid_fragments} do not exist")

            logger.info(
                "Building distributed scalar segment index for fragments %s using "
                "create_index_uncommitted",
                fragment_ids,
            )

            segment_index = dataset.create_index_uncommitted(
                column=column,
                index_type=index_type,
                name=name,
                replace=replace,
                train=train,
                storage_options=storage_options,
                fragment_ids=fragment_ids,
                **kwargs,
            )

            logger.info(
                "Fragment scalar segment index created successfully for fragments %s",
                fragment_ids,
            )

            return {
                "status": "success",
                "fragment_ids": fragment_ids,
                "segment_index": segment_index,
            }

        except Exception as exc:  # pragma: no cover - exercised via integration tests
            logger.error(
                "Fragment scalar segment index task failed for fragments %s: %s",
                fragment_ids,
                exc,
            )
            return {
                "status": "error",
                "fragment_ids": fragment_ids,
                "error": str(exc),
            }

    return func


def _handle_fragment_index(
    dataset_uri: str,
    read_version: int,
    column: str,
    index_type: _ScalarIndexType | IndexConfig,
    name: str,
    index_uuid: str,
    replace: bool,
    train: bool,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    **kwargs: Any,
) -> _FragmentHandler:
    """Create a fragment handler closure for scalar index builds.

    The returned callable can be used with :func:`Pool.map_async` to build
    indices for specific fragments.
    """

    def func(fragment_ids: list[int]) -> dict[str, Any]:
        try:
            if not fragment_ids:
                raise ValueError("fragment_ids cannot be empty")

            for fragment_id in fragment_ids:
                if fragment_id < 0 or fragment_id > 0xFFFFFFFF:
                    raise ValueError(f"Invalid fragment_id: {fragment_id}")

            namespace_kwargs = get_namespace_kwargs(
                namespace_impl, namespace_properties, table_id
            )

            # Load dataset
            dataset = LanceDataset(
                dataset_uri,
                version=read_version,
                **_dataset_load_kwargs(storage_options, namespace_kwargs, block_size),
            )

            available_fragments = {f.fragment_id for f in dataset.get_fragments()}
            invalid_fragments = set(fragment_ids) - available_fragments
            if invalid_fragments:
                raise ValueError(f"Fragment IDs {invalid_fragments} do not exist")

            logger.info(
                "Building distributed scalar index for fragments %s using create_scalar_index",
                fragment_ids,
            )

            dataset.create_scalar_index(
                column=column,
                index_type=index_type,
                name=name,
                replace=replace,
                train=train,
                index_uuid=index_uuid,
                fragment_ids=fragment_ids,
                **kwargs,
            )

            field_id = resolve_dataset_field_path(dataset, column).field_id

            logger.info(
                "Fragment scalar index created successfully for fragments %s",
                fragment_ids,
            )

            return {
                "status": "success",
                "fragment_ids": fragment_ids,
                "fields": [field_id],
                "uuid": index_uuid,
            }

        except Exception as exc:  # pragma: no cover - exercised via integration tests
            logger.error(
                "Fragment scalar index task failed for fragments %s: %s",
                fragment_ids,
                exc,
            )
            return {
                "status": "error",
                "fragment_ids": fragment_ids,
                "error": str(exc),
            }

    return func


def merge_index_metadata_compat(
    dataset: LanceDataset,
    index_id: str,
    index_type: str,
    **kwargs: Any,
) -> Any:
    """Call ``merge_index_metadata`` with backwards compatible signature."""
    try:
        return dataset.merge_index_metadata(
            index_id, index_type, batch_readhead=kwargs.get("batch_readhead")
        )
    except TypeError:
        return dataset.merge_index_metadata(index_id)  # type: ignore[call-arg]


def create_scalar_index(
    uri: Optional[str | lance.LanceDataset] = None,
    *,
    column: str,
    index_type: _ScalarIndexType | IndexConfig,
    table_id: Optional[list[str]] = None,
    name: Optional[str] = None,
    replace: bool = True,
    train: bool = True,
    fragment_ids: Optional[list[int]] = None,
    index_uuid: Optional[str] = None,
    num_workers: int = 4,
    num_segments: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    **kwargs: Any,
) -> lance.LanceDataset:
    """Build scalar indices with Ray in a distributed workflow.

    Args:
        uri: Lance dataset or URI to build index on. Either uri OR
            (namespace_impl + table_id) must be provided. When passed a
            ``LanceDataset``, its dataset URI is retained so distributed
            workers and the final commit stay on the same Lance branch.
        column: Column name to index.
        index_type: Type of index to build ("BTREE", "BITMAP", "LABEL_LIST",
            "INVERTED", "FTS", "NGRAM", "ZONEMAP", "BLOOMFILTER", "RTREE")
            or IndexConfig object.
        table_id: The table identifier as a list of strings. Must be provided
            together with namespace_impl.
        name: Name of the index (generated if None).
        replace: Whether to replace existing index with the same name (default: True).
        train: Whether to train the index (default: True).
        fragment_ids: Optional list of fragment IDs to build index on.
        index_uuid: Optional fragment UUID for distributed indexing.
        num_workers: Maximum number of Ray Pool workers to use (keyword-only).
        num_segments: Number of fragment batches / index segments to create
            (keyword-only). Defaults to num_workers for backwards compatibility.
        storage_options: Storage options for the dataset (keyword-only).
        block_size: Block size in bytes to use when loading the dataset (keyword-only).
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with table_id for resolving the dataset location and
            credentials vending in distributed workers.
        namespace_properties: Properties for connecting to the namespace.
            Used together with namespace_impl and table_id.
        ray_remote_args: Options for Ray tasks (e.g., num_cpus, resources) (keyword-only).
        **kwargs: Additional arguments to pass to create_scalar_index.

    Returns:
        Updated Lance dataset with the index created.

    Raises:
        ValueError: If input parameters are invalid.
        TypeError: If the column type is incompatible with the index type.
        RuntimeError: If index building fails or pylance version is incompatible.
    """
    # Check pylance version compatibility
    try:
        lance_version = version.parse(lance.__version__)
        min_required_version = version.parse("0.36.0")

        if lance_version < min_required_version:
            raise RuntimeError(
                "Distributed indexing requires pylance >= 0.36.0, but found "
                f"{lance.__version__}. The distribute-related interfaces are "
                "not available in older versions. Please upgrade pylance by "
                "running: pip install --upgrade pylance"
            )

        logger.info("Pylance version check passed: %s >= 0.36.0", lance.__version__)

    except AttributeError as err:  # pragma: no cover - defensive
        raise RuntimeError(
            "Cannot determine pylance version. Distributed indexing requires "
            "pylance >= 0.36.0. Please upgrade pylance by running: "
            "pip install --upgrade pylance"
        ) from err

    index_id = str(uuid.uuid4())
    logger.info("Starting distributed scalar index build with ID: %s", index_id)

    # Match the vector index entrypoint: URI / namespace mode is selected by
    # the input value; every other value is treated as a dataset object.
    if isinstance(uri, str | type(None)):
        validate_uri_or_namespace(uri, namespace_impl, table_id)

    if not column:
        raise ValueError("Column name cannot be empty")

    requested_num_segments = _resolve_num_segments(num_workers, num_segments)

    if block_size is not None and block_size <= 0:
        raise ValueError(f"block_size must be positive, got {block_size}")

    if isinstance(index_type, str):
        if index_type not in _SCALAR_INDEX_TYPES:
            raise ValueError(
                "Index type must be one of "
                f"{list(_SCALAR_INDEX_TYPES)}, not '{index_type}'"
            )

        if index_type not in _SCALAR_SEGMENT_INDEX_TYPES:
            raise ValueError(
                "Distributed indexing currently supports "
                f"{sorted(_SCALAR_SEGMENT_INDEX_TYPES)} index types, "
                f"not '{index_type}'"
            )
    elif not isinstance(index_type, IndexConfig):
        raise ValueError(
            "index_type must be a string literal or IndexConfig object, got "
            f"{type(index_type)}"
        )

    # Note: Ray initialization is now handled by the Pool, following the pattern from io.py
    # This removes the need for explicit ray.init() calls

    if isinstance(uri, str | type(None)):
        # Resolve URI and get storage options from namespace if provided.
        dataset_uri, merged_storage_options = resolve_namespace_table(
            uri, storage_options, namespace_impl, namespace_properties, table_id
        )
        namespace_kwargs = get_namespace_kwargs(
            namespace_impl, namespace_properties, table_id
        )
        dataset = LanceDataset(
            dataset_uri,
            **_dataset_load_kwargs(
                merged_storage_options, namespace_kwargs, block_size
            ),
        )
    else:
        dataset = with_resolved_uri(uri)
        dataset_uri = dataset.uri
        merged_storage_options = (
            storage_options or getattr(dataset, "_storage_options", None) or {}
        )
        namespace_kwargs = {}

    try:
        resolved_column = resolve_dataset_field_path(dataset, column)
    except KeyError as exc:
        available_columns = [field.name for field in dataset.schema]
        raise ValueError(
            f"Column '{column}' not found. Available: {available_columns}"
        ) from exc
    column = resolved_column.path
    field = resolved_column.field

    # Check column type according to index type
    value_type = field.type
    if pa.types.is_list(field.type) or pa.types.is_large_list(field.type):
        value_type = field.type.value_type

    if isinstance(index_type, str):
        match index_type:
            case "INVERTED" | "FTS" | "NGRAM":
                if not (
                    pa.types.is_string(value_type)
                    or pa.types.is_large_string(value_type)
                ):
                    raise TypeError(
                        f"Column {column} must be string type for {index_type} "
                        f"index, got {value_type}"
                    )
            case "BTREE" | "ZONEMAP":
                is_supported = (
                    pa.types.is_integer(value_type)
                    or pa.types.is_floating(value_type)
                    or (
                        pa.types.is_temporal(value_type)
                        and not pa.types.is_interval(value_type)
                    )
                    or pa.types.is_string(value_type)
                    or pa.types.is_large_string(value_type)
                )
                if not is_supported:
                    raise TypeError(
                        f"Column {column} must be numeric, temporal (except interval), "
                        f"or string type for {index_type} index, got {value_type}"
                    )
            case "LABEL_LIST":
                if not (
                    pa.types.is_list(field.type) or pa.types.is_large_list(field.type)
                ):
                    raise TypeError(
                        f"Column {column} must be list or large list type for "
                        f"LABEL_LIST index, got {field.type}"
                    )
            case _:
                # For other index types, skip strict validation to maintain compatibility
                pass

    use_segment_workflow = (
        _scalar_index_type_name(index_type) in _SCALAR_SEGMENT_INDEX_TYPES
    )

    if name is None:
        name = f"{column}_idx"

    if _index_exists(dataset, name):
        if not replace:
            raise ValueError(
                f"Index with name '{name}' already exists. Set replace=True "
                "to replace it."
            )
        if not use_segment_workflow:
            # Lance 4.0.0: fragment_ids + replace=True may hit an unimplemented path.
            # Keep the existing driver-side replacement behavior for the legacy workflow.
            dataset.drop_index(name)

    read_version = dataset.version
    fragments = dataset.get_fragments()
    if not fragments:
        raise ValueError("Dataset contains no fragments")

    if fragment_ids is not None:
        available_fragment_ids = {f.fragment_id for f in fragments}
        invalid_fragments = set(fragment_ids) - available_fragment_ids
        if invalid_fragments:
            raise ValueError(
                f"Fragment IDs {invalid_fragments} do not exist in dataset"
            )
        fragments = [f for f in fragments if f.fragment_id in fragment_ids]
        fragment_ids_to_use = fragment_ids
    else:
        fragment_ids_to_use = [fragment.fragment_id for fragment in fragments]

    if requested_num_segments > len(fragment_ids_to_use):
        requested_num_segments = len(fragment_ids_to_use)
        logger.info(
            "Adjusted num_segments to %d to match fragment count",
            requested_num_segments,
        )

    fragment_batches = _distribute_fragments_balanced(
        fragments, num_segments=requested_num_segments, logger=logger
    )
    pool_workers = min(num_workers, len(fragment_batches))
    if pool_workers < num_workers:
        logger.info(
            "Limiting Ray Pool workers to %d (requested %d) because there are "
            "only %d non-empty segment batches",
            pool_workers,
            num_workers,
            len(fragment_batches),
        )

    def create_fragment_handler() -> Any:
        if use_segment_workflow:
            return _handle_scalar_segment_index(
                dataset_uri=dataset_uri,
                read_version=read_version,
                column=column,
                index_type=index_type,
                name=name,
                replace=replace,
                train=train,
                storage_options=merged_storage_options,
                block_size=block_size,
                namespace_impl=namespace_impl,
                namespace_properties=namespace_properties,
                table_id=table_id,
                **kwargs,
            )

        return _handle_fragment_index(
            dataset_uri=dataset_uri,
            read_version=read_version,
            column=column,
            index_type=index_type,
            name=name,
            index_uuid=index_id,
            replace=False,
            train=train,
            storage_options=merged_storage_options,
            block_size=block_size,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
            table_id=table_id,
            **kwargs,
        )

    logger.info(
        "Phase 1: Distributing scalar index build across %d segment batches "
        "using up to %d workers for %d fragments",
        len(fragment_batches),
        pool_workers,
        len(fragment_ids_to_use),
    )

    results = _map_async_with_pool(
        create_fragment_handler=create_fragment_handler,
        fragment_batches=fragment_batches,
        num_workers=pool_workers,
        ray_remote_args=ray_remote_args,
        error_prefix="Failed to complete distributed index building",
    )

    failed_results = [r for r in results if r["status"] == "error"]
    if failed_results:
        error_messages = [r["error"] for r in failed_results]
        raise RuntimeError(f"Index building failed: {'; '.join(error_messages)}")

    dataset = LanceDataset(
        dataset_uri,
        version=read_version,
        **_dataset_load_kwargs(merged_storage_options, namespace_kwargs, block_size),
    )

    successful_results = [r for r in results if r["status"] == "success"]
    if not successful_results:
        raise RuntimeError("No successful index creation results found")

    if use_segment_workflow:
        logger.info(
            "Phase 2: Committing scalar distributed index segments for index '%s'",
            name,
        )

        updated_dataset = dataset.commit_existing_index_segments(
            index_name=name,
            column=column,
            segments=[r["segment_index"] for r in successful_results],
        )

        logger.info(
            "Successfully created distributed scalar segment index '%s'",
            name,
        )
        logger.info(
            "Fragments: %d, Segments: %d, Workers: %d",
            len(fragment_ids_to_use),
            len(fragment_batches),
            pool_workers,
        )
        return updated_dataset

    logger.info("Phase 2: Merging index metadata for index ID: %s", index_id)
    # Convert IndexConfig to string for merge_index_metadata which expects a string
    # (lance's create_scalar_index converts IndexConfig to "scalar" internally)
    index_type_str = "scalar" if isinstance(index_type, IndexConfig) else index_type
    merge_index_metadata_compat(dataset, index_id, index_type=index_type_str, **kwargs)

    logger.info("Phase 3: Creating and committing scalar index '%s'", name)

    fields = successful_results[0]["fields"]

    index = Index(
        uuid=index_id,
        name=name,
        fields=fields,
        dataset_version=dataset.version,
        fragment_ids=Bitmap(fragment_ids_to_use),
        index_version=0,
    )

    create_index_op = lance.LanceOperation.CreateIndex(
        new_indices=[index],
        removed_indices=[],
    )

    updated_dataset = lance.LanceDataset.commit(
        dataset_uri,
        create_index_op,
        read_version=dataset.version,
        storage_options=merged_storage_options,
        **namespace_kwargs,
    )

    logger.info(
        "Successfully created distributed scalar index '%s' with three-phase workflow",
        name,
    )
    logger.info(
        "Index ID: %s, Fragments: %d, Segments: %d, Workers: %d",
        index_id,
        len(fragment_ids_to_use),
        len(fragment_batches),
        pool_workers,
    )
    return updated_dataset


# ---------------------------------------------------------------------------
# Distributed vector index support (IVF_* and IVF_HNSW_* families)
# ---------------------------------------------------------------------------

# Vector index types supported by the distributed merge pipeline.
_VECTOR_INDEX_TYPES = {
    "IVF_FLAT",
    "IVF_PQ",
    "IVF_RQ",
    "IVF_SQ",
    "IVF_HNSW_FLAT",
    "IVF_HNSW_PQ",
    "IVF_HNSW_SQ",
}


def _vector_dimension(field: pa.Field[Any]) -> int:
    if pa.types.is_fixed_size_list(field.type):
        return int(field.type.list_size)
    if isinstance(field.type, pa.FixedShapeTensorType) and len(field.type.shape) == 1:
        return field.type.shape[0]
    raise TypeError(
        f"Vector column must be FixedSizeListArray or 1-dimensional "
        f"FixedShapeTensorArray, got {field.type}"
    )


def _validate_vector_value_type(field: pa.Field[Any]) -> None:
    value_type = field.type.value_type
    if not (
        pa.types.is_floating(value_type) or pa.types.is_unsigned_integer(value_type)
    ):
        raise TypeError(
            "Vector column must have floating or unsigned integer value type, "
            f"got {value_type}"
        )


def _schema_names(schema: pa.Schema) -> list[str]:
    names = getattr(schema, "names", None)
    if names is not None:
        return list(names)
    return [field.name for field in schema]


class _NestedVectorIndicesBuilder:
    def __init__(self, dataset: LanceDataset, column: str, field: pa.Field[Any]):
        self.dataset = dataset
        self.column = column
        self.dimension = _vector_dimension(field)
        _validate_vector_value_type(field)

    def train_ivf(
        self,
        num_partitions: Optional[int] = None,
        *,
        distance_type: str = "l2",
        sample_rate: int = 256,
        max_iters: int = 50,
        fragment_ids: Optional[list[int]] = None,
        **kwargs: Any,
    ) -> Any:
        if kwargs.get("accelerator") is not None:
            raise NotImplementedError(
                "Nested vector IVF training does not support accelerator training"
            )

        from lance.indices.ivf import IvfModel
        from lance.lance import indices

        num_rows = _count_rows_for_fragments(self.dataset, fragment_ids)
        partition_count = _determine_num_partitions(num_partitions, num_rows)
        _verify_ivf_sample_rate(sample_rate, partition_count, num_rows)
        distance_type = _normalize_distance_type(distance_type)
        _verify_num_partitions(partition_count)

        centroids = indices.train_ivf_model(
            self.dataset._ds,
            self.column,
            self.dimension,
            partition_count,
            distance_type,
            sample_rate,
            max_iters,
            fragment_ids,
        )
        return IvfModel(centroids, distance_type)

    def train_pq(
        self,
        ivf_model: Any,
        num_subvectors: Optional[int] = None,
        *,
        sample_rate: int = 256,
        max_iters: int = 50,
        num_bits: int = 8,
        fragment_ids: Optional[list[int]] = None,
    ) -> Any:
        from lance.indices.pq import PqModel
        from lance.lance import indices

        num_rows = _count_rows_for_fragments(self.dataset, fragment_ids)
        num_subvectors = _normalize_pq_params(num_subvectors, self.dimension)
        _verify_pq_sample_rate(num_rows, sample_rate, num_bits)
        codebook = indices.train_pq_model(
            self.dataset._ds,
            self.column,
            self.dimension,
            num_subvectors,
            ivf_model.distance_type,
            sample_rate,
            max_iters,
            ivf_model.centroids,
            fragment_ids,
            num_bits=num_bits,
        )
        return PqModel(
            num_subvectors,
            codebook,
            num_bits=num_bits,
        )


def _count_rows_for_fragments(
    dataset: LanceDataset,
    fragment_ids: Optional[list[int]],
) -> int:
    if fragment_ids is None:
        return dataset.count_rows()

    row_count = 0
    for fragment_id in fragment_ids:
        fragment = dataset.get_fragment(fragment_id)
        if fragment is None:
            raise ValueError(f"Fragment id does not exist: {fragment_id}")
        row_count += fragment.count_rows()
    return row_count


def _determine_num_partitions(num_partitions: Optional[int], num_rows: int) -> int:
    if num_partitions is None:
        return round(math.sqrt(num_rows))
    return num_partitions


def _verify_base_sample_rate(sample_rate: int) -> None:
    if not isinstance(sample_rate, int) or sample_rate < 2:
        raise ValueError(
            f"The sample_rate must be an int greater than 1, got {sample_rate}"
        )


def _verify_ivf_sample_rate(
    sample_rate: int,
    num_partitions: int,
    num_rows: int,
) -> None:
    _verify_base_sample_rate(sample_rate)
    if num_partitions * sample_rate > num_rows:
        raise ValueError(
            "There are not enough rows in the dataset to create IVF centroids with"
            f" {num_partitions} partitions and a sample rate of {sample_rate}."
            f" {sample_rate * num_partitions} rows needed and there are {num_rows}"
        )


def _verify_num_partitions(num_partitions: int) -> None:
    if not isinstance(num_partitions, int):
        raise TypeError(f"num_partitions must be int, got {type(num_partitions)}")


def _normalize_distance_type(distance_type: str) -> str:
    if not isinstance(distance_type, str) or distance_type.lower() not in [
        "l2",
        "cosine",
        "euclidean",
        "dot",
        "hamming",
    ]:
        raise ValueError(f"Distance type {distance_type} not supported.")
    return distance_type.lower()


def _normalize_pq_params(num_subvectors: Optional[int], dimension: int) -> int:
    if num_subvectors is None:
        if dimension % 16 == 0:
            return dimension // 16
        if dimension % 8 == 0:
            return dimension // 8
        raise ValueError(
            f"vector dimension {dimension} is not divisible by 16 or 8."
            " PQ performance will be poor.  Please specify num_subvectors manually."
        )
    if not isinstance(num_subvectors, int):
        raise ValueError("num_subvectors must be an int")
    if num_subvectors < 1:
        raise ValueError("num_subvectors must be greater than 0")
    if num_subvectors > dimension:
        raise ValueError(
            "num_subvectors must be less than or equal to the dimension of the vectors"
        )
    if dimension % num_subvectors != 0:
        raise ValueError(
            f"dimension ({dimension}) must be divisible by num_subvectors "
            f"({num_subvectors}) without remainder"
        )
    return num_subvectors


def _verify_pq_sample_rate(num_rows: int, sample_rate: int, num_bits: int = 8) -> None:
    _verify_base_sample_rate(sample_rate)
    required_rows = (2**num_bits) * sample_rate
    if required_rows > num_rows:
        raise ValueError(
            "There are not enough rows in the dataset to create PQ codebook with "
            f"a sample rate of {sample_rate} and num_bits of {num_bits}. "
            f"{required_rows} rows needed and there are {num_rows}"
        )


def _indices_builder_for_field_path(
    dataset: LanceDataset,
    column: str,
    field: pa.Field[Any],
) -> IndicesBuilder | _NestedVectorIndicesBuilder:
    if column in _schema_names(dataset.schema):
        return IndicesBuilder(dataset, column)

    return _NestedVectorIndicesBuilder(dataset, column, field)


def _train_pq_for_field_path(
    builder: IndicesBuilder | _NestedVectorIndicesBuilder,
    ivf_model: Any,
    *,
    num_subvectors: Optional[int],
    sample_rate: int,
    num_bits: int,
    max_iters: Optional[int],
) -> Any:
    train_kwargs: dict[str, Any] = {
        "num_subvectors": num_subvectors,
        "sample_rate": sample_rate,
        "num_bits": num_bits,
    }
    if max_iters is not None:
        train_kwargs["max_iters"] = max_iters
    return builder.train_pq(ivf_model, **train_kwargs)


def _normalize_index_type(index_type: Any) -> str:
    """Normalize index type to upper-case string and validate support.

    Parameters
    ----------
    index_type : str or enum-like
        Vector index type. Must be one of the precise distributed vector
        types supported by Lance.
    """

    if hasattr(index_type, "value") and isinstance(index_type.value, str):
        index_type_name = index_type.value.upper()
    elif isinstance(index_type, str):
        index_type_name = index_type.upper()
    else:
        raise TypeError(
            "index_type must be a string or an enum-like object with a string 'value' "
            f"attribute, got {type(index_type)}"
        )

    if index_type_name not in _VECTOR_INDEX_TYPES:
        raise ValueError(
            "Distributed vector indexing only supports the following index types: "
            f"{sorted(_VECTOR_INDEX_TYPES)}, not '{index_type_name}'"
        )

    return index_type_name


def _check_pylance_version() -> None:
    """Ensure pylance (lance) provides distributed vector APIs."""

    try:
        lance_version = version.parse(lance.__version__)
        min_required_version = version.parse("0.36.0")

        if lance_version < min_required_version:
            raise RuntimeError(
                "Distributed vector indexing requires pylance >= 0.36.0, but found "
                f"{lance.__version__}. The distributed vector interfaces are not "
                "available in older versions. Please upgrade pylance by running: "
                "pip install --upgrade pylance"
            )

        logger.info("Pylance version check passed: %s >= 0.36.0", lance.__version__)

    except AttributeError as err:  # pragma: no cover - defensive
        raise RuntimeError(
            "Cannot determine pylance version. Distributed vector indexing requires "
            "pylance >= 0.36.0. Please upgrade pylance by running: "
            "pip install --upgrade pylance"
        ) from err


def _validate_metric(metric: str) -> str:
    """Normalize and validate the distance metric string."""

    if not isinstance(metric, str):
        raise TypeError(f"Metric must be a string, got {type(metric)}")

    metric_lower = metric.lower()
    valid_metrics = {"l2", "cosine", "euclidean", "dot", "hamming"}
    if metric_lower not in valid_metrics:
        raise ValueError(
            f"Metric {metric} not supported. Valid: {sorted(valid_metrics)}"
        )
    return metric_lower


def _pin_lance_cpu_threads() -> None:
    """Size Lance's compute thread pool to this worker's Ray CPU allocation.

    Lance sizes its pools from the host core count, so two 8-CPU workers on a
    16-core node would each start 16 compute threads and oversubscribe the
    node. Must run before the process makes its first Lance call; an explicit
    ``LANCE_CPU_THREADS`` is left untouched.
    """
    if "LANCE_CPU_THREADS" in os.environ:
        return
    try:
        cpus = ray.get_runtime_context().get_assigned_resources().get("CPU", 0)
    except Exception:  # not running inside a Ray worker
        return
    if cpus >= 1:
        os.environ["LANCE_CPU_THREADS"] = str(int(cpus))


def _handle_vector_fragment_index(
    dataset_uri: str,
    read_version: int,
    column: str,
    index_type: str,
    name: str,
    index_uuid: str,
    replace: bool,
    metric: str,
    num_partitions: Optional[int],
    num_sub_vectors: Optional[int],
    ivf_centroids: _VectorIndexArtifactRef,
    pq_codebook: _VectorIndexArtifactRef,
    sample_rate: int = 256,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    **kwargs: Any,
) -> _FragmentHandler:
    """Create a fragment handler closure for vector index builds."""

    def func(fragment_ids: list[int]) -> dict[str, Any]:
        try:
            _pin_lance_cpu_threads()
            if not fragment_ids:
                raise ValueError("fragment_ids cannot be empty")

            for fragment_id in fragment_ids:
                if fragment_id < 0 or fragment_id > 0xFFFFFFFF:
                    raise ValueError(f"Invalid fragment_id: {fragment_id}")

            namespace_kwargs = get_namespace_kwargs(
                namespace_impl, namespace_properties, table_id
            )
            dataset = LanceDataset(
                dataset_uri,
                version=read_version,
                **_dataset_load_kwargs(storage_options, namespace_kwargs, block_size),
            )
            available_fragments = {f.fragment_id for f in dataset.get_fragments()}
            invalid_fragments = set(fragment_ids) - available_fragments
            if invalid_fragments:
                raise ValueError(f"Fragment IDs {invalid_fragments} do not exist")

            logger.info(
                "Building distributed vector index for fragments %s using "
                "LanceDataset.create_index",
                fragment_ids,
            )

            resolved_ivf_centroids = _ray_get_index_artifact(ivf_centroids)
            resolved_pq_codebook = _ray_get_index_artifact(pq_codebook)

            segment_index = dataset.create_index_uncommitted(
                column=column,
                index_type=index_type,
                name=name,
                metric=metric,
                replace=replace,
                num_partitions=num_partitions,
                # pylance accepts a numpy array or a fixed-size-list/tensor
                # array here; lance-ray also allows the ``pa.Array`` base type,
                # which centroid/codebook arrays always satisfy at runtime.
                ivf_centroids=resolved_ivf_centroids,  # type: ignore[arg-type]
                pq_codebook=resolved_pq_codebook,  # type: ignore[arg-type]
                num_sub_vectors=num_sub_vectors,
                sample_rate=sample_rate,
                storage_options=storage_options,
                train=True,
                fragment_ids=fragment_ids,
                **kwargs,
            )

            logger.info(
                "Fragment vector index created successfully for fragments %s",
                fragment_ids,
            )

            return {
                "status": "success",
                "fragment_ids": fragment_ids,
                "segment_index": segment_index,
                "uuid": getattr(segment_index, "uuid", index_uuid),
            }

        except Exception as exc:  # pragma: no cover - exercised via integration tests
            logger.error(
                "Fragment vector index task failed for fragments %s: %s",
                fragment_ids,
                exc,
            )
            return {
                "status": "error",
                "fragment_ids": fragment_ids,
                "error": str(exc),
            }

    return func


def _train_vector_index_models(
    dataset: LanceDataset,
    *,
    column: str,
    index_type_name: str,
    metric: str,
    num_partitions: Optional[int],
    num_sub_vectors: Optional[int],
    sample_rate: int,
    accelerator: Optional[Any],
    build_kwargs: dict[str, Any],
) -> dict[str, Any]:
    """Phase 1: train the IVF/PQ/RaBitQ artifacts shared by every segment.

    ``build_kwargs`` are the extra :func:`create_index` keywords
    (``max_iters``, ``num_bits``, ``rabitq_model``). Runs on the driver, or as
    a Ray task when :func:`create_index` is given ``training_ray_remote_args``:
    a ``LanceDataset`` pickles with its version and manifest, so the task sees
    exactly the data the build was planned on.
    """
    max_iters = build_kwargs.get("max_iters")
    num_bits = build_kwargs.get("num_bits")
    rabitq_model = build_kwargs.get("rabitq_model")
    field = resolve_arrow_field_path(dataset.schema, column).field
    builder = _indices_builder_for_field_path(dataset, column, field)
    dimension = builder.dimension

    logger.info(
        "Phase 1: Training IVF (index_type=%s, metric=%s, "
        "requested_num_partitions=%s, num_rows=%d, dimension=%d, "
        "sample_rate=%d, accelerator=%s)",
        index_type_name,
        metric,
        num_partitions,
        dataset.count_rows(),
        dimension,
        sample_rate,
        accelerator,
    )
    ivf_train_kwargs: dict[str, Any] = {
        "num_partitions": num_partitions,
        "distance_type": metric,
        "sample_rate": sample_rate,
    }
    if max_iters is not None:
        ivf_train_kwargs["max_iters"] = max_iters
    if accelerator is not None:
        ivf_train_kwargs["accelerator"] = accelerator
    ivf_model = builder.train_ivf(**ivf_train_kwargs)
    num_partitions = ivf_model.num_partitions
    logger.info("IVF training completed: num_partitions=%d", num_partitions)

    pq_codebook = None
    if index_type_name in {"IVF_PQ", "IVF_HNSW_PQ"}:
        pq_num_bits = 8 if num_bits is None else num_bits
        logger.info(
            "Training PQ codebook: requested_num_sub_vectors=%s, "
            "num_bits=%d, sample_rate=%d",
            num_sub_vectors,
            pq_num_bits,
            sample_rate,
        )
        pq_model = _train_pq_for_field_path(
            builder,
            ivf_model,
            num_subvectors=num_sub_vectors,
            sample_rate=sample_rate,
            num_bits=pq_num_bits,
            max_iters=max_iters,
        )
        pq_codebook = pq_model.codebook
        num_sub_vectors = pq_model.num_subvectors
        logger.info("PQ training completed: num_sub_vectors=%d", num_sub_vectors)

    if index_type_name == "IVF_RQ" and rabitq_model is None:
        rq_num_bits = 1 if num_bits is None else num_bits
        logger.info(
            "Building shared RaBitQ model: dimension=%d, num_bits=%s",
            dimension,
            rq_num_bits,
        )
        rabitq_model = _build_rabitq_model(dimension=dimension, num_bits=rq_num_bits)

    return {
        "ivf_centroids": ivf_model.centroids,
        "pq_codebook": pq_codebook,
        "num_partitions": num_partitions,
        "num_sub_vectors": num_sub_vectors,
        "rabitq_model": rabitq_model,
    }


def create_index(
    uri: Optional[str | lance.LanceDataset] = None,
    column: str = "",
    index_type: str | Any = "",
    name: Optional[str] = None,
    *,
    replace: bool = True,
    num_workers: int = 4,
    num_segments: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    max_task_retries: int = 0,
    training_ray_remote_args: Optional[dict[str, Any]] = None,
    accelerator: Optional[Any] = None,
    metric: str = "l2",
    num_partitions: Optional[int] = None,
    num_sub_vectors: Optional[int] = None,
    sample_rate: int = 256,
    ivf_centroids: _VectorIndexArtifact = None,
    pq_codebook: _VectorIndexArtifact = None,
    rabitq_model: Optional[str] = None,
    **kwargs: Any,
) -> lance.LanceDataset:
    """Build distributed vector indices with Ray.

    This function mirrors :func:`create_scalar_index` but targets the precise
    vector index families supported by Lance's distributed merge pipeline.

    Args:
        uri: Lance dataset or URI to build index on
        column: Column name to index
        index_type: Type of index to build (e.g., "IVF_PQ", "IVF_RQ",
            "IVF_HNSW_PQ")
        name: Name of the index (generated if None)
        replace: Whether to replace existing index with the same name (default: True)
        num_workers: Maximum number of Ray Pool workers to use (keyword-only)
        num_segments: Number of fragment batches / index segments to create
            (keyword-only). Defaults to num_workers for backwards compatibility.
        storage_options: Storage options for the dataset (keyword-only)
        block_size: Block size in bytes to use when loading the dataset (keyword-only)
        ray_remote_args: Options for Ray tasks (keyword-only)
        max_task_retries: How many times a failed fragment batch is
            resubmitted to another worker before the build fails. Batches are
            retried as soon as they fail, so a transient object-store error
            costs one batch rather than a build (default: 0)
        training_ray_remote_args: When set, Phase 1 (IVF/PQ training and the
            RaBitQ model) runs as a Ray task with these options instead of on
            the driver, e.g. ``{"num_cpus": 16, "memory": 64 * 2**30}`` to
            keep a resource-poor head node out of k-means, or
            ``{"num_gpus": 1}`` together with ``accelerator="cuda"`` to train
            on a GPU node. The task receives the dataset pinned to the
            version the build was planned on (optional)
        accelerator: Accelerator for Phase 1 IVF centroid training, e.g.
            ``"cuda"`` or ``"mps"`` (optional). It is not forwarded to the
            fragment workers, whose builds always run on CPU.
        metric: Distance metric to use (default: "l2")
        num_partitions: Number of IVF partitions (optional)
        num_sub_vectors: Number of PQ sub-vectors (optional)
        num_bits: Number of bits used to encode each PQ centroid (default: 8)
        sample_rate: Number of rows sampled per IVF partition and PQ centroid (default: 256)
        ivf_centroids: Pre-computed IVF centroids (optional)
        pq_codebook: Pre-computed PQ codebook (optional)
        rabitq_model: Pre-built RaBitQ model for IVF_RQ. If omitted, Lance-Ray
            builds one shared model on the driver and sends it to every worker.
            The model dimension is the vector column width and must be divisible
            by 8. The ``num_bits`` keyword controls RaBitQ bits per vector
            dimension and defaults to 1.
        **kwargs: Additional arguments to pass to the fragment index build entrypoint.

    Returns:
        Updated Lance dataset with the index created
    """

    _check_pylance_version()

    if not column:
        raise ValueError("Column name cannot be empty")

    requested_num_segments = _resolve_num_segments(num_workers, num_segments)

    if sample_rate <= 0:
        raise ValueError(f"sample_rate must be positive, got {sample_rate}")

    if max_task_retries < 0:
        raise ValueError(
            f"max_task_retries must be non-negative, got {max_task_retries}"
        )

    if block_size is not None and block_size <= 0:
        raise ValueError(f"block_size must be positive, got {block_size}")

    index_type_name = _normalize_index_type(index_type)
    metric_lower = _validate_metric(metric)

    index_id = str(uuid.uuid4())
    logger.info("Starting distributed vector index build with ID: %s", index_id)

    merged_storage_options: dict[str, Any] = {}
    if storage_options:
        merged_storage_options.update(storage_options)

    if isinstance(uri, str | type(None)):
        # URI or namespace mode
        validate_uri_or_namespace(uri, namespace_impl, table_id)

        # Resolve URI and storage options from namespace if provided
        uri, merged_storage_options = resolve_namespace_table(
            uri, storage_options, namespace_impl, namespace_properties, table_id
        )
        dataset_uri = uri
        namespace_kwargs = get_namespace_kwargs(
            namespace_impl, namespace_properties, table_id
        )
        dataset_obj = LanceDataset(
            dataset_uri,
            **_dataset_load_kwargs(
                merged_storage_options, namespace_kwargs, block_size
            ),
        )
    else:
        # LanceDataset object passed directly
        dataset_obj = with_resolved_uri(uri)
        dataset_uri = dataset_obj.uri
        if not merged_storage_options:
            merged_storage_options = (
                getattr(dataset_obj, "_storage_options", None) or {}
            )
        namespace_kwargs = {}

    try:
        resolved_column = resolve_arrow_field_path(dataset_obj.schema, column)
    except KeyError as exc:
        available_columns = [field.name for field in dataset_obj.schema]
        raise ValueError(
            f"Column '{column}' not found. Available: {available_columns}"
        ) from exc
    column = resolved_column.path

    if name is None:
        name = f"{column}_idx"

    if not replace and _index_exists(dataset_obj, name):
        raise ValueError(
            f"Index with name '{name}' already exists. Set replace=True to replace it."
        )

    read_version = dataset_obj.version
    fragments = dataset_obj.get_fragments()
    if not fragments:
        raise ValueError("Dataset contains no fragments")

    fragment_ids_to_use = [fragment.fragment_id for fragment in fragments]

    if requested_num_segments > len(fragment_ids_to_use):
        requested_num_segments = len(fragment_ids_to_use)
        logger.info(
            "Adjusted num_segments to %d to match fragment count",
            requested_num_segments,
        )

    index_build_kwargs = dict(kwargs)
    if rabitq_model is not None:
        index_build_kwargs["rabitq_model"] = rabitq_model

    # Always perform global IVF training up front so that all shards share the
    # same centroids and number of partitions. The Ray entrypoint owns the
    # lifecycle of these artifacts and distributes them to workers.
    training_kwargs: dict[str, Any] = {
        "column": column,
        "index_type_name": index_type_name,
        "metric": metric_lower,
        "num_partitions": num_partitions,
        "num_sub_vectors": num_sub_vectors,
        "sample_rate": sample_rate,
        "accelerator": accelerator,
        "build_kwargs": index_build_kwargs,
    }
    if training_ray_remote_args is None:
        phase1 = _train_vector_index_models(dataset_obj, **training_kwargs)
    else:
        logger.info(
            "Phase 1: Training on a Ray worker with options %s",
            training_ray_remote_args,
        )
        train_fn: Any = _train_vector_index_models
        train_task = ray.remote(train_fn).options(**training_ray_remote_args)
        phase1 = ray.get(train_task.remote(dataset_obj, **training_kwargs))

    ivf_centroids_artifact = phase1["ivf_centroids"]
    pq_codebook_artifact = phase1["pq_codebook"]
    num_partitions = phase1["num_partitions"]
    num_sub_vectors = phase1["num_sub_vectors"]
    if phase1["rabitq_model"] is not None:
        index_build_kwargs["rabitq_model"] = phase1["rabitq_model"]

    fragment_batches = _distribute_fragments_balanced(
        fragments, num_segments=requested_num_segments, logger=logger
    )
    pool_workers = min(num_workers, len(fragment_batches))
    if pool_workers < num_workers:
        logger.info(
            "Limiting Ray Pool workers to %d (requested %d) because there are "
            "only %d non-empty segment batches",
            pool_workers,
            num_workers,
            len(fragment_batches),
        )

    logger.info(
        "Phase 2: Distributing vector index build across %d segment batches "
        "using up to %d workers for %d fragments",
        len(fragment_batches),
        pool_workers,
        len(fragment_ids_to_use),
    )

    def create_fragment_handler() -> Any:
        shared_ivf_centroids, shared_pq_codebook = (
            _put_vector_index_artifacts_in_object_store(
                ivf_centroids_artifact,
                pq_codebook_artifact,
            )
        )
        return _handle_vector_fragment_index(
            dataset_uri=dataset_uri,
            read_version=read_version,
            column=column,
            index_type=index_type_name,
            name=name,
            index_uuid=index_id,
            replace=replace,
            metric=metric_lower,
            num_partitions=num_partitions,
            num_sub_vectors=num_sub_vectors,
            sample_rate=sample_rate,
            ivf_centroids=shared_ivf_centroids,
            pq_codebook=shared_pq_codebook,
            storage_options=merged_storage_options,
            block_size=block_size,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
            table_id=table_id,
            **index_build_kwargs,
        )

    results = _map_async_with_pool(
        create_fragment_handler=create_fragment_handler,
        fragment_batches=fragment_batches,
        num_workers=pool_workers,
        ray_remote_args=ray_remote_args,
        error_prefix="Failed to complete distributed vector index building",
        max_task_retries=max_task_retries,
    )

    failed_results = [r for r in results if r.get("status") == "error"]
    if failed_results:
        error_messages = [r["error"] for r in failed_results if "error" in r]
        raise RuntimeError("Vector index building failed: " + "; ".join(error_messages))

    dataset_obj = LanceDataset(
        dataset_uri,
        version=read_version,
        **_dataset_load_kwargs(merged_storage_options, namespace_kwargs, block_size),
    )

    logger.info(
        "Phase 3: Building and committing index segments for vector index '%s'",
        name,
    )

    successful_results = [r for r in results if r.get("status") == "success"]
    if not successful_results:
        raise RuntimeError("No successful vector index creation results found")

    updated_dataset = dataset_obj.commit_existing_index_segments(
        index_name=name,
        column=column,
        segments=[r["segment_index"] for r in successful_results],
    )

    logger.info(
        "Successfully created distributed vector index '%s'",
        name,
    )
    logger.info(
        "Index ID: %s, Fragments: %d, Segments: %d, Workers: %d",
        index_id,
        len(fragment_ids_to_use),
        len(fragment_batches),
        pool_workers,
    )

    return updated_dataset


class _DefaultMergeCount(int):
    """Distinguish the default of 1 from a caller explicitly selecting one segment."""


_DEFAULT_MERGE_COUNT = _DefaultMergeCount(1)


def _worker_uri(uri: str) -> str:
    """Resolve local paths on the driver using Lance's tilde semantics."""
    path = os.fspath(uri)
    if os.name == "nt" and (
        (len(path) >= 2 and path[0].isalpha() and path[1] == ":")
        or path.startswith(("\\\\", "//"))
    ):
        return os.path.abspath(path)
    if urlsplit(path).scheme:
        return path
    if path == "~" or path.startswith(("~/", f"~{os.sep}")):
        path = os.path.expanduser(path)
    return os.path.abspath(path)


def _open_optimize_dataset(
    location: str,
    version: int | None,
    storage_options: dict[str, str] | None,
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
    managed_versioning: bool,
) -> LanceDataset:
    """Open the planned dataset with a process-local namespace client."""
    return LanceDataset(
        location,
        version=version,
        storage_options=storage_options,
        namespace_client_managed_versioning=managed_versioning,
        **get_namespace_kwargs(
            namespace_impl,
            namespace_properties,
            table_id,
        ),
    )


def _vendor_optimization_worker_storage_options(
    namespace_impl: Optional[str],
    namespace_properties: Optional[dict[str, str]],
    table_id: Optional[list[str]],
) -> dict[str, str] | None:
    """Request fresh storage credentials inside the worker process."""
    if table_id is None:
        return None
    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None:
        return None

    from lance_namespace import DescribeTableRequest

    response = namespace.describe_table(
        DescribeTableRequest(id=table_id, vend_credentials=True)
    )
    return dict(response.storage_options) if response.storage_options else None


def _merge_optimization_worker_storage_options(
    static_options: dict[str, str] | None,
    vended_options: dict[str, str] | None,
) -> dict[str, str] | None:
    """Layer fresh worker credentials over caller-provided storage options."""
    merged = {
        **(static_options or {}),
        **(vended_options or {}),
    }
    return merged if merged else None


def optimize_indices(
    uri: Optional[str] = None,
    *,
    table_id: Optional[list[str]] = None,
    indices: Optional[list[str]] = None,
    num_indices_to_merge: int | None = _DEFAULT_MERGE_COUNT,
    retrain: bool = False,
    num_workers: Optional[int] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    max_rows_per_task: Optional[int] = None,
    max_rows_per_segment: Optional[int] = None,
    max_rows_to_consolidate: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    **kwargs: Any,
) -> lance.LanceDataset:
    """Optimize indices for newly added data (incremental index update).

    As new data arrives it is not added to existing indexes automatically.
    This function adds the new data to existing indexes, restoring search
    performance. It does not retrain the index by default; it only assigns
    the new data to existing partitions, so the update is quicker than
    retraining but may have less accuracy if the new data has different
    patterns.

    With Ray workers, Lance plans all selected indices at one snapshot. Workers
    build segments, then run each merge group, and the driver commits once.

    Args:
        uri: The URI of the Lance dataset. Either this or the namespace
            parameters must be provided.
        table_id: The table identifier as a list of strings.
        indices: Existing index names to optimize together, including scalar
            and vector indices. If omitted, Lance selects all eligible indices.
        num_indices_to_merge: Number of existing segments to consider for
            merging. Defaults to 1 for ordinary updates. Set to 0 to append a
            vector delta. Omit when using ``max_rows_to_consolidate``.
        retrain: Retrain the index from current data (default False).
        num_workers: Maximum size for a new Ray Pool. If omitted, use Lance's
            in-process optimizer.
        ray_remote_args: Ray options for a newly created Pool, such as
            ``{"num_cpus": 1}``. Requires ``num_workers``.
        max_rows_per_task: Target rows per build task, in whole fragments.
        max_rows_per_segment: Target rows per output segment.
        max_rows_to_consolidate: Row budget for merging existing vector
            segments, leaving new fragments for the next incremental update.
        storage_options: Storage options for the dataset.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with table_id for resolving the dataset location.
        namespace_properties: Properties for connecting to the namespace.
            The driver and each Ray worker construct their own process-local
            namespace client from these properties.
        **kwargs: Additional Lance index optimization options.

    Returns:
        The Lance dataset instance (optimization is applied in-place on storage).

    Raises:
        ValueError: If input parameters are invalid.
        RuntimeError: If the local Lance optimizer is unavailable.
        TimeoutError: If a new Ray Pool's workers do not start within 120 seconds.

    Example:
        >>> import lance_ray
        >>> ds = lance_ray.optimize_indices("path/to/dataset")
        >>> ds = lance_ray.optimize_indices(
        ...     "path/to/dataset",
        ...     indices=["vec_idx", "scalar_idx"],
        ...     num_workers=4,
        ...     max_rows_per_task=100_000,
        ... )
        >>> ds = lance_ray.optimize_indices(
        ...     namespace_impl="rest",
        ...     namespace_properties={"uri": "https://namespace.example.com"},
        ...     table_id=["catalog", "table"],
        ...     indices=["vec_idx", "scalar_idx"],
        ...     num_workers=4,
        ... )
    """
    logger.info(
        "Starting optimize_indices: uri=%s, indices=%s, num_workers=%s",
        uri if uri else "(from namespace)",
        indices,
        num_workers,
    )
    validate_uri_or_namespace(uri, namespace_impl, table_id)
    if num_workers is not None and num_workers <= 0:
        raise ValueError(f"num_workers must be positive, got {num_workers}")
    if ray_remote_args is not None and num_workers is None:
        raise ValueError("ray_remote_args requires num_workers")
    # Ray workers can have a different working directory from the driver.
    if (
        num_workers is not None
        and namespace_impl == "dir"
        and namespace_properties
        and "root" in namespace_properties
    ):
        namespace_properties = {
            **namespace_properties,
            "root": _worker_uri(namespace_properties["root"]),
        }

    location, merged_options, managed_versioning = resolve_namespace_table_for_open(
        uri,
        storage_options,
        namespace_impl,
        namespace_properties,
        table_id,
    )
    if num_workers is not None:
        location = _worker_uri(location)
    vendor_worker_storage = table_id is not None
    worker_options = (
        dict(storage_options or {}) if table_id is not None else merged_options
    )

    def open_driver_dataset(version: int | None = None) -> LanceDataset:
        return _open_optimize_dataset(
            location,
            version,
            merged_options,
            namespace_impl,
            namespace_properties,
            table_id,
            managed_versioning,
        )

    dataset = open_driver_dataset()
    logger.info(
        "Loaded dataset: uri=%s, version=%s",
        dataset.uri,
        getattr(dataset, "version", "unknown"),
    )

    options: dict[str, Any] = {
        "retrain": retrain,
        "max_rows_per_task": max_rows_per_task,
        "max_rows_per_segment": max_rows_per_segment,
        "max_rows_to_consolidate": max_rows_to_consolidate,
        **kwargs,
    }
    if (
        max_rows_to_consolidate is None
        or num_indices_to_merge is not _DEFAULT_MERGE_COUNT
    ):
        options["num_indices_to_merge"] = num_indices_to_merge
    if indices is not None:
        options["index_names"] = indices

    if num_workers is None:
        optimizer = getattr(dataset, "optimize", None)
        if optimizer is None or not hasattr(optimizer, "optimize_indices"):
            raise RuntimeError(
                "LanceDataset does not expose optimize_indices or optimize"
            )
        optimizer.optimize_indices(**options)
        return dataset

    from lance.optimize import (
        IndexSegmentResult,
        OptimizeIndexMerge,
        OptimizeIndexTask,
        OptimizeIndices,
    )

    from .pool import get_or_create_pool

    version = dataset.version
    plan = OptimizeIndices.plan(dataset, options)
    tasks, merges = plan.tasks, plan.merges
    logger.info(
        "Index optimization at version %d: %d build tasks, %d merge groups",
        version,
        len(tasks),
        len(merges),
    )

    def open_worker_dataset(version: int) -> LanceDataset:
        vended_options = None
        if vendor_worker_storage:
            vended_options = _vendor_optimization_worker_storage_options(
                namespace_impl,
                namespace_properties,
                table_id,
            )
        task_storage_options = _merge_optimization_worker_storage_options(
            worker_options,
            vended_options,
        )
        return _open_optimize_dataset(
            location,
            version,
            task_storage_options,
            namespace_impl,
            namespace_properties,
            table_id,
            managed_versioning,
        )

    def build(task: OptimizeIndexTask) -> IndexSegmentResult | None:
        _pin_lance_cpu_threads()
        return task.execute(open_worker_dataset(version))

    def merge(
        operation: OptimizeIndexMerge, results: list[IndexSegmentResult | None]
    ) -> IndexSegmentResult | None:
        _pin_lance_cpu_threads()
        return operation.execute(open_worker_dataset(version), results)

    merged: list[IndexSegmentResult | None] = []
    if tasks or merges:
        with get_or_create_pool(
            processes=min(num_workers, max(len(tasks), len(merges))),
            ray_remote_args=ray_remote_args,
        ) as pool:
            by_group: dict[int, list[IndexSegmentResult | None]] = defaultdict(list)
            for result in pool.map(build, tasks, chunksize=1):
                if result is not None:
                    by_group[result.group].append(result)
            # A merge with no build results may still combine committed segments.
            inputs = [(op, by_group[op.group]) for op in merges]
            merged = pool.starmap(merge, inputs, chunksize=1)

    OptimizeIndices.commit(dataset, merged, options)
    return dataset
