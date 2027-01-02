import logging
from collections.abc import Callable
from typing import Any, Optional

import lance
from lance.commit import CommitConflictError
from lance.lance import CompactionMetrics
from lance.optimize import Compaction, CompactionOptions, CompactionTask
from ray.util.multiprocessing import Pool

from .utils import (
    get_namespace_kwargs,
    get_or_create_namespace,
    validate_uri_or_namespace,
)

logger = logging.getLogger(__name__)


def _transaction_id(dataset: lance.LanceDataset) -> str:
    from ._managed import snapshot_transaction_id

    return snapshot_transaction_id(dataset)


def _reopen_for_commit(
    dataset: lance.LanceDataset,
    transaction_id: str,
    namespace: dict[str, Any],
    storage_options: Optional[dict[str, str]],
    route: Optional[dict[str, str]] = None,
    open_route: Optional[dict[str, str]] = None,
) -> lance.LanceDataset:
    from ._managed import (
        dataset_open,
        guard_publication,
        require_published,
        same_route,
        storage_route,
        verify_managed_history,
        with_storage_route,
    )

    # Check the planned version before the versioned open so a deleted or
    # unpublished version cannot fall back to a storage manifest. Carry the
    # planning open route so a catalog that drops it here is still rejected.
    namespace = guard_publication(namespace, storage_options, route, open_route)
    require_published(namespace, dataset.version)
    # An on-demand route learned only from the vending probe has to bind the
    # commit open as well; otherwise workers write through it while the commit
    # reopens the base snapshot through the caller's default endpoint.
    options = with_storage_route(storage_options, route)
    with dataset_open(namespace):
        current = lance.dataset(
            version=dataset.version,
            storage_options=options,
            **namespace,
        )
    if (
        not current._namespace_client_managed_versioning
        or current.uri != dataset.uri
        or not same_route(
            storage_route(current.initial_storage_options),
            route or storage_route(dataset.initial_storage_options),
        )
        or not same_route(
            storage_route(current._storage_options),
            route or storage_route(dataset._storage_options),
        )
        or current.lance_schema != dataset.lance_schema
        or [f.metadata for f in current.get_fragments()]
        != [f.metadata for f in dataset.get_fragments()]
        or _transaction_id(current) != transaction_id
    ):
        raise ValueError("The managed snapshot changed during compaction")
    # Run history checks on the reopened handle so expired planning-time
    # credentials refresh through the guarded namespace client.
    verify_managed_history(current, namespace)
    return current


def _handle_compaction_task(
    dataset_uri: str,
    storage_options: Optional[dict[str, str]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    managed_versioning: bool = False,
    route: Optional[dict[str, str]] = None,
    open_route: Optional[dict[str, str]] = None,
    caller_options: Optional[dict[str, str]] = None,
) -> Callable[[CompactionTask], dict[str, Any]]:
    """
    Create a function to handle compaction task execution for use with Pool.
    This function returns a callable that can be used with Pool.map_async
    to execute compaction tasks.
    """

    def func(task: CompactionTask) -> dict[str, Any]:
        """
        Execute a compaction task.

        Args:
            task: CompactionTask to execute

        Returns:
            Dictionary with status and result information
        """
        try:
            namespace_kwargs = get_namespace_kwargs(
                namespace_impl, namespace_properties, table_id
            )

            from ._managed import dataset_open, guard_worker

            if managed_versioning:
                namespace_kwargs = guard_worker(
                    namespace_kwargs, storage_options, route, open_route, caller_options
                )
            # Mark the open phase so a vending request from PyLance's dataset
            # open validates the catalog route instead of acting as a refresh.
            with dataset_open(namespace_kwargs):
                dataset = lance.LanceDataset(
                    dataset_uri,
                    version=task.read_version if managed_versioning else None,
                    namespace_client_managed_versioning=managed_versioning,
                    storage_options=storage_options,
                    **namespace_kwargs,
                )

            logger.info(f"Executing compaction task for fragments {task.fragments}")

            # Execute the compaction task
            result = task.execute(dataset)

            logger.info(
                f"Compaction task completed successfully for fragments {task.fragments}"
            )

            return {
                "status": "success",
                "fragments": task.fragments,
                "result": result,
            }

        except Exception as e:
            logger.error(f"Compaction task failed for fragments {task.fragments}: {e}")
            return {
                "status": "error",
                "fragments": task.fragments,
                "error": str(e),
            }

    return func


def compact_files(
    uri: Optional[str] = None,
    *,
    table_id: Optional[list[str]] = None,
    compaction_options: Optional[CompactionOptions] = None,
    num_workers: int = 4,
    storage_options: Optional[dict[str, str]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
) -> Optional[CompactionMetrics]:
    """
    Compact files in a Lance dataset using distributed Ray workers.

    This function distributes the compaction process across multiple Ray workers,
    with each worker executing a subset of compaction tasks. The results are then
    committed as a single compaction operation.

    Args:
        uri: The URI of the Lance dataset to compact. Either uri OR
            (namespace_impl + table_id) must be provided.
        table_id: The table identifier as a list of strings. Must be provided
            together with namespace_impl.
        compaction_options: Options for the compaction operation.
        num_workers: Number of Ray workers to use (default: 4).
        storage_options: Storage options for the dataset.
        namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            Used together with table_id for resolving the dataset location and
            credentials vending in distributed workers.
        namespace_properties: Properties for connecting to the namespace.
            Used together with namespace_impl and table_id.
        ray_remote_args: Options for Ray tasks (e.g., num_cpus, resources).

    Returns:
        CompactionMetrics with statistics from the compaction operation.

    Raises:
        ValueError: If input parameters are invalid.
        RuntimeError: If compaction fails.
    """
    validate_uri_or_namespace(uri, namespace_impl, table_id)

    # The driver and workers must use the same target throughout planning.
    table_id = table_id.copy() if table_id is not None else None
    namespace_properties = (
        namespace_properties.copy() if namespace_properties is not None else None
    )
    # PyLance installs the namespace credential provider only with an
    # initial options map, including when credentials are vended on demand.
    storage_options = dict(storage_options or {})

    # A named open retains the namespace commit handler for the final rewrite.
    namespace = get_namespace_kwargs(namespace_impl, namespace_properties, table_id)
    from ._managed import dataset_open, guard_publication

    # Plan through a guarded handle so a planning-time refresh is validated and
    # its route is shared with workers. The raw namespace stays unwrapped for
    # _reopen_for_commit, which builds its own publication guard.
    planning_namespace = guard_publication(namespace, storage_options)
    with dataset_open(planning_namespace):
        dataset = lance.dataset(
            uri, storage_options=storage_options, **planning_namespace
        )
    transaction_id = (
        _transaction_id(dataset)
        if dataset._namespace_client_managed_versioning
        else None
    )

    logger.info("Starting distributed compaction")

    # Step 1: Create the compaction plan
    compaction_plan = Compaction.plan(dataset, compaction_options or {})

    logger.info(f"Compaction plan created with {compaction_plan.num_tasks()} tasks")

    if compaction_plan.num_tasks() == 0:
        logger.info("No compaction tasks needed")
        return None

    route: Optional[dict[str, str]] = None
    open_route: Optional[dict[str, str]] = None
    if transaction_id is not None:
        from ._managed import pin_storage_route, verify_managed_history

        # Reuse the route the guarded planning open learned, or probe on-demand
        # vending once, then share it with the planning handle, workers and
        # commit publication.
        client = planning_namespace.get("namespace_client")
        pinned = getattr(client, "pinned_route", None)
        route = (
            dict(pinned)
            if pinned is not None
            else pin_storage_route(dataset, planning_namespace)
        )
        pin_route = getattr(client, "pin_route", None)
        if pinned is None and pin_route is not None:
            pin_route(route)
        learned = getattr(client, "_open_route", None)
        open_route = dict(learned) if learned is not None else None
        # Fail before workers write rewrite data if the catalog and storage
        # already disagree or a physical manifest is unpublished.
        verify_managed_history(dataset, planning_namespace)

    # Adjust num_workers if needed
    if num_workers > compaction_plan.num_tasks():
        num_workers = compaction_plan.num_tasks()
        logger.info(f"Adjusted num_workers to {num_workers} to match task count")

    # Step 2: Execute tasks in parallel using Ray Pool
    pool = Pool(processes=num_workers, ray_remote_args=ray_remote_args)

    # Create the task handler function
    worker_storage_options: Optional[dict[str, str]]
    if transaction_id is not None:
        from ._managed import with_storage_route

        worker_storage_options = with_storage_route(
            {
                **(dataset.initial_storage_options or {}),
                **(dataset._storage_options or {}),
            },
            route,
        )
    else:
        worker_storage_options = dataset._storage_options
    task_handler = _handle_compaction_task(
        dataset_uri=dataset.uri,
        storage_options=worker_storage_options,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
        table_id=table_id,
        managed_versioning=dataset._namespace_client_managed_versioning,
        route=route,
        open_route=open_route,
        caller_options=storage_options,
    )

    # Submit tasks using Pool.map_async
    rst_futures = pool.map_async(
        task_handler,
        compaction_plan.tasks,
        chunksize=1,
    )

    # Wait for results
    try:
        results = rst_futures.get()
    except Exception as e:
        raise RuntimeError(f"Failed to complete distributed compaction: {e}") from e
    finally:
        pool.close()
        pool.join()

    # Check for failures
    failed_results = [r for r in results if r["status"] == "error"]
    if failed_results:
        error_messages = [r["error"] for r in failed_results]
        raise RuntimeError(f"Compaction failed: {'; '.join(error_messages)}")

    # Step 3: Collect successful RewriteResult objects
    successful_results = [r for r in results if r["status"] == "success"]
    if not successful_results:
        raise RuntimeError("No successful compaction results found")

    rewrites = [r["result"] for r in successful_results]

    logger.info(
        f"Collected {len(rewrites)} successful compaction results, committing..."
    )

    # Step 4: Commit the compaction
    if transaction_id is not None:
        dataset = _reopen_for_commit(
            dataset, transaction_id, namespace, storage_options, route, open_route
        )
    try:
        metrics = Compaction.commit(dataset, rewrites, compaction_options)
    except Exception as exc:
        # A guard that refused publication before forwarding must surface its
        # own error instead of PyLance's unknown-commit OSError. Genuine
        # conflicts and post-rebase failures keep their own exception.
        guard = getattr(dataset, "_namespace_client", None)
        error = getattr(guard, "error", None)
        if (
            error is not None
            and isinstance(exc, OSError)
            and not isinstance(exc, CommitConflictError)
            and "Commit result for version" in str(exc)
        ):
            raise error from exc
        raise

    logger.info(f"Compaction completed successfully. Metrics: {metrics}")

    return metrics


def compact_database(
    *,
    database: list[str],
    namespace_impl: str,
    namespace_properties: Optional[dict[str, str]] = None,
    compaction_options: Optional[CompactionOptions] = None,
    num_workers: int = 4,
    storage_options: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
) -> list[dict[str, Any]]:
    """
    Compact all tables under a given database (namespace) using distributed Ray workers.

    This function lists all tables under the specified database via the namespace API,
    then runs :func:`compact_files` on each table. Use this when you want to compact
    an entire database instead of a single table.

    Args:
        database: The database (namespace) identifier as a list of path segments,
            e.g. ``["my_database"]``. All tables under this namespace will be compacted.
        namespace_impl: The namespace implementation type (e.g. ``"rest"``, ``"dir"``).
            Required for resolving table locations and credentials.
        namespace_properties: Properties for connecting to the namespace.
        compaction_options: Options for the compaction operation (used for every table).
        num_workers: Number of Ray workers per table (default: 4).
        storage_options: Storage options for the datasets.
        ray_remote_args: Options for Ray tasks (e.g. num_cpus, resources).

    Returns:
        A list of dicts, one per table, with keys:
        - ``"table_id"``: ``list[str]`` – full table identifier (database + table name).
        - ``"metrics"``: :class:`~lance.lance.CompactionMetrics` or ``None`` –
          compaction result for that table, or ``None`` if no compaction was needed.

    Raises:
        ValueError: If database is empty or namespace_impl is not provided.
        RuntimeError: If listing tables fails or any table compaction fails.

    Example:
        >>> results = compact_database(
        ...     database=["my_db"],
        ...     namespace_impl="dir",
        ...     namespace_properties={"root": "/path/to/tables"},
        ...     compaction_options=CompactionOptions(target_rows_per_fragment=10000),
        ...     num_workers=2,
        ... )
        >>> for item in results:
        ...     print(item["table_id"], item["metrics"])
    """
    if not database:
        raise ValueError("'database' must be a non-empty list of path segments.")
    if not namespace_impl:
        raise ValueError("'namespace_impl' is required when using compact_database.")

    from lance_namespace import ListTablesRequest

    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None:
        raise RuntimeError(
            "Failed to create namespace from namespace_impl and namespace_properties."
        )

    # List all tables under the database (namespace) with pagination
    all_tables: list[str] = []
    page_token: Optional[str] = None
    limit = 500

    while True:
        request = ListTablesRequest(
            id=database,
            page_token=page_token,
            limit=limit,
        )
        response = namespace.list_tables(request)
        all_tables.extend(response.tables)
        page_token = getattr(response, "page_token", None)
        if not page_token:
            break

    if not all_tables:
        logger.info("No tables found under database %s, nothing to compact.", database)
        return []

    # table_id = database + [table_name] for each table under this namespace
    table_ids = [database + [t] for t in all_tables]
    results: list[dict[str, Any]] = []

    for table_id in table_ids:
        logger.info("Compacting table %s", table_id)
        try:
            metrics = compact_files(
                uri=None,
                table_id=table_id,
                compaction_options=compaction_options,
                num_workers=num_workers,
                storage_options=storage_options,
                namespace_impl=namespace_impl,
                namespace_properties=namespace_properties,
                ray_remote_args=ray_remote_args,
            )
            results.append({"table_id": table_id, "metrics": metrics})
        except Exception as e:
            logger.exception("Compaction failed for table %s: %s", table_id, e)
            raise RuntimeError(f"Compaction failed for table {table_id}: {e}") from e

    return results
