"""Distributed compaction on tables whose namespace owns the version history."""

import json
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from shutil import copytree
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
import ray
from lance.namespace import (
    DescribeTableRequest,
    DescribeTableVersionRequest,
    ListTableVersionsRequest,
    RestAdapter,
)
from lance.optimize import Compaction, CompactionOptions
from lance_namespace import CreateNamespaceRequest
from lance_ray import compaction, utils
from ray.util.multiprocessing import Pool


@pytest.fixture
def managed(tmp_path: Path) -> Iterator[Any]:
    with RestAdapter(
        "dir", {"root": str(tmp_path), "table_version_tracking_enabled": "true"}, port=0
    ) as server:
        props = {
            "uri": f"http://127.0.0.1:{server.port}",
            "ops_metrics_enabled": "true",
        }
        args = dict(namespace_impl="rest", namespace_properties=props, table_id=["t"])
        yield args, utils.get_or_create_namespace("rest", props)


def test_managed_compaction_publishes_rewrite(managed: Any) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    original = lance.write_dataset(
        rows, namespace_client=client, table_id=["t"], max_rows_per_file=8
    )
    assert client.describe_table(DescribeTableRequest(id=["t"])).managed_versioning
    assert len(original.get_fragments()) == 4
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    result = lr.compact_files(num_workers=2, compaction_options=options, **args)
    assert result is not None and result.fragments_removed == 4
    commits = client.retrieve_ops_metrics()["create_table_version"]
    assert commits > 1  # Includes the initial table creation.
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["t"],
    )
    assert reader.version > original.version
    assert len(reader.get_fragments()) == 1
    assert reader.to_table().sort_by("id").equals(rows)
    assert lr.compact_files(num_workers=2, compaction_options=options, **args) is None
    assert client.retrieve_ops_metrics()["create_table_version"] == commits


@pytest.mark.parametrize("change", ["recreate", "append", "unregistered", "open"])
def test_managed_compaction_verifies_planned_table(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    args, client = managed
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    rows = pa.table({"id": range(32)})
    lance.write_dataset(rows, max_rows_per_file=8, **named)
    other = pa.table({"id": range(100, 132)})
    reopen = compaction._reopen_for_commit
    read = lance.LanceDataset.read_transaction

    def change_table() -> None:
        if change == "append":
            lance.write_dataset(other, mode="append", **named)
        elif change == "unregistered":
            monkeypatch.setattr(
                client,
                "describe_table_version",
                lambda request: SimpleNamespace(version=SimpleNamespace(version=2)),
            )
        else:
            lance.write_dataset(
                other,
                namespace_client=client,
                table_id=["replacement"],
                max_rows_per_file=8,
            )
            copytree(
                tmp_path / "replacement.lance", tmp_path / "t.lance", dirs_exist_ok=True
            )

    def change_after_rewrite(*args: Any) -> lance.LanceDataset:
        change_table()
        return reopen(*args)

    def change_during_open(dataset: lance.LanceDataset, version: int) -> Any:
        monkeypatch.setattr(lance.LanceDataset, "read_transaction", read)
        change_table()
        # Read the new transaction without reusing the old manifest length.
        return read(lance.dataset(dataset.uri, version=version), version)

    if change == "open":
        monkeypatch.setattr(lance.LanceDataset, "read_transaction", change_during_open)
    else:
        monkeypatch.setattr(compaction, "_reopen_for_commit", change_after_rewrite)
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    if change == "append":
        result = lr.compact_files(num_workers=2, compaction_options=options, **args)
        assert result is not None and result.fragments_removed == 4
        expected = pa.concat_tables([rows, other])
    else:
        with pytest.raises(ValueError, match="managed snapshot"):
            lr.compact_files(num_workers=2, compaction_options=options, **args)
        assert lance.dataset(**named).version == 1
        expected = rows if change == "unregistered" else other
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["t"],
    )
    assert reader.to_table().sort_by("id").equals(expected)


@pytest.mark.parametrize("change_route", [True, False])
def test_managed_rewrite_binds_storage_route(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change_route: bool
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    lance.write_dataset(rows, max_rows_per_file=8, **named)
    # A second store has the same snapshot but none of the new rewrite files.
    location = tmp_path / "t.lance"
    replica = tmp_path / "replica.lance"
    copytree(location, replica)
    describe = client.describe_table
    reopen = compaction._reopen_for_commit
    options = {"aws_endpoint": "https://a.invalid", "aws_session_token": "old"}

    def describe_with_options(request: Any) -> Any:
        response = describe(request)
        response.storage_options = dict(options)
        return response

    def rotate(*args: Any) -> lance.LanceDataset:
        options["aws_session_token"] = "new"
        if change_route:
            options["aws_endpoint"] = "https://b.invalid"
            location.rename(tmp_path / "original.lance")
            replica.rename(location)
        return reopen(*args)

    monkeypatch.setattr(client, "describe_table", describe_with_options)
    monkeypatch.setattr(compaction, "_reopen_for_commit", rotate)
    if change_route:
        with pytest.raises(ValueError, match="managed snapshot"):
            lr.compact_files(num_workers=1, **args)
        assert client.retrieve_ops_metrics()["create_table_version"] == 1
    else:
        result = lr.compact_files(num_workers=1, **args)
        assert result is not None and result.fragments_removed == 4
    assert lance.dataset(**named).to_table().sort_by("id").equals(rows)


@pytest.mark.parametrize("needs_rewrite", [False, True])
def test_managed_compaction_plans_on_catalog_head(
    managed: Any, monkeypatch: pytest.MonkeyPatch, needs_rewrite: bool
) -> None:
    args, client = managed
    rows = pa.table({"id": [0, 1]})
    original = lance.write_dataset(
        rows,
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=1 if needs_rewrite else 2,
    )
    registered = client.list_table_versions(ListTableVersionsRequest(id=["t"]))
    # Only v1 has been published. A URI append adds two small physical fragments.
    published = SimpleNamespace(
        namespace_id=client.namespace_id,
        describe_table=client.describe_table,
        list_table_versions=lambda request: registered,
        describe_table_version=client.describe_table_version,
        create_table_version=client.create_table_version,
    )
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: published)
    physical = lance.write_dataset(
        rows, original.uri, mode="append", max_rows_per_file=1
    )
    assert len(physical.get_fragments()) == (4 if needs_rewrite else 3)
    if needs_rewrite:

        def fail_pool(*args: Any, **kwargs: Any) -> Any:
            pytest.fail("Pool started before managed history pre-flight")

        monkeypatch.setattr(compaction, "Pool", fail_pool)
        with pytest.raises(ValueError, match="unpublished"):
            lr.compact_files(num_workers=1, **args)
    else:
        assert lr.compact_files(num_workers=1, **args) is None
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


@pytest.mark.parametrize("divergent", [False, True])
def test_compaction_checks_late_rebase_identity(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, divergent: bool
) -> None:
    args, client = managed
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    ds = lance.write_dataset(pa.table({"id": range(32)}), max_rows_per_file=8, **named)
    describe = client.describe_table_version
    commit = Compaction.commit
    alternate = None

    def resolve(request: Any) -> Any:
        version = request["version"] if isinstance(request, dict) else request.version
        if alternate is not None and version == 2:
            return alternate
        return describe(request)

    def append_before_commit(*args: Any, **kwargs: Any) -> Any:
        nonlocal alternate
        lance.write_dataset(pa.table({"id": [77]}), mode="append", **named)
        if divergent:
            # The catalog and native history both have a v2, but only the
            # catalog's v2 contains row 77.
            alternate = describe(DescribeTableVersionRequest(id=["t"], version=2))
            root = tmp_path / "t.lance"
            name = Path(alternate.version.manifest_path).name
            (root / "catalog").mkdir()
            (root / "_versions" / name).rename(root / "catalog" / name)
            alternate.version.manifest_path = alternate.version.manifest_path.replace(
                "/_versions/", "/catalog/"
            )
            lance.write_dataset(pa.table({"id": [42]}), ds.uri, mode="append")
        return commit(*args, **kwargs)

    monkeypatch.setattr(client, "describe_table_version", resolve)
    monkeypatch.setattr(Compaction, "commit", staticmethod(append_before_commit))
    if divergent:
        # The guard's divergence error is unwrapped instead of surfacing as
        # PyLance's ambiguous unknown-commit OSError.
        with pytest.raises(ValueError, match="Catalog and storage disagree"):
            lr.compact_files(num_workers=1, **args)
        assert client.retrieve_ops_metrics()["create_table_version"] == 2
    else:
        lr.compact_files(num_workers=1, **args)
        assert lance.dataset(**named).to_table().sort_by("id")["id"].to_pylist() == [
            *range(32),
            77,
        ]


@pytest.mark.parametrize("managed_versioning", [True, False])
def test_named_compaction_keeps_credential_provider(
    managed: Any, monkeypatch: pytest.MonkeyPatch, managed_versioning: bool
) -> None:
    args, client = managed
    lance.write_dataset(
        pa.table({"id": range(8)}),
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=2,
    )
    describe = client.describe_table
    plan = Compaction.plan
    commit = Compaction.commit

    def vend(request: Any) -> Any:
        response = describe(request)
        response.managed_versioning = managed_versioning
        response.storage_options = (
            {"token": "new"} if getattr(request, "vend_credentials", False) else None
        )
        return response

    def check_plan(dataset: lance.LanceDataset, *args: Any) -> Any:
        assert dataset.storage_options_accessor.has_provider()
        return plan(dataset, *args)

    def check_commit(dataset: lance.LanceDataset, *args: Any) -> Any:
        assert dataset.storage_options_accessor.has_provider()
        return commit(dataset, *args)

    monkeypatch.setattr(client, "describe_table", vend)
    monkeypatch.setattr(Compaction, "plan", staticmethod(check_plan))
    monkeypatch.setattr(Compaction, "commit", staticmethod(check_commit))
    result = lr.compact_files(num_workers=1, **args)
    assert result is not None and result.fragments_removed == 4


@pytest.mark.parametrize("change", ["token", "endpoint", "base_7.tos_endpoint"])
def test_managed_worker_rejects_redirected_refresh(
    managed: Any, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    args, client = managed
    ds = lance.write_dataset(
        pa.table({"id": range(8)}),
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=2,
    )
    options = {
        "endpoint": "https://a.invalid",
        "base_7.tos_endpoint": "https://base.invalid",
    }
    refresh = dict(options, token="new")
    if change != "token":
        refresh[change] = "https://b.invalid"
    describe = client.describe_table

    def vend(request: Any) -> Any:
        response = describe(request)
        if request.vend_credentials:
            response.storage_options = refresh
        return response

    monkeypatch.setattr(client, "describe_table", vend)
    task = Compaction.plan(ds, CompactionOptions(target_rows_per_fragment=8)).tasks[0]

    # Exercise the credential hook even on the local test filesystem.
    def execute(dataset: lance.LanceDataset) -> Any:
        provider = dataset._namespace_client
        assert provider is not None
        reply = provider.describe_table(
            DescribeTableRequest(id=["t"], vend_credentials=True)
        )
        assert reply.storage_options["token"] == "new"
        return task.execute(dataset)

    run = compaction._handle_compaction_task(
        ds.uri, storage_options=options, managed_versioning=True, **args
    )
    worker_task: Any = SimpleNamespace(
        read_version=1, fragments=task.fragments, execute=execute
    )
    result = run(worker_task)
    if change == "token":
        assert result["status"] == "success", result
    else:
        assert result["status"] == "error" and "storage route" in result["error"]
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


@pytest.mark.parametrize("append", [False, True])
def test_physical_replay_retains_credential_provider(
    managed: Any, monkeypatch: pytest.MonkeyPatch, append: bool
) -> None:
    from lance_ray import _managed

    args, client = managed
    lance.write_dataset(
        pa.table({"id": range(8)}),
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=2,
    )
    constructor = lance.LanceDataset
    seen = []

    def physical(*args: Any, **kwargs: Any) -> lance.LanceDataset:
        ds = constructor(*args, **kwargs)
        assert not ds._namespace_client_managed_versioning
        assert ds._table_id == ["t"]
        assert ds._namespace_client is not None
        reply = ds._namespace_client.describe_table(
            DescribeTableRequest(id=["t"], vend_credentials=True)
        )
        assert reply.storage_options["aws_session_token"] == "rotated"
        seen.append(ds.version)
        return ds

    describe = client.describe_table

    def vend(request: Any) -> Any:
        response = describe(request)
        response.storage_options = {"aws_endpoint": "https://a.invalid"}
        if getattr(request, "vend_credentials", False):
            response.storage_options["aws_session_token"] = "rotated"
        return response

    monkeypatch.setattr(client, "describe_table", vend)
    if append:
        reopen = compaction._reopen_for_commit

        def append_before_check(*args: Any) -> lance.LanceDataset:
            lance.write_dataset(
                pa.table({"id": [8]}),
                namespace_client=client,
                table_id=["t"],
                mode="append",
            )
            return reopen(*args)

        monkeypatch.setattr(compaction, "_reopen_for_commit", append_before_check)
    monkeypatch.setattr(_managed, "LanceDataset", physical)
    result = lr.compact_files(num_workers=1, **args)
    assert result is not None and result.fragments_removed == 4
    assert 2 in seen
    assert client.retrieve_ops_metrics()["create_table_version"] == 3 + int(append)


def test_managed_worker_opens_registered_task_version(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(8)})
    original = lance.write_dataset(
        rows, namespace_client=client, table_id=["t"], max_rows_per_file=2
    )
    plan = Compaction.plan(original, CompactionOptions(target_rows_per_fragment=8))
    task = plan.tasks[0]
    registered = client.describe_table_version(
        DescribeTableVersionRequest(id=["t"], version=task.read_version)
    )
    # Keep a newer physical head, with the planned manifest only at its catalog path.
    lance.write_dataset(rows.slice(0, 1), original.uri, mode="overwrite")
    root = Path(urlparse(original.uri).path)
    name = Path(registered.version.manifest_path).name
    (root / "catalog").mkdir()
    (root / "_versions" / name).rename(root / "catalog" / name)
    registered.version.manifest_path = registered.version.manifest_path.replace(
        "/_versions/", "/catalog/"
    )
    lookups = []

    def describe_version(request: Any) -> Any:
        lookups.append(request["version"])
        return registered

    catalog = SimpleNamespace(
        namespace_id=client.namespace_id,
        describe_table=client.describe_table,
        describe_table_version=describe_version,
    )
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: catalog)
    run = compaction._handle_compaction_task(
        original.uri, managed_versioning=True, **args
    )
    result = run(task)
    assert result["status"] == "success", result
    assert lookups == [original.version]


def test_managed_compaction_keeps_planned_target(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    props = dict(args["namespace_properties"])
    table_id = ["t"]
    options = {"allow_http": "true"}
    rows = pa.table({"id": range(8)})
    lance.write_dataset(
        rows, namespace_client=client, table_id=table_id, max_rows_per_file=2
    )
    plan = Compaction.plan
    make_handler = compaction._handle_compaction_task

    def plan_and_reuse_inputs(*args: Any) -> Any:
        result = plan(*args)
        props.clear()
        table_id[0] = "other"
        options["allow_http"] = "false"
        return result

    def check_worker_target(**kwargs: Any) -> Any:
        assert kwargs["namespace_properties"] == args["namespace_properties"]
        assert kwargs["table_id"] == ["t"]
        assert kwargs["storage_options"]["allow_http"] == "true"
        return make_handler(**kwargs)

    monkeypatch.setattr(Compaction, "plan", plan_and_reuse_inputs)
    monkeypatch.setattr(compaction, "_handle_compaction_task", check_worker_target)
    metrics = lr.compact_files(
        namespace_impl="rest",
        namespace_properties=props,
        table_id=table_id,
        storage_options=options,
        num_workers=1,
    )
    assert metrics is not None and metrics.fragments_removed == 4


def test_managed_compaction_uses_multiple_workers(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    original = lance.write_dataset(rows, max_rows_per_file=4, **named)
    assert len(original.get_fragments()) == 8
    options = CompactionOptions(target_rows_per_fragment=8, num_threads=1)
    assert Compaction.plan(original, options).num_tasks() >= 2

    from ray.util.multiprocessing import Pool as RayPool

    pool_sizes: list[int] = []

    def make_pool(*args: Any, **kwargs: Any) -> Any:
        pool_sizes.append(int(kwargs["processes"]))
        return RayPool(*args, **kwargs)

    monkeypatch.setattr(compaction, "Pool", make_pool)
    result = lr.compact_files(num_workers=2, compaction_options=options, **args)
    assert pool_sizes == [2]
    assert result is not None and result.fragments_removed == 8
    reader = lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=["t"],
    )
    assert len(reader.get_fragments()) == 4
    assert reader.to_table().sort_by("id").equals(rows)


def test_managed_database_compacts_tables(managed: Any) -> None:
    args, client = managed
    database = ["compact_db"]
    client.create_namespace(CreateNamespaceRequest(id=database))
    rows = pa.table({"id": range(8)})
    table_ids = [database + [name] for name in ("a", "b")]
    for table_id in table_ids:
        lance.write_dataset(
            rows,
            namespace_client=client,
            table_id=table_id,
            max_rows_per_file=2,
        )
    options = CompactionOptions(target_rows_per_fragment=8, num_threads=1)
    results = lr.compact_database(
        database=database,
        namespace_impl="rest",
        namespace_properties=args["namespace_properties"],
        compaction_options=options,
        num_workers=1,
    )
    assert [result["table_id"] for result in results] == table_ids
    for table_id, result in zip(table_ids, results, strict=True):
        metrics = result["metrics"]
        assert metrics is not None and metrics.fragments_removed == 4
        reader = lance.dataset(
            namespace_client=ln.connect("rest", args["namespace_properties"]),
            table_id=table_id,
        )
        assert reader.version > 1
        assert len(reader.get_fragments()) == 1
        assert reader.to_table().sort_by("id").equals(rows)


def test_managed_rewrite_rejects_dropped_storage_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    lance.write_dataset(rows, max_rows_per_file=8, **named)
    options = {"aws_endpoint": "https://a.invalid", "aws_session_token": "old"}
    describe = client.describe_table
    reopen = compaction._reopen_for_commit
    dropped = False

    def describe_with_options(request: Any) -> Any:
        response = describe(request)
        response.storage_options = (
            {"aws_session_token": "new"} if dropped else dict(options)
        )
        return response

    def drop_on_reopen(*args: Any) -> lance.LanceDataset:
        nonlocal dropped
        dropped = True
        return reopen(*args)

    monkeypatch.setattr(client, "describe_table", describe_with_options)
    monkeypatch.setattr(compaction, "_reopen_for_commit", drop_on_reopen)
    with pytest.raises(ValueError, match="managed snapshot"):
        lr.compact_files(num_workers=1, **args)
    assert dropped
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


def test_managed_compaction_pins_on_demand_storage_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    lance.write_dataset(
        rows,
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=8,
    )
    route = {"aws_region": "us-east-1", "aws_endpoint": "https://a.invalid"}
    describe = client.describe_table
    vended: list[Any] = []

    def on_demand(request: Any) -> Any:
        response = describe(request)
        if isinstance(request, dict):
            vend = request.get("vend_credentials") is True
        else:
            vend = getattr(request, "vend_credentials", None) is True
        if vend:
            vended.append(request)
            response.storage_options = {**route, "aws_session_token": "new"}
        else:
            response.storage_options = None
        return response

    monkeypatch.setattr(client, "describe_table", on_demand)
    handler = compaction._handle_compaction_task
    worker_routes: list[Any] = []

    def capture_handler(**kwargs: Any) -> Any:
        worker_routes.append(kwargs["route"])
        return handler(**kwargs)

    monkeypatch.setattr(compaction, "_handle_compaction_task", capture_handler)
    reopen = compaction._reopen_for_commit
    reopen_routes: list[Any] = []

    def capture_reopen(*args: Any) -> lance.LanceDataset:
        reopen_routes.append(args[4])
        return reopen(*args)

    monkeypatch.setattr(compaction, "_reopen_for_commit", capture_reopen)
    result = lr.compact_files(num_workers=1, **args)
    assert result is not None and result.fragments_removed == 4
    assert vended
    assert worker_routes == [route]
    assert reopen_routes == [route]


def test_managed_history_retries_concurrent_catalog_publication(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray._managed import verify_managed_history

    args, client = managed
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    dataset = lance.write_dataset(
        pa.table({"id": range(8)}), max_rows_per_file=2, **named
    )
    previous = client.list_table_versions(
        ListTableVersionsRequest(id=["t"], descending=True, limit=1)
    )
    lance.write_dataset(pa.table({"id": [8]}), mode="append", **named)
    real_list = client.list_table_versions
    calls = 0

    def stale_first(request: Any) -> Any:
        nonlocal calls
        calls += 1
        response = real_list(request)
        if calls == 1:
            response.versions = previous.versions
        return response

    monkeypatch.setattr(client, "list_table_versions", stale_first)
    verify_managed_history(dataset, {"namespace_client": client, "table_id": ["t"]})
    assert calls == 2


def test_managed_replay_watermark_checks_each_version_once(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray._managed import (
        _check_replay,
        guard_publication,
        verify_managed_history,
    )

    args, client = managed
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    dataset = lance.write_dataset(
        pa.table({"id": range(8)}), max_rows_per_file=2, **named
    )
    lance.write_dataset(pa.table({"id": [8]}), mode="append", **named)
    lance.write_dataset(pa.table({"id": [9]}), mode="append", **named)
    namespace = guard_publication({"namespace_client": client, "table_id": ["t"]}, {})
    lookups: list[int] = []
    describe_version = client.describe_table_version

    def record(request: Any) -> Any:
        version = request["version"] if isinstance(request, dict) else request.version
        lookups.append(version)
        return describe_version(request)

    monkeypatch.setattr(client, "describe_table_version", record)
    verify_managed_history(dataset, namespace)
    assert lookups == [1, 2, 3]
    lookups.clear()
    _check_replay(dataset, namespace, None, 3)
    assert lookups == []
    lance.write_dataset(pa.table({"id": [10]}), mode="append", **named)
    lookups.clear()
    _check_replay(dataset, namespace, None, 4)
    assert lookups == [4]


class _RoutingHandler(BaseHTTPRequestHandler):
    """Forward a REST catalog, answering describes with configurable options."""

    def _forward(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else b""
        upstream: Any = self.server
        target = f"http://127.0.0.1:{upstream.upstream_port}{self.path}"
        request = urllib.request.Request(target, data=body or None, method=self.command)
        for key, value in self.headers.items():
            if key.lower() not in ("host", "content-length", "connection"):
                request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                payload = response.read()
                status = response.status
                headers = dict(response.headers.items())
        except urllib.error.HTTPError as exc:
            payload = exc.read()
            status = exc.code
            headers = dict(exc.headers.items())
        if "/describe" in self.path and status == 200:
            try:
                vending = json.loads(body).get("vend_credentials") is True
            except (ValueError, AttributeError):
                vending = False
            options = upstream.state["vend" if vending else "open"]
            if options:
                data = json.loads(payload)
                data["storage_options"] = dict(options)
                payload = json.dumps(data).encode()
        self.send_response(status)
        for key, value in headers.items():
            if key.lower() not in ("content-length", "transfer-encoding", "connection"):
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _forward

    def log_message(self, *args: Any) -> None:
        pass


@pytest.fixture
def routed_rest(tmp_path: Path) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    with RestAdapter(
        "dir",
        {"root": str(tmp_path), "table_version_tracking_enabled": "true"},
        port=0,
    ) as server:
        proxy: Any = ThreadingHTTPServer(("127.0.0.1", 0), _RoutingHandler)
        proxy.upstream_port = server.port
        state: dict[str, dict[str, str]] = {"open": {}, "vend": {}}
        proxy.state = state
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        props = {"uri": f"http://127.0.0.1:{proxy.server_address[1]}"}
        client = ln.connect("rest", props)
        lance.write_dataset(
            pa.table({"id": range(32)}),
            namespace_client=client,
            table_id=["t"],
            max_rows_per_file=8,
        )
        # Both driver and Ray workers reach the same catalog over the wire.
        state["open"] = {
            "aws_region": "us-east-1",
            "token": "old",
            "expires_at_millis": "1",
        }
        state["vend"] = {"token": "new"}
        try:
            yield (
                dict(namespace_impl="rest", namespace_properties=props, table_id=["t"]),
                state,
            )
        finally:
            proxy.shutdown()
            proxy.server_close()
            thread.join(timeout=5)


@ray.remote
def _remote_worker_refresh(
    uri: str, options: dict[str, str], props: dict[str, str]
) -> dict[str, Any]:
    # Runs in a separate Ray worker process: the catalog is only reachable
    # through the HTTP proxy, so native refresh cannot reuse driver state.
    from lance_ray._managed import guard_worker

    namespace = guard_worker(
        {"namespace_client": ln.connect("rest", props), "table_id": ["t"]}, options
    )
    dataset = lance.LanceDataset(uri, storage_options=options, **namespace)
    latest: dict[str, Any] = dict(dataset.latest_storage_options() or {})
    return latest


def test_compaction_worker_open_enforces_route_over_wire(
    routed_rest: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, state = routed_rest
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    # Change the catalog only after the driver finished planning, so the new
    # route is first seen inside the remote Pool worker. Cover both the open
    # and the vending answer: PyLance may request credentials during an open.
    map_async = Pool.map_async

    def redirect_before_workers(
        self: Any, func: Any, iterable: Any, *rest: Any, **kwargs: Any
    ) -> Any:
        state["open"]["aws_region"] = "us-west-2"
        state["vend"]["aws_region"] = "us-west-2"
        return map_async(self, func, iterable, *rest, **kwargs)

    monkeypatch.setattr(Pool, "map_async", redirect_before_workers)
    with pytest.raises(Exception, match="storage route"):
        lr.compact_files(num_workers=1, compaction_options=options, **args)


def test_compaction_worker_refresh_enforces_route_over_wire(routed_rest: Any) -> None:
    args, state = routed_rest
    options = {"aws_region": "us-east-1", "token": "old", "expires_at_millis": "1"}
    props = args["namespace_properties"]
    uri = lance.dataset(namespace_client=ln.connect("rest", props), table_id=["t"]).uri
    refreshed = ray.get(_remote_worker_refresh.remote(uri, options, props))
    assert refreshed["token"] == "new"
    assert refreshed["aws_region"] == "us-east-1"
    state["vend"]["aws_endpoint"] = "https://redirected.invalid"
    with pytest.raises(
        Exception, match="Credential refresh changed the planned storage route"
    ):
        ray.get(_remote_worker_refresh.remote(uri, options, props))


def test_compaction_falls_back_when_vending_unsupported(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    lance.write_dataset(
        rows, namespace_client=client, table_id=["t"], max_rows_per_file=8
    )
    describe = client.describe_table

    def no_vending(request: Any) -> Any:
        vend = (
            request.get("vend_credentials")
            if isinstance(request, dict)
            else request.vend_credentials
        )
        if vend:
            raise ValueError("credential vending is not supported")
        return describe(request)

    monkeypatch.setattr(client, "describe_table", no_vending)
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    result = lr.compact_files(num_workers=1, compaction_options=options, **args)
    # Without on-demand vending the planning open and caller options bind the
    # route instead of crashing every non-empty compaction.
    assert result is not None and result.fragments_removed == 4


def test_planning_probe_redirect_fails_before_pool(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    lance.write_dataset(
        pa.table({"id": range(32)}),
        namespace_client=client,
        table_id=["t"],
        max_rows_per_file=8,
    )
    describe = client.describe_table

    def redirect_on_vend(request: Any) -> Any:
        response = describe(request)
        vend = (
            request.get("vend_credentials")
            if isinstance(request, dict)
            else request.vend_credentials
        )
        response.storage_options = {"aws_region": "us-west-2" if vend else "us-east-1"}
        return response

    def fail_pool(*pool_args: Any, **pool_kwargs: Any) -> Any:
        pytest.fail("Pool started after a redirected planning probe")

    monkeypatch.setattr(client, "describe_table", redirect_on_vend)
    monkeypatch.setattr(compaction, "Pool", fail_pool)
    with pytest.raises(ValueError, match="storage route"):
        lr.compact_files(num_workers=1, **args)


def test_preworker_replay_accepts_on_demand_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": range(32)})
    named: dict[str, Any] = dict(namespace_client=client, table_id=["t"])
    lance.write_dataset(rows, max_rows_per_file=8, **named)
    route = {"aws_region": "us-east-1", "aws_endpoint": "https://a.invalid"}
    describe = client.describe_table
    plan = Compaction.plan

    def on_demand(request: Any) -> Any:
        response = describe(request)
        vend = (
            request.get("vend_credentials")
            if isinstance(request, dict)
            else request.vend_credentials
        )
        response.storage_options = (
            {**route, "aws_session_token": "new"} if vend else None
        )
        return response

    def append_after_plan(*plan_args: Any, **plan_kwargs: Any) -> Any:
        planned = plan(*plan_args, **plan_kwargs)
        # A concurrent managed commit forces the pre-worker replay to reopen
        # physical manifests with the on-demand route and a caller option.
        lance.write_dataset(pa.table({"id": [32]}), mode="append", **named)
        return planned

    monkeypatch.setattr(client, "describe_table", on_demand)
    monkeypatch.setattr(Compaction, "plan", staticmethod(append_after_plan))
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    result = lr.compact_files(
        num_workers=1,
        storage_options={"allow_http": "true"},
        compaction_options=options,
        **args,
    )
    assert result is not None and result.fragments_removed == 4
    reader = lance.dataset(**named)
    assert reader.to_table().sort_by("id")["id"].to_pylist() == [*range(32), 32]


def test_commit_open_binds_on_demand_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance_ray._managed import storage_route

    args, client = managed
    rows = pa.table({"id": range(32)})
    lance.write_dataset(
        rows, namespace_client=client, table_id=["t"], max_rows_per_file=8
    )
    route = {"aws_region": "us-east-1", "aws_endpoint": "https://a.invalid"}
    describe = client.describe_table

    def on_demand(request: Any) -> Any:
        response = describe(request)
        vend = (
            request.get("vend_credentials")
            if isinstance(request, dict)
            else request.vend_credentials
        )
        # Ordinary opens never expose a route; only the explicit vending probe
        # does. Static caller credentials carry no expiry hint, so PyLance does
        # not force a refresh that would inject the route on its own.
        response.storage_options = (
            {**route, "aws_session_token": "new"} if vend else None
        )
        return response

    monkeypatch.setattr(client, "describe_table", on_demand)
    commit = Compaction.commit
    opened: list[dict[str, str]] = []

    def capture_commit(dataset: Any, *commit_args: Any, **commit_kwargs: Any) -> Any:
        opened.append(storage_route(dataset.initial_storage_options))
        return commit(dataset, *commit_args, **commit_kwargs)

    monkeypatch.setattr(Compaction, "commit", staticmethod(capture_commit))
    options = CompactionOptions(target_rows_per_fragment=32, num_threads=1)
    result = lr.compact_files(
        num_workers=1,
        storage_options={
            "aws_access_key_id": "id",
            "aws_secret_access_key": "secret",
        },
        compaction_options=options,
        **args,
    )
    assert result is not None and result.fragments_removed == 4
    assert opened
    # The commit must reopen the base snapshot through the same route the
    # workers used, not through the caller's route-less default endpoint.
    assert opened[0] == route
