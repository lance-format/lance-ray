"""Distributed compaction on tables whose namespace owns the version history."""

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
from lance.namespace import (
    DescribeTableRequest,
    DescribeTableVersionRequest,
    ListTableVersionsRequest,
    RestAdapter,
)
from lance.optimize import Compaction, CompactionOptions
from lance_ray import compaction, utils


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


def test_managed_compaction_plans_on_catalog_head(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client = managed
    rows = pa.table({"id": [0, 1]})
    original = lance.write_dataset(rows, namespace_client=client, table_id=["t"])
    registered = client.list_table_versions(ListTableVersionsRequest(id=["t"]))
    # Only v1 has been published. A URI append adds two small physical fragments.
    published = SimpleNamespace(
        namespace_id=client.namespace_id,
        describe_table=client.describe_table,
        list_table_versions=lambda request: registered,
        describe_table_version=client.describe_table_version,
    )
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: published)
    physical = lance.write_dataset(
        rows, original.uri, mode="append", max_rows_per_file=1
    )
    assert len(physical.get_fragments()) == 3
    assert lr.compact_files(num_workers=1, **args) is None
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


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
