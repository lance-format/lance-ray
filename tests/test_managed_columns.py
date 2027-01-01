"""Column backfills on tables whose namespace owns the version history."""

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
from unittest.mock import Mock

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import ray
from lance.commit import CommitConflictError
from lance.namespace import DescribeTableRequest, RestAdapter
from lance_ray import io, utils
from lance_ray.datasource import LanceDatasource
from ray.data import read_datasource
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
        client = utils.get_or_create_namespace("rest", props)
        original = lance.write_dataset(
            pa.table({"id": range(8)}),
            namespace_client=client,
            table_id=["t"],
            max_rows_per_file=4,
        )
        assert client is not None
        assert client.describe_table(DescribeTableRequest(id=["t"])).managed_versioning
        yield args, client, original


def _reader(args: dict[str, Any]) -> lance.LanceDataset:
    return lance.dataset(
        namespace_client=ln.connect("rest", args["namespace_properties"]),
        table_id=args["table_id"],
    )


def _row_input() -> ray.data.Dataset:
    return ray.data.from_arrow(
        pa.table(
            {"extra": [100, 101, 102, 103], "_rowaddr": pa.array(range(4), pa.uint64())}
        )
    )


@pytest.mark.parametrize(
    "api", ["add_columns", "add_columns_from", "merge_columns_from"]
)
def test_publish_managed_columns(managed: Any, api: str) -> None:
    args, client, original = managed
    if api == "add_columns_from":
        original.delete("id = 1")
    before = client.retrieve_ops_metrics()["create_table_version"]
    ids = [i for i in range(8) if api != "add_columns_from" or i != 1]
    if api == "add_columns":

        def transform(batch: pa.RecordBatch) -> pa.RecordBatch:
            return pa.record_batch({"extra": pc.add(batch["id"], 100)})

        lr.add_columns(transform=transform, read_columns=["id"], concurrency=2, **args)
    elif api == "add_columns_from":
        lr.add_columns_from(
            transform=lambda batch: {"extra": [v + 100 for v in batch["id"]]},
            read_columns=["id"],
            **args,
        )
    else:
        lr.merge_columns_from(ds=_row_input(), require_full_coverage=False, **args)

    assert client.retrieve_ops_metrics()["create_table_version"] == before + 1
    reader = _reader(args)
    expected = [i + 100 if api != "merge_columns_from" or i < 4 else None for i in ids]
    assert reader.to_table().equals(pa.table({"id": ids, "extra": expected}))


def test_backfill_keeps_namespace_provider_without_initial_options(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    describe = client.describe_table

    def vend(request: Any) -> Any:
        response = describe(request)
        # Native callbacks pass a dict; Python callers pass a request model.
        vending = (
            request["vend_credentials"]
            if isinstance(request, dict)
            else request.vend_credentials
        )
        # This catalog vends its cloud routing key only on demand.
        response.storage_options = (
            {"aws_region": "us-east-1", "token": "new"}
            if vending
            else {"token": "old", "expires_at_millis": "1"}
        )
        return response

    monkeypatch.setattr(client, "describe_table", vend)
    source = LanceDatasource(**args)
    assert source.lance_dataset.storage_options_accessor.has_provider()
    snapshot = source.fragment_snapshot
    worker = snapshot.open()
    assert worker.storage_options_accessor.has_provider()
    refreshed = worker.latest_storage_options()
    assert refreshed is not None
    assert refreshed["aws_region"] == "us-east-1"
    assert refreshed["token"] == "new"
    assert snapshot.open(for_commit=True).storage_options_accessor.has_provider()
    lr.add_columns(transform={"extra": "id + 1"}, concurrency=2, **args)
    assert _reader(args).to_table()["extra"].to_pylist() == list(range(1, 9))


@pytest.mark.parametrize("vending_open", [False, True])
def test_planning_merges_caller_and_catalog_routes(
    managed: Any, monkeypatch: pytest.MonkeyPatch, vending_open: bool
) -> None:
    args, client, _ = managed
    describe = client.describe_table
    catalog = {
        "aws_region": "us-east-1",
        "aws_endpoint": "https://a.invalid",
        "aws_session_token": "old",
    }

    def describe_with_route(request: Any) -> Any:
        if vending_open and not isinstance(request, dict):
            request.vend_credentials = True
        response = describe(request)
        response.storage_options = dict(catalog)
        return response

    monkeypatch.setattr(client, "describe_table", describe_with_route)
    snapshot = LanceDatasource(
        **args, storage_options={"allow_http": "true"}
    ).fragment_snapshot
    assert snapshot.open_route == {
        "aws_region": "us-east-1",
        "aws_endpoint": "https://a.invalid",
    }
    assert snapshot.route == {
        "allow_http": "true",
        "aws_region": "us-east-1",
        "aws_endpoint": "https://a.invalid",
    }

    catalog["aws_endpoint"] = "https://b.invalid"
    with pytest.raises(ValueError, match="storage route"):
        snapshot.open()


@pytest.mark.parametrize("vending_open", [False, True])
@pytest.mark.parametrize("change", ["rotate", "replace", "remove"])
def test_managed_worker_rechecks_storage_route(
    managed: Any, monkeypatch: pytest.MonkeyPatch, change: str, vending_open: bool
) -> None:
    args, client, _ = managed
    describe = client.describe_table
    options = {"aws_endpoint": "https://a.invalid", "aws_session_token": "old"}

    def describe_with_route(request: Any) -> Any:
        if vending_open and not isinstance(request, dict):
            # Upstream PyLance main also vends credentials on dataset opens.
            request.vend_credentials = True
        response = describe(request)
        response.storage_options = dict(options)
        return response

    monkeypatch.setattr(client, "describe_table", describe_with_route)
    snapshot = LanceDatasource(**args).fragment_snapshot
    assert snapshot.open_route == {"aws_endpoint": "https://a.invalid"}
    options["aws_session_token"] = "new"
    if change == "rotate":
        assert snapshot.open().count_rows() == 8
    else:
        if change == "replace":
            options["aws_endpoint"] = "https://b.invalid"
        else:
            del options["aws_endpoint"]
        with pytest.raises(ValueError, match="storage route"):
            snapshot.open()


def test_managed_merge_rejects_divergent_rebase(
    managed: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    args, client, original = managed
    describe = client.describe_table_version
    commit = lance.LanceDataset.commit
    alternate = None

    def resolve(request: Any) -> Any:
        version = request["version"] if isinstance(request, dict) else request.version
        if alternate is not None and version == 2:
            return alternate
        return describe(request)

    def delete_before_commit(*args: Any, **kwargs: Any) -> Any:
        nonlocal alternate
        original.delete("id = 1")
        alternate = describe(ln.DescribeTableVersionRequest(id=["t"], version=2))
        root = tmp_path / "t.lance"
        name = Path(alternate.version.manifest_path).name
        (root / "catalog").mkdir()
        (root / "_versions" / name).rename(root / "catalog" / name)
        alternate.version.manifest_path = alternate.version.manifest_path.replace(
            "/_versions/", "/catalog/"
        )
        lance.dataset(original.uri).update_config({"batch_size": "1000"})
        return commit(*args, **kwargs)

    monkeypatch.setattr(client, "describe_table_version", resolve)
    monkeypatch.setattr(
        lance.LanceDataset, "commit", staticmethod(delete_before_commit)
    )
    # The guard refuses the divergent rebase before publication; the caller
    # sees that ValueError, not PyLance's ambiguous unknown-commit OSError.
    with pytest.raises(ValueError, match="Catalog and storage disagree"):
        lr.add_columns(transform={"extra": "id + 1"}, concurrency=2, **args)
    assert client.retrieve_ops_metrics()["create_table_version"] == 2


@pytest.mark.parametrize("operation", ["read", "unpublished", "published"])
def test_managed_columns_require_published_history(
    managed: Any, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    args, client, original = managed
    if operation != "published":
        head = client.list_table_versions(ln.ListTableVersionsRequest(id=["t"]))
        monkeypatch.setattr(client, "list_table_versions", lambda request: head)
    if operation == "read":
        lance.write_dataset(pa.table({"id": [42]}), original.uri, mode="append")
        with pytest.raises(ValueError, match="published"):
            lr.read_lance(dataset_options={"version": 2}, **args).take_all()
        return

    commit = io._commit_columns

    def change_config(*args: Any, **kwargs: Any) -> None:
        target = original if operation == "published" else lance.dataset(original.uri)
        target.update_config({"batch_size": "1000"})
        commit(*args, **kwargs)

    monkeypatch.setattr(io, "_commit_columns", change_config)
    if operation == "unpublished":
        with pytest.raises(ValueError, match="unpublished"):
            lr.add_columns(transform={"extra": "id + 1"}, concurrency=2, **args)
        assert client.retrieve_ops_metrics()["create_table_version"] == 1
    else:
        lr.add_columns(transform={"extra": "id + 1"}, concurrency=2, **args)
        assert _reader(args).version == 3
        assert _reader(args).to_table()["extra"].to_pylist() == list(range(1, 9))


def test_managed_merge_does_not_replay_unknown_commit(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    calls = 0
    commit = lance.LanceDataset.commit

    def lose_response(*args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        commit(*args, **kwargs)
        raise OSError("lost commit response")

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(lose_response))
    with pytest.raises(OSError, match="lost commit response"):
        lr.merge_columns_from(ds=_row_input(), require_full_coverage=False, **args)
    assert calls == 1
    assert client.retrieve_ops_metrics()["create_table_version"] == 2
    assert (
        _reader(args).to_table()["extra"].to_pylist()
        == [100, 101, 102, 103] + [None] * 4
    )


@pytest.fixture
def divergent_tags(managed: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    args, client, original = managed
    dev = original.create_branch("dev")
    dev.insert(pa.table({"id": [90]}))
    main = lance.write_dataset(
        pa.table({"id": [80]}), mode="append", namespace_client=client, table_id=["t"]
    )
    main.tags.create("release", main.version)
    assert main.version == dev.version == 2
    # The directory backend normally shares tags with storage. Model a
    # catalog that independently points the same name at dev.
    resolve = Mock(return_value=ln.GetTableTagVersionResponse(branch="dev", version=2))
    monkeypatch.setattr(client, "get_table_tag_version", resolve)
    return args, client, main, dev, resolve


def test_tagged_replay_stays_on_catalog_branch(divergent_tags: Any) -> None:
    args, _, main, dev, _ = divergent_tags
    dev.update_config({"batch_size": "1000"})
    assert dev.version == 3
    lr.add_columns(
        transform={"extra": "id + 100"}, read_version="release", concurrency=2, **args
    )
    reader = _reader(args)
    assert reader.version == main.version == 2
    result = reader.checkout_version(("dev", None))
    assert result.version == 4
    assert result.to_table()["extra"].to_pylist() == [*range(100, 108), 190]


@pytest.mark.parametrize("redirect", [True, False])
@pytest.mark.parametrize("tag", ["chosen", None])
def test_unmanaged_commit_checks_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, redirect: bool, tag: str | None
) -> None:
    props = {"root": str(tmp_path)}
    client = utils.get_or_create_namespace("dir", props)
    assert client is not None
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    ds.tags.create("chosen", 1)
    describe = client.describe_table
    commit = lance.LanceDataset.commit

    def vend(request: Any) -> Any:
        response = describe(request)
        vending = (
            request["vend_credentials"]
            if isinstance(request, dict)
            else request.vend_credentials
        )
        if vending:
            response.storage_options = {"token": "new"}
            if redirect:
                response.storage_options["oss_endpoint"] = "other"
        return response

    def check_destination(
        destination: lance.LanceDataset, *args: Any, **kwargs: Any
    ) -> Any:
        assert destination._namespace_client is not None
        refreshed = destination.latest_storage_options()
        assert refreshed is not None
        assert refreshed["token"] == "new"
        return commit(destination, *args, **kwargs)

    monkeypatch.setattr(client, "describe_table", vend)
    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(check_destination))

    def backfill() -> None:
        lr.add_columns(
            namespace_impl="dir",
            namespace_properties=props,
            table_id=["t"],
            transform={"extra": "id + 100"},
            read_version=tag,
            concurrency=1,
            storage_options={
                "oss_endpoint": "original",
                "token": "old",
                "expires_at_millis": "1",
            },
        )

    if redirect:
        with pytest.raises(
            OSError, match="Credential refresh changed the planned storage route"
        ):
            backfill()
        assert lance.dataset(ds.uri).version == 1
    else:
        backfill()
        assert lance.dataset(ds.uri).to_table()["extra"].to_pylist() == [101]


@pytest.mark.parametrize("worker", [False, True])
@pytest.mark.parametrize("redirect", [False, True])
def test_untagged_refresh_checks_storage_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, worker: bool, redirect: bool
) -> None:
    props = {"root": str(tmp_path)}
    client = ln.connect("dir", props)
    lance.write_dataset(pa.table({"id": [1]}), namespace_client=client, table_id=["t"])

    def vend(request: Any) -> Any:
        response = client.describe_table(request)
        if isinstance(request, dict) and request.get("vend_credentials"):
            response.storage_options = {"token": "new"}
            if redirect:
                response.storage_options["oss_endpoint"] = "other"
        else:
            response.storage_options = {
                "oss_endpoint": "original",
                "expires_at_millis": "1",
            }
        return response

    proxy = SimpleNamespace(namespace_id=client.namespace_id, describe_table=vend)
    monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: proxy)
    source = LanceDatasource(
        namespace_impl="dir", namespace_properties=props, table_id=["t"]
    )
    handle = source.fragment_snapshot.open() if worker else source.lance_dataset
    if redirect:
        with pytest.raises(OSError, match="storage route"):
            handle.latest_storage_options()
    else:
        refreshed = handle.latest_storage_options()
        assert refreshed is not None and refreshed["token"] == "new"


def test_unmanaged_tag_worker_binds_storage_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    props = {"root": str(tmp_path)}
    client = utils.get_or_create_namespace("dir", props)
    assert client is not None
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    ds.tags.create("chosen", 1)
    describe = client.describe_table
    options = {"aws_endpoint": "https://a.invalid", "aws_session_token": "old"}

    def describe_with_route(request: Any) -> Any:
        response = describe(request)
        response.storage_options = dict(options)
        return response

    monkeypatch.setattr(client, "describe_table", describe_with_route)
    snapshot = LanceDatasource(
        namespace_impl="dir",
        namespace_properties=props,
        table_id=["t"],
        dataset_options={"version": "chosen"},
    ).fragment_snapshot
    assert not snapshot.managed_versioning
    options["aws_session_token"] = "new"
    assert snapshot.open().count_rows() == 1
    del options["aws_endpoint"]
    with pytest.raises(ValueError, match="storage route"):
        snapshot.open()


@pytest.mark.parametrize("tag", ["catalog_only", "release"])
def test_read_managed_rest_tag(divergent_tags: Any, tag: str) -> None:
    args, _, _, _, resolve = divergent_tags
    rows = lr.read_lance(dataset_options={"version": tag}, **args)
    assert sorted(row["id"] for row in rows.take_all()) == [*range(8), 90]
    resolve.assert_called_once_with(ln.GetTableTagVersionRequest(id=["t"], tag=tag))


@pytest.mark.parametrize(
    "api", ["add_columns", "add_columns_from", "merge_columns_from"]
)
def test_managed_rest_tag_backfills_catalog_branch(
    divergent_tags: Any, api: str
) -> None:
    args, client, main, dev, resolve = divergent_tags
    args = dict(args, read_version="release")
    before = client.retrieve_ops_metrics()["create_table_version"]
    if api == "add_columns":
        lr.add_columns(transform={"extra": "id + 100"}, concurrency=2, **args)
    elif api == "add_columns_from":
        lr.add_columns_from(
            transform=lambda batch: {"extra": [v + 100 for v in batch["id"]]},
            read_columns=["id"],
            **args,
        )
    else:
        source = dev.to_table(with_row_address=True)
        assert source["_rowaddr"].equals(
            main.to_table(with_row_address=True)["_rowaddr"]
        )
        ds = ray.data.from_arrow(
            pa.table(
                {"_rowaddr": source["_rowaddr"], "extra": pc.add(source["id"], 100)}
            )
        )
        lr.merge_columns_from(ds=ds, **args)

    root = _reader(args)
    assert root.version == 2
    assert root.to_table().equals(main.to_table())
    physical = root.tags.get("release")
    assert (physical["branch"], physical["version"]) == (None, 2)
    result = root.checkout_version(("dev", None))
    assert result.version == 3
    ids = [*range(8), 90]
    assert result.to_table().equals(
        pa.table({"id": ids, "extra": [i + 100 for i in ids]})
    )
    assert root.checkout_version(("dev", 2)).to_table().equals(dev.to_table())
    resolve.assert_called_once_with(
        ln.GetTableTagVersionRequest(id=["t"], tag="release")
    )
    assert client.retrieve_ops_metrics()["create_table_version"] == before + 1


@pytest.mark.parametrize("error", [ln.PermissionDeniedError, OSError])
def test_managed_rest_tag_error_does_not_fall_back(
    managed: Any, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    args, client, original = managed
    original.tags.create("release", original.version)

    monkeypatch.setattr(
        client, "get_table_tag_version", Mock(side_effect=error("tag lookup failed"))
    )
    with pytest.raises(error, match="tag lookup failed"):
        lr.add_columns(transform={"extra": "id + 100"}, read_version="release", **args)
    assert client.retrieve_ops_metrics()["create_table_version"] == 1


def test_managed_add_from_keeps_branch_when_tag_moves(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, original = managed
    branch = original.create_branch("features")
    branch.insert(pa.table({"id": [90]}))
    main = lance.write_dataset(
        pa.table({"id": [80]}), mode="append", namespace_client=client, table_id=["t"]
    )
    main.tags.create("chosen", ("features", branch.version))

    def move_tag(*args: Any, **kwargs: Any) -> Any:
        main.tags.update("chosen", main.version)
        return read_datasource(*args, **kwargs)

    monkeypatch.setattr(io, "read_datasource", move_tag)
    lr.add_columns_from(
        transform=lambda batch: {"extra": [v + 100 for v in batch["id"]]},
        read_columns=["id"],
        read_version="chosen",
        **args,
    )
    root = _reader(args)
    assert client.retrieve_ops_metrics()["get_table_tag_version"] == 1
    assert root.to_table().equals(pa.table({"id": [*range(8), 80]}))
    ids = [*range(8), 90]
    assert (
        root.checkout_version(("features", None))
        .to_table()
        .equals(pa.table({"id": ids, "extra": [v + 100 for v in ids]}))
    )


def test_read_task_rejects_recreated_tag_branch(tmp_path: Path) -> None:
    main = lance.write_dataset(pa.table({"id": [1]}), tmp_path)
    dev = main.create_branch("dev")
    dev.insert(pa.table({"id": [90]}))
    main.tags.create("release", ("dev", dev.version))
    source = LanceDatasource(main.uri, dataset_options={"version": "release"})
    tasks = source.get_read_tasks(1)
    main.tags.update("release", main.version)
    main.branches.delete("dev")
    replacement = main.create_branch("dev")
    replacement.insert(pa.table({"id": [80]}))
    assert replacement.version == dev.version
    with pytest.raises(ValueError, match="branch snapshot"):
        list(tasks[0]())
    assert replacement.to_table()["id"].to_pylist() == [1, 80]


def test_managed_columns_reject_replacement_during_open(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    rows = pa.table({"id": range(100, 108)})
    lance.write_dataset(
        rows, namespace_client=client, table_id=["replacement"], max_rows_per_file=4
    )
    read = lance.LanceDataset.read_transaction

    def replace_during_open(dataset: lance.LanceDataset, version: int) -> Any:
        monkeypatch.setattr(lance.LanceDataset, "read_transaction", read)
        copytree(
            tmp_path / "replacement.lance", tmp_path / "t.lance", dirs_exist_ok=True
        )
        # Read the new transaction without reusing the old manifest length.
        return read(lance.dataset(dataset.uri, version=version), version)

    monkeypatch.setattr(lance.LanceDataset, "read_transaction", replace_during_open)
    with pytest.raises((ValueError, RuntimeError), match="snapshot"):
        lr.add_columns_from(
            transform=lambda batch: {"copied": batch["id"]}, read_columns=["id"], **args
        )
    reader = _reader(args)
    assert reader.version == 1
    assert reader.to_table().equals(rows)


def test_managed_columns_reject_recreated_table(
    managed: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    rows = pa.table({"id": [100]})
    lance.write_dataset(rows, namespace_client=client, table_id=["replacement"])
    join: Any = Pool.join

    def replace_after_staging(pool: Any) -> None:
        join(pool)
        copytree(
            tmp_path / "replacement.lance", tmp_path / "t.lance", dirs_exist_ok=True
        )

    monkeypatch.setattr(Pool, "join", replace_after_staging)
    with pytest.raises(ValueError, match="snapshot"):
        lr.add_columns(transform={"extra": "id + 1"}, concurrency=2, **args)
    reader = _reader(args)
    assert reader.version == 1
    assert reader.to_table().equals(rows)


def test_managed_merge_preserves_concurrent_delete(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, _, _ = managed
    commit = lance.LanceDataset.commit
    calls = 0

    def delete_before_commit(*commit_args: Any, **commit_kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            _reader(args).delete("id = 1")
        return commit(*commit_args, **commit_kwargs)

    monkeypatch.setattr(
        lance.LanceDataset, "commit", staticmethod(delete_before_commit)
    )
    with pytest.raises(OSError, match="(?i)conflict"):
        lr.merge_columns_from(ds=_row_input(), require_full_coverage=False, **args)
    assert calls == 1
    assert _reader(args).to_table().equals(pa.table({"id": [0, 2, 3, 4, 5, 6, 7]}))


@pytest.mark.parametrize("named", [False, True], ids=["uri", "namespace"])
def test_branch_location_column_workers_follow_tag_to_main(
    tmp_path: Path, named: bool
) -> None:
    main = lance.write_dataset(pa.table({"id": [10]}), tmp_path / "t")
    branch = main.create_branch("features")
    branch.insert(pa.table({"id": [90]}))
    main.insert(pa.table({"id": [80]}))
    main.tags.create("chosen", main.version)
    args: dict[str, Any] = {"uri": branch.uri}
    if named:
        props = {
            "root": str(tmp_path),
            "manifest_enabled": "true",
            "dir_listing_enabled": "false",
        }
        client = ln.connect("dir", props)
        client.register_table(
            ln.RegisterTableRequest(id=["alias"], location="t/tree/features")
        )
        args = dict(
            namespace_impl="dir", namespace_properties=props, table_id=["alias"]
        )
    lr.add_columns(
        transform={"extra": "id + 100"}, read_version="chosen", concurrency=2, **args
    )
    assert (
        lance.dataset(main.uri)
        .to_table()
        .equals(pa.table({"id": [10, 80], "extra": [110, 180]}))
    )
    assert lance.dataset(branch.uri).to_table().equals(pa.table({"id": [10, 90]}))


@pytest.mark.parametrize("failure", ["transient", "concurrent_delete"])
def test_branch_uri_merge_retry_preserves_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    main = lance.write_dataset(pa.table({"id": range(4)}), tmp_path / "t")
    branch = main.create_branch("features")
    branch.insert(pa.table({"id": [90]}))
    main.insert(pa.table({"id": [80]}))
    commit = lance.LanceDataset.commit
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            if failure == "transient":
                raise OSError("transient failure before commit")
            lance.dataset(branch.uri).delete("id = 1")
        return commit(*args, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(fail_once))
    monkeypatch.setattr(io, "_COMMIT_RETRY_DELAY_S", 0)

    def merge() -> None:
        lr.merge_columns_from(branch.uri, ds=_row_input(), require_full_coverage=False)

    if failure == "concurrent_delete":
        with pytest.raises(OSError, match="(?i)conflict"):
            merge()
        assert attempts == 1
        expected = pa.table({"id": [0, 2, 3, 90]})
    else:
        merge()
        assert attempts == 2
        expected = pa.table(
            {"id": [0, 1, 2, 3, 90], "extra": [100, 101, 102, 103, None]}
        )
    assert lance.dataset(main.uri).to_table().equals(pa.table({"id": [0, 1, 2, 3, 80]}))
    assert lance.dataset(branch.uri).to_table().equals(expected)


def test_managed_main_tag_passes_none_branch_to_version_rpcs(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, original = managed
    original.tags.create("release", original.version)
    branches: list[Any] = []
    list_versions = client.list_table_versions
    describe_version = client.describe_table_version

    def branch_of(request: Any) -> Any:
        if isinstance(request, dict):
            return request.get("branch")
        return getattr(request, "branch", None)

    def record_list(request: Any) -> Any:
        branches.append(branch_of(request))
        return list_versions(request)

    def record_describe(request: Any) -> Any:
        branches.append(branch_of(request))
        return describe_version(request)

    monkeypatch.setattr(client, "list_table_versions", record_list)
    monkeypatch.setattr(client, "describe_table_version", record_describe)
    lr.add_columns(
        transform={"extra": "id + 1"}, read_version="release", concurrency=2, **args
    )
    # A main-branch tag checks out as "main" but the namespace API omits branch.
    assert branches
    assert set(branches) == {None}
    assert _reader(args).to_table()["extra"].to_pylist() == list(range(1, 9))


def test_non_rest_managed_tag_resolves_through_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    props = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    client = utils.get_or_create_namespace("dir", props)
    assert client is not None
    ds = lance.write_dataset(
        pa.table({"id": range(4)}), namespace_client=client, table_id=["t"]
    )
    assert ds._namespace_client_managed_versioning
    ds.tags.create("release", 1)
    resolve = Mock(return_value=ln.GetTableTagVersionResponse(branch=None, version=1))
    monkeypatch.setattr(client, "get_table_tag_version", resolve, raising=False)
    rows = lr.read_lance(
        namespace_impl="dir",
        namespace_properties=props,
        table_id=["t"],
        dataset_options={"version": "release"},
    )
    assert [row["id"] for row in rows.take_all()] == list(range(4))
    # A managed non-REST namespace must not fall back to object-storage tags.
    resolve.assert_called_once_with(
        ln.GetTableTagVersionRequest(id=["t"], tag="release")
    )


def test_uri_namespace_without_table_id_opens_tagged_workers(tmp_path: Path) -> None:
    props = {"root": str(tmp_path)}
    client = utils.get_or_create_namespace("dir", props)
    assert client is not None
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    ds.tags.create("chosen", 1)
    # validate_uri_or_namespace allows uri with namespace_impl and no table_id.
    lr.add_columns(
        uri=ds.uri,
        namespace_impl="dir",
        namespace_properties=props,
        transform={"extra": "id + 100"},
        read_version="chosen",
        concurrency=2,
    )
    assert lance.dataset(ds.uri).to_table()["extra"].to_pylist() == [101]


def _retry_snapshot(dataset: lance.LanceDataset) -> Any:
    from lance_ray.datasource import _FragmentSnapshot

    return _FragmentSnapshot(
        dataset.uri,
        1,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        False,
        None,
    )


def test_commit_columns_retries_historical_read_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ds = lance.write_dataset(pa.table({"id": range(4)}), tmp_path / "t")
    ds.update_config({"batch_size": "1000"})
    assert ds.latest_version == 2
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("transient commit failure")

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(fail_once))
    monkeypatch.setattr(io, "_COMMIT_RETRY_DELAY_S", 0)
    snapshot = _retry_snapshot(ds)
    io._commit_columns(ds, Mock(), snapshot, retry=True)
    # The head never moved, so a historical read_version stays retryable.
    assert attempts == 2


def test_commit_columns_probe_failure_keeps_original_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import PropertyMock

    ds = lance.write_dataset(pa.table({"id": range(4)}), tmp_path / "t")

    def fail(*args: Any, **kwargs: Any) -> None:
        raise OSError("transient commit failure")

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(fail))
    monkeypatch.setattr(io, "_COMMIT_RETRY_DELAY_S", 0)
    monkeypatch.setattr(
        lance.LanceDataset,
        "latest_version",
        PropertyMock(side_effect=[2, OSError("probe failed"), OSError("probe failed")]),
    )
    with pytest.raises(OSError, match="transient commit failure"):
        io._commit_columns(ds, Mock(), _retry_snapshot(ds), retry=True)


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
            pa.table({"id": [1, 2]}), namespace_client=client, table_id=["t"]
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
def _worker_refresh(snapshot: Any) -> dict[str, Any]:
    options: dict[str, Any] = snapshot.open().latest_storage_options()
    return options


def test_worker_open_enforces_route_over_wire(routed_rest: Any) -> None:
    args, state = routed_rest
    source = LanceDatasource(**args)
    assert source.fragment_snapshot.route == {"aws_region": "us-east-1"}
    assert [row["id"] for row in lr.read_lance(**args).take_all()] == [1, 2]
    state["open"]["aws_region"] = "us-west-2"
    with pytest.raises(Exception, match="The managed snapshot storage route changed"):
        read_datasource(source).take_all()


def test_add_columns_worker_enforces_route_over_wire(
    routed_rest: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, state = routed_rest
    map_async = Pool.map_async

    def redirect_before_workers(
        self: Any, func: Any, iterable: Any, *rest: Any, **kwargs: Any
    ) -> Any:
        state["open"]["aws_region"] = "us-west-2"
        return map_async(self, func, iterable, *rest, **kwargs)

    monkeypatch.setattr(Pool, "map_async", redirect_before_workers)
    with pytest.raises(Exception, match="The managed snapshot storage route changed"):
        lr.add_columns(transform={"extra": "id + 100"}, concurrency=1, **args)


def test_worker_refresh_enforces_route_over_wire(routed_rest: Any) -> None:
    args, state = routed_rest
    snapshot = LanceDatasource(**args).fragment_snapshot
    refreshed = ray.get(_worker_refresh.remote(snapshot))
    assert refreshed["token"] == "new"
    assert refreshed["aws_region"] == "us-east-1"
    state["vend"]["aws_endpoint"] = "https://redirected.invalid"
    with pytest.raises(
        Exception, match="Credential refresh changed the planned storage route"
    ):
        ray.get(_worker_refresh.remote(snapshot))


def test_planning_route_syncs_driver_refresh(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    describe = client.describe_table
    vended = {"aws_region": "us-east-1", "token": "new", "expires_at_millis": "1"}

    def respond(request: Any) -> Any:
        response = describe(request)
        vending = (
            request["vend_credentials"]
            if isinstance(request, dict)
            else request.vend_credentials
        )
        response.storage_options = (
            dict(vended)
            if vending
            else {"allow_http": "true", "token": "old", "expires_at_millis": "1"}
        )
        return response

    monkeypatch.setattr(client, "describe_table", respond)
    source = LanceDatasource(**args, storage_options={"allow_http": "true"})
    snapshot = source.fragment_snapshot
    handle = source.lance_dataset
    assert snapshot.route == {"allow_http": "true", "aws_region": "us-east-1"}
    guard = handle._namespace_client
    assert guard is not None
    assert guard.pinned_route == snapshot.route
    refreshed = handle.latest_storage_options()
    assert refreshed is not None
    assert refreshed["token"] == "new"
    vended["aws_endpoint"] = "https://b.invalid"
    with pytest.raises(
        Exception, match="Credential refresh changed the planned storage route"
    ):
        handle.latest_storage_options()


def test_catalog_override_of_case_variant_caller_key(
    managed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, client, _ = managed
    describe = client.describe_table

    def respond(request: Any) -> Any:
        response = describe(request)
        response.storage_options = {"aws_region": "us-west-2", "token": "old"}
        return response

    monkeypatch.setattr(client, "describe_table", respond)
    handle = LanceDatasource(
        **args, storage_options={"AWS_REGION": "us-east-1"}
    ).lance_dataset
    options = {
        **(handle.initial_storage_options or {}),
        **(handle._storage_options or {}),
    }
    regions = [key for key in options if key.lower() == "aws_region"]
    assert regions
    assert {options[key] for key in regions} == {"us-west-2"}


@pytest.mark.parametrize(
    ("failure", "expected", "message"),
    [
        ("unknown", ValueError, "guard refused"),
        ("conflict", CommitConflictError, "conflict"),
        ("storage", OSError, "storage write failed"),
    ],
)
def test_commit_columns_unwraps_only_unknown_commit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    expected: type[Exception],
    message: str,
) -> None:
    ds = lance.write_dataset(pa.table({"id": range(4)}), tmp_path / "t")
    error = {
        "unknown": OSError(
            "Commit result for version 2 is unknown: the commit may "
            "or may not have been applied"
        ),
        "conflict": CommitConflictError("conflict"),
        "storage": OSError("storage write failed"),
    }[failure]

    def fail(*args: Any, **kwargs: Any) -> None:
        raise error

    monkeypatch.setattr(lance.LanceDataset, "commit", staticmethod(fail))
    destination: Any = SimpleNamespace(
        _namespace_client=SimpleNamespace(error=ValueError("guard refused"))
    )
    with pytest.raises(expected, match=message):
        io._commit_columns(destination, Mock(), _retry_snapshot(ds))
