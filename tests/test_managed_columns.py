"""Column backfills on tables whose namespace owns the version history."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import ray
from lance.namespace import DescribeTableRequest, RestAdapter
from lance_ray import io, utils
from ray.data import read_datasource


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
