"""Unit tests for how the datasink resolves a URI against a Lance namespace."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, Optional

import lance
import lance_namespace as ln
import lance_ray as lr
import pyarrow as pa
import pytest
import ray
from lance.commit import CommitConflictError
from lance.namespace import RestAdapter, RestNamespace
from lance_namespace import TableAlreadyExistsError, TableNotFoundError
from lance_ray import datasink, utils
from lance_ray.datasink import LanceDatasink
from lance_ray.utils import get_or_create_namespace

WriteMode = Literal["create", "append", "overwrite"]
ManagedTable = tuple[dict[str, Any], dict[str, Any]]

#: ``(location, storage_options)`` as returned by the namespace table calls.
TableInfo = tuple[Optional[str], Optional[dict[str, str]]]

TABLE_ID = ["sales", "orders"]


def test_managed_namespace_publishes_batch_and_staged_writes(tmp_path: Path) -> None:
    table_id = ["orders"]
    config = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    with RestAdapter("dir", config, port=0) as server:
        props = {
            "uri": f"http://127.0.0.1:{server.port}",
            "ops_metrics_enabled": "true",
        }
        args: dict[str, Any] = dict(
            namespace_impl="rest", namespace_properties=props, table_id=table_id
        )
        client = get_or_create_namespace("rest", props)
        assert isinstance(client, RestNamespace)

        def check(version: int, ids: list[int]) -> str:
            # The directory backend also discovers physical manifests. Check that
            # the writer actually registered each version through the REST API.
            assert (
                client.retrieve_ops_metrics().get("create_table_version", 0) == version
            )
            reader = ln.connect("rest", props)
            assert reader.describe_table(
                ln.DescribeTableRequest(id=table_id)
            ).managed_versioning
            ds = lance.dataset(namespace_client=reader, table_id=table_id)
            assert ds.version == version
            assert ds.to_table()["id"].to_pylist() == ids
            return ds.uri

        def write(mode: WriteMode, value: int) -> None:
            data = pa.table({"id": [value]})
            lr.write_lance(
                ray.data.from_arrow(data), schema=data.schema, mode=mode, **args
            )

        write("create", 1)
        uri = check(1, [1])
        write("append", 2)
        check(2, [1, 2])
        write("overwrite", 3)
        check(3, [3])
        data = pa.table({"id": [4]})
        ray.data.from_arrow(data).map_batches(
            lr.LanceFragmentWriter(uri, schema=data.schema, **args),
            batch_format="pyarrow",
        ).write_datasink(lr.LanceFragmentCommitter(mode="append", **args))
        check(4, [3, 4])


@pytest.mark.parametrize("staged", [False, True], ids=["batch", "staged"])
def test_managed_overwrite_keeps_fragment_field_ids(
    tmp_path: Path, staged: bool
) -> None:
    config = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    with RestAdapter("dir", config, port=0) as server:
        props = {"uri": f"http://127.0.0.1:{server.port}"}
        table_id = ["events"]
        client = ln.connect("rest", props)
        initial = pa.table({"a": [1], "b": [2], "c": [3]})
        ds = lance.write_dataset(initial, namespace_client=client, table_id=table_id)
        ds.drop_columns(["a"])
        data = pa.table({"b": [20], "c": [30]})
        args: dict[str, Any] = dict(
            namespace_impl="rest", namespace_properties=props, table_id=table_id
        )
        if staged:
            receipt = lr.LanceFragmentWriter(ds.uri, schema=data.schema, **args)(data)
            sink = lr.LanceFragmentCommitter(mode="overwrite", **args)
            sink.on_write_start()
            sink.on_write_complete([sink.write([receipt], None)])
        else:
            lr.write_lance(ray.data.from_arrow(data), mode="overwrite", **args)
        reader = lance.dataset(
            namespace_client=ln.connect("rest", props), table_id=table_id
        )
        assert reader.version == 3
        assert reader.to_table().equals(data)


@pytest.fixture
def managed_table(tmp_path: Path) -> ManagedTable:
    props = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    table_id = ["events"]
    return (
        dict(namespace_impl="dir", namespace_properties=props, table_id=table_id),
        dict(namespace_client=ln.connect("dir", props), table_id=table_id),
    )


@pytest.mark.parametrize("mode", ["create", "overwrite"])
@pytest.mark.parametrize("redirect", [True, False])
def test_managed_first_batch_checks_refreshed_storage(
    managed_table: ManagedTable,
    monkeypatch: pytest.MonkeyPatch,
    mode: WriteMode,
    redirect: bool,
) -> None:
    from lance import fragment
    from lance.namespace import DescribeTableRequest

    args, nsargs = managed_table
    route = {"base_7.tos_endpoint": "original"}
    sink = LanceDatasink(mode=mode, storage_options=route, **args)
    sink.on_write_start()
    client = get_or_create_namespace(
        args["namespace_impl"], args["namespace_properties"]
    )
    assert client is not None
    describe = client.describe_table
    write = fragment.write_fragments

    def vend(request: Any) -> Any:
        response = describe(request)
        if request.vend_credentials:
            response.storage_options = {"token": "new"}
            if redirect:
                response.storage_options["base_7.tos_endpoint"] = "other"
        return response

    def check_worker(*args: Any, **kwargs: Any) -> Any:
        response = kwargs["namespace_client"].describe_table(
            DescribeTableRequest(id=["events"], vend_credentials=True)
        )
        assert response.storage_options["token"] == "new"
        return write(*args, **kwargs)

    monkeypatch.setattr(client, "describe_table", vend)
    monkeypatch.setattr(fragment, "write_fragments", check_worker)
    data = pa.table({"id": [1]})
    if redirect:
        with pytest.raises(ValueError, match="storage route"):
            sink.write([data], None)
        versions = client.list_table_versions(
            ln.ListTableVersionsRequest(id=["events"])
        )
        assert not versions.versions
    else:
        sink.on_write_complete([sink.write([data], None)])
        assert lance.dataset(**nsargs).to_table().equals(data)


def test_first_version_target_distinguishes_file_servers() -> None:
    def target(uri: str) -> bytes:
        return utils.fragment_target(uri, ["events"], "rest", {}, None, None, None)

    first = "file://server-a/share/events.lance"
    second = "file://server-b/share/events.lance"
    assert target(first) != target(second)
    assert target(first) != target("/share/events.lance")
    assert target("file://localhost/share/events.lance") == target(
        "/share/events.lance"
    )


@pytest.mark.parametrize("staged", [False, True], ids=["batch", "staged"])
@pytest.mark.parametrize("change", ["drop", "metadata", "add"])
def test_managed_overwrite_uses_transaction_schema(
    managed_table: ManagedTable, staged: bool, change: str
) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1], "b": [2]})
    ds = lance.write_dataset(data, **nsargs)
    replacement = pa.table({"a": [10], "b": [20]})
    if change == "drop":
        replacement = replacement.select(["a"])
    elif change == "add":
        replacement = replacement.append_column("c", pa.array([30]))
    else:
        replacement = replacement.replace_schema_metadata({"source": "new"})
    if staged:
        writer = lr.LanceFragmentWriter(ds.uri, mode="overwrite", **args)
        committer = lr.LanceFragmentCommitter(mode="overwrite", **args)
        committer.on_write_start()
        committer.on_write_complete([committer.write([writer(replacement)], None)])
    else:
        sink = LanceDatasink(mode="overwrite", **args)
        sink.on_write_start()
        sink.on_write_complete([sink.write([replacement], None)])
    reader = lance.dataset(**nsargs)
    assert reader.version == 2
    assert reader.to_table().equals(replacement, check_metadata=True)


@pytest.mark.parametrize("staged", [False, True], ids=["batch", "staged"])
@pytest.mark.parametrize("change", ["order", "metadata", "none"])
def test_managed_first_version_checks_every_task_schema(
    managed_table: ManagedTable, staged: bool, change: str
) -> None:
    args, nsargs = managed_table
    sink_type = lr.LanceFragmentCommitter if staged else LanceDatasink
    sink = sink_type(mode="create", **args)
    sink.on_write_start()
    first = pa.table({"a": [1], "b": [2]})
    second = pa.table({"a": [10], "b": [20]})
    if change == "order":
        second = second.select(["b", "a"])
    elif change == "metadata":
        second = second.replace_schema_metadata({"source": "other"})
    tables = [first, second]
    if staged:
        writer = lr.LanceFragmentWriter(sink.dataset_uri, **args)
        tables = [writer(table) for table in tables]
    results = [sink.write([table], None) for table in tables]
    if change == "none":
        sink.on_write_complete(results)
        assert (
            lance.dataset(**nsargs).to_table().equals(pa.concat_tables([first, second]))
        )
    else:
        with pytest.raises(ValueError, match="different schemas"):
            sink.on_write_complete(results)
        versions = nsargs["namespace_client"].list_table_versions(
            ln.ListTableVersionsRequest(id=args["table_id"])
        )
        assert not versions.versions
        with pytest.raises(ValueError, match="was not found"):
            lance.dataset(sink.dataset_uri)


@pytest.mark.parametrize("stage_before", [False, True])
def test_managed_first_publication_cannot_replace_concurrent_writer(
    managed_table: ManagedTable, stage_before: bool
) -> None:
    args, nsargs = managed_table
    sink = lr.LanceFragmentCommitter(mode="overwrite", **args)
    data = pa.table({"b": [20]})
    if stage_before:
        receipt = lr.LanceFragmentWriter(sink.dataset_uri, **args)(data)
    ds = lance.write_dataset(pa.table({"a": [1], "b": [2]}), mode="overwrite", **nsargs)
    ds.drop_columns(["a"])
    sink.on_write_start()
    if stage_before:
        results = sink.write([receipt], None)
        with pytest.raises(OSError):
            sink.on_write_complete([results])
    else:
        # The new dataset has a sparse field ID for b.
        receipt = lr.LanceFragmentWriter(ds.uri, **args)(data)
        with pytest.raises(ValueError, match="after the managed table's first version"):
            sink.write([receipt], None)
    reader = lance.dataset(**nsargs)
    assert reader.version == 2
    assert reader.to_table().to_pylist() == [{"b": 2}]


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_managed_commit_rejects_incompatible_write_modes(
    managed_table: ManagedTable, mode: WriteMode
) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1], "b": [2]})
    ds = lance.write_dataset(data, **nsargs)
    writer = lr.LanceFragmentWriter(ds.uri, mode="overwrite", **args)
    sink = lr.LanceFragmentCommitter(mode=mode, **args)
    sink.on_write_start()
    receipts = [writer(data)]
    if mode == "overwrite":
        receipts.append(lr.LanceFragmentWriter(ds.uri, **args)(data))
    results = sink.write(receipts, None)
    with pytest.raises(ValueError, match="append|write modes"):
        sink.on_write_complete([results])
    assert lance.dataset(**nsargs).version == 1


@pytest.mark.parametrize(
    ("managed", "stage_first"), [(False, False), (True, False), (True, True)]
)
def test_writer_before_declaration(
    tmp_path: Path, managed_table: ManagedTable, managed: bool, stage_first: bool
) -> None:
    args, nsargs = managed_table
    if not managed:
        args["namespace_properties"] = {"root": str(tmp_path)}
        nsargs["namespace_client"] = ln.connect("dir", args["namespace_properties"])
    uri = (tmp_path / "events.lance").as_uri()
    writer = lr.LanceFragmentWriter(uri, **args)
    data = pa.table({"a": [1], "b": [2]})
    if stage_first:
        receipt = writer(data)
        nsargs["namespace_client"].declare_table(
            ln.DeclareTableRequest(id=args["table_id"], location=uri)
        )
        sink = lr.LanceFragmentCommitter(uri, mode="overwrite", **args)
    else:
        sink = lr.LanceFragmentCommitter(uri, mode="create", **args)
        receipt = writer(data)
    sink.on_write_start()
    sink.on_write_complete([sink.write([receipt], None)])
    assert lance.dataset(**nsargs).to_table().equals(data)


@pytest.mark.parametrize("same_base", [True, False])
def test_managed_create_binds_initial_bases(
    tmp_path: Path, managed_table: ManagedTable, same_base: bool
) -> None:
    args, nsargs = managed_table
    first = lance.DatasetBasePath((tmp_path / "first").as_uri(), name="archive", id=1)
    other = lance.DatasetBasePath((tmp_path / "other").as_uri(), name="archive", id=1)
    sink = lr.LanceFragmentCommitter(
        mode="create", initial_bases=[first if same_base else other], **args
    )
    sink.on_write_start()
    writer = lr.LanceFragmentWriter(
        sink.dataset_uri, initial_bases=[first], target_bases=["archive"], **args
    )
    data = pa.table({"a": [1]})
    receipt = writer(data)
    if same_base:
        sink.on_write_complete([sink.write([receipt], None)])
        assert lance.dataset(**nsargs).to_table().equals(data)
    else:
        with pytest.raises(ValueError, match="different managed table"):
            sink.write([receipt], None)
        with pytest.raises(ValueError, match="was not found"):
            lance.dataset(sink.dataset_uri)


@pytest.mark.parametrize("staged", [False, True], ids=["batch", "staged"])
@pytest.mark.parametrize(("base_id", "expected"), [(0, 2), (7, 7)])
def test_managed_create_targets_dataset_root(
    tmp_path: Path,
    managed_table: ManagedTable,
    staged: bool,
    base_id: int,
    expected: int,
) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1]})
    bases = [
        lance.DatasetBasePath(
            (tmp_path / "archive").as_uri(),
            name="archive",
            is_dataset_root=True,
            id=base_id,
        ),
        lance.DatasetBasePath((tmp_path / "extra").as_uri(), name="extra", id=1),
    ]
    args["initial_bases"] = bases
    if staged:
        sink = lr.LanceFragmentCommitter(mode="create", **args)
        sink.on_write_start()
        writer = lr.LanceFragmentWriter(
            sink.dataset_uri, target_bases=["archive"], **args
        )
        sink.on_write_complete([sink.write([writer(data)], None)])
    else:
        lr.write_lance(
            ray.data.from_arrow(data),
            mode="create",
            schema=data.schema,
            target_bases=["archive"],
            **args,
        )
    reader = lance.dataset(**nsargs)
    assert reader.to_table().equals(data)
    assert reader.get_fragments()[0].metadata.files[0].base_id == expected


@pytest.mark.parametrize(
    ("suffix", "writer_options", "commit_options"),
    [
        ("", {}, None),
        ("", {"aws_session_token": "old"}, None),
        (
            "/",
            {"aws_endpoint": "https://exact.invalid"},
            {"aws_endpoint": "https://exact.invalid"},
        ),
        ("", {"aws_session_token": "old"}, {"aws_session_token": "new"}),
        ("", {"hf_revision": "a"}, {"hf_revision": "b"}),
    ],
    ids=["empty", "credentials", "exact-uri", "rotated", "revision"],
)
def test_managed_create_checks_base_store_binding(
    tmp_path: Path,
    managed_table: ManagedTable,
    suffix: str,
    writer_options: dict[str, str],
    commit_options: Optional[dict[str, str]],
) -> None:
    args, nsargs = managed_table
    uri = (tmp_path / "archive").as_uri()
    binding = uri + suffix
    args["storage_options"] = {"base_1.aws_endpoint": "https://fallback.invalid"}
    sink = lr.LanceFragmentCommitter(
        mode="create",
        initial_bases=[lance.DatasetBasePath(uri, name="archive")],
        base_store_params={binding: commit_options}
        if commit_options is not None
        else None,
        **args,
    )
    sink.on_write_start()
    writer = lr.LanceFragmentWriter(
        sink.dataset_uri,
        initial_bases=[lance.DatasetBasePath(binding, name="archive")],
        target_bases=["archive"],
        base_store_params={binding: writer_options},
        **args,
    )
    data = pa.table({"a": [1]})
    receipt = writer(data)
    if suffix or commit_options is None or "hf_revision" in writer_options:
        with pytest.raises(ValueError, match="different managed table"):
            sink.write([receipt], None)
    else:
        sink.on_write_complete([sink.write([receipt], None)])
        assert lance.dataset(**nsargs).to_table().equals(data)


def test_managed_first_receipt_requires_managed_committer(
    tmp_path: Path, managed_table: ManagedTable
) -> None:
    args, _ = managed_table
    sink = lr.LanceFragmentCommitter(mode="create", **args)
    staged = lr.LanceFragmentWriter(sink.dataset_uri, **args)(pa.table({"a": [1]}))
    for uri in (sink.dataset_uri, (tmp_path / "other.lance").as_uri()):
        uri_sink = lr.LanceFragmentCommitter(uri, mode="create")
        uri_sink.on_write_start()
        with pytest.raises(ValueError, match="different managed table"):
            uri_sink.write([staged], None)


@pytest.mark.parametrize(
    ("option", "first", "second"),
    [
        ("aws_endpoint", "https://one.invalid", "https://two.invalid"),
        ("AWS_ENDPOINT_URL_S3", "https://one.invalid", "https://two.invalid"),
        ("aws_virtual_hosted_style_request", "true", "false"),
        ("aws_profile", "staging", "production"),
        ("google_base_url", "https://one.invalid", "https://two.invalid"),
        ("hf_revision", "a", "b"),
        ("base_1.revision", "a", "b"),
        ("azure_storage_use_emulator", "true", "false"),
    ],
)
def test_managed_stage_checks_storage_endpoint(
    managed_table: ManagedTable, option: str, first: str, second: str
) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1]})
    ds = lance.write_dataset(data, **nsargs)
    # PyLance prefers the service endpoint and canonical key spelling.
    # A shared fallback, even one inserted last, must not mask a difference.
    options = {"aws_endpoint": "https://fallback.invalid"}
    if option == "aws_endpoint":
        options = {"AWS_ENDPOINT": "https://fallback.invalid"}
    sink = lr.LanceFragmentCommitter(
        mode="append", storage_options={option: first, **options}, **args
    )
    sink.on_write_start()
    writer = lr.LanceFragmentWriter(
        ds.uri, storage_options={option: second, **options}, **args
    )
    with pytest.raises(ValueError, match="different managed table"):
        sink.write([writer(data)], None)
    assert lance.dataset(**nsargs).version == 1


@pytest.mark.parametrize("staged", [False, True])
@pytest.mark.parametrize(
    "change", ["rotate", "replace", "remove", "location", "policy"]
)
def test_managed_write_rechecks_registration(
    managed_table: ManagedTable,
    monkeypatch: pytest.MonkeyPatch,
    staged: bool,
    change: str,
) -> None:
    args, nsargs = managed_table
    data = pa.table({"id": [1]})
    ds = lance.write_dataset(data, **nsargs)
    client = get_or_create_namespace(
        args["namespace_impl"], args["namespace_properties"]
    )
    assert client is not None
    describe = client.describe_table
    options = {
        "base_7.aws_endpoint_url_s3": "https://a.invalid",
        "aws_session_token": "old",
    }
    ready = False

    def describe_current(request: Any) -> Any:
        response = describe(request)
        response.storage_options = dict(options)
        if ready and change == "location":
            response.location = ds.uri + "-moved"
        if ready and change == "policy":
            response.managed_versioning = False
        return response

    monkeypatch.setattr(client, "describe_table", describe_current)
    if staged:
        receipt = lr.LanceFragmentWriter(ds.uri, **args)(data)
        committer = lr.LanceFragmentCommitter(mode="append", **args)
        committer.on_write_start()
        results = committer.write([receipt], None)
        complete = committer.on_write_complete
    else:
        sink = LanceDatasink(mode="append", **args)
        sink.on_write_start()
        results = sink.write([data], None)
        complete = sink.on_write_complete
    ready = True
    options["aws_session_token"] = "new"
    if change == "replace":
        options["base_7.aws_endpoint_url_s3"] = "https://b.invalid"
    if change == "remove":
        del options["base_7.aws_endpoint_url_s3"]
    if change == "rotate":
        complete([results])
        assert lance.dataset(**nsargs).count_rows() == 2
    else:
        with pytest.raises(ValueError, match="managed table"):
            complete([results])
        assert lance.dataset(**nsargs).version == 1


def test_managed_create_allows_refreshed_credentials(
    managed_table: ManagedTable,
) -> None:
    args, nsargs = managed_table
    endpoint = "https://store.invalid"
    sink = lr.LanceFragmentCommitter(
        mode="create",
        storage_options={"aws_endpoint_url_s3": endpoint, "aws_session_token": "new"},
        **args,
    )
    sink.on_write_start()
    writer = lr.LanceFragmentWriter(
        sink.dataset_uri,
        storage_options={"aws_session_token": "old", "aws_endpoint_url_s3": endpoint},
        **args,
    )
    data = pa.table({"a": [1]})
    sink.on_write_complete([sink.write([writer(data)], None)])
    assert lance.dataset(**nsargs).to_table().equals(data)


@pytest.mark.parametrize("staged", [False, True], ids=["batch", "staged"])
@pytest.mark.parametrize("restore", ["before", "during", "never"])
@pytest.mark.parametrize("external", [False, True], ids=["data", "blob"])
def test_managed_overwrite_keeps_registered_base(
    tmp_path: Path,
    managed_table: ManagedTable,
    monkeypatch: pytest.MonkeyPatch,
    staged: bool,
    restore: str,
    external: bool,
) -> None:
    args, nsargs = managed_table
    original = pa.table({"id": [1]})
    ds = lance.write_dataset(original, data_storage_version="2.2", **nsargs)
    archive = tmp_path / "archive"
    archive.mkdir()
    ds.add_bases([lance.DatasetBasePath(archive.as_uri(), name="archive", id=7)])
    options: dict[str, Any] = dict(mode="overwrite", data_storage_version="2.2")
    if external:
        payload = archive / "payload"
        payload.write_bytes(b"external")
        replacement = pa.table(
            {"blob": lance.blob_array([lance.Blob.from_uri(payload.as_uri())])},
            schema=pa.schema([lance.blob_field("blob")]),
        )
    else:
        options["target_bases"] = ["archive"]
        replacement = pa.table({"id": [42]})
    if staged:
        writer = lr.LanceFragmentWriter(ds.uri, **options, **args)
        receipt = writer(replacement)
    else:
        batch = LanceDatasink(**options, **args)
        batch.on_write_start()
        results = batch.write([replacement], None)

    if restore == "before":
        lance.dataset(version=1, **nsargs).restore()
    elif restore == "during":
        commit = lance.LanceDataset.commit

        def restore_before_commit(*args: Any, **kwargs: Any) -> Any:
            lance.dataset(version=1, **nsargs).restore()
            return commit(*args, **kwargs)

        monkeypatch.setattr(
            lance.LanceDataset, "commit", staticmethod(restore_before_commit)
        )

    if staged:
        committer = lr.LanceFragmentCommitter(mode="overwrite", **args)
        committer.on_write_start()
        complete = committer.on_write_complete
        fragments = committer.write([receipt], None)
    else:
        complete = batch.on_write_complete
        fragments = results
    if restore == "never":
        complete([fragments])
    else:
        with pytest.raises(CommitConflictError):
            complete([fragments])
    reader = lance.dataset(**nsargs)
    assert reader.version == 3
    if restore != "never":
        assert reader.to_table().equals(original)
    elif external:
        assert reader.get_fragments()[0].metadata.files[0].base_id is None
        blob = reader.take_blobs("blob", indices=[0])[0]
        assert blob is not None
        with blob:
            assert blob.read() == b"external"
    else:
        assert reader.to_table().equals(replacement)


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("published", [False, True])
def test_managed_append_requires_published_history(
    managed_table: ManagedTable,
    monkeypatch: pytest.MonkeyPatch,
    published: bool,
    late: bool,
) -> None:
    args, nsargs = managed_table
    client = nsargs["namespace_client"]
    ds = lance.write_dataset(pa.table({"id": [1]}), **nsargs)
    submissions: list[Any] = []

    def publish(request: Any) -> Any:
        submissions.append(request)
        return client.create_table_version(request)

    if not published:
        registered = client.list_table_versions(
            ln.ListTableVersionsRequest(id=args["table_id"])
        )
        catalog = SimpleNamespace(
            namespace_id=client.namespace_id,
            describe_table=client.describe_table,
            list_table_versions=lambda request: registered,
            describe_table_version=client.describe_table_version,
            create_table_version=publish,
        )
        monkeypatch.setattr(utils, "get_or_create_namespace", lambda *args: catalog)
        monkeypatch.setattr(datasink, "get_or_create_namespace", lambda *args: catalog)
    sink = LanceDatasink(mode="append", **args)
    sink.on_write_start()
    results = sink.write([pa.table({"id": [3]})], None)

    def append() -> None:
        if published:
            lance.write_dataset(pa.table({"id": [2]}), mode="append", **nsargs)
        else:
            lance.write_dataset(pa.table({"id": [2]}), ds.uri, mode="append")

    if late:
        commit = lance.LanceDataset.commit

        def append_before_commit(*args: Any, **kwargs: Any) -> Any:
            append()
            return commit(*args, **kwargs)

        monkeypatch.setattr(
            lance.LanceDataset, "commit", staticmethod(append_before_commit)
        )
    else:
        append()
    if published:
        sink.on_write_complete([results])
        assert lance.dataset(**nsargs).to_table()["id"].to_pylist() == [1, 2, 3]
    else:
        # PyLance wraps a refusal inside the native commit as an unknown result.
        if late:
            with pytest.raises(OSError, match="unknown"):
                sink.on_write_complete([results])
        else:
            with pytest.raises(ValueError, match="unpublished"):
                sink.on_write_complete([results])
        assert not submissions
        assert lance.dataset(ds.uri).version == 2


def test_staged_append_rejects_recreated_table(managed_table: ManagedTable) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1], "b": [2]})
    ds = lance.write_dataset(data, **nsargs)
    receipt = lr.LanceFragmentWriter(ds.uri, **args)(data)
    nsargs["namespace_client"].drop_table(ln.DropTableRequest(id=args["table_id"]))
    replacement = data.select(["b", "a"])
    new = lance.write_dataset(replacement, **nsargs)
    assert new.uri == ds.uri and new.version == ds.version
    sink = lr.LanceFragmentCommitter(mode="append", **args)
    sink.on_write_start()
    results = sink.write([receipt], None)
    with pytest.raises(ValueError, match="different managed snapshot"):
        sink.on_write_complete([results])
    reader = lance.dataset(**nsargs)
    assert reader.version == 1
    assert reader.to_table().equals(replacement)


def test_managed_batch_rejects_recreation_before_commit(
    managed_table: ManagedTable,
) -> None:
    args, nsargs = managed_table
    data = pa.table({"a": [1]})
    lance.write_dataset(data, **nsargs)
    sink = LanceDatasink(mode="append", **args)
    sink.on_write_start()
    results = sink.write([data], None)
    nsargs["namespace_client"].drop_table(ln.DropTableRequest(id=args["table_id"]))
    lance.write_dataset(data, **nsargs)
    with pytest.raises(ValueError, match="different managed snapshot"):
        sink.on_write_complete([results])
    assert lance.dataset(**nsargs).to_table().equals(data)


@pytest.mark.parametrize("replace_fields", [False, True])
def test_staged_managed_overwrite_checks_field_identity(
    tmp_path: Path, replace_fields: bool
) -> None:
    props = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    namespace = ln.connect("dir", props)
    table_id = ["events"]
    nsargs: dict[str, Any] = dict(namespace_client=namespace, table_id=table_id)
    args: dict[str, Any] = dict(
        namespace_impl="dir", namespace_properties=props, table_id=table_id
    )
    data = pa.table({"b": [20], "c": [30]})
    ds = lance.write_dataset(data, **nsargs)
    original = ds.lance_schema
    receipt = lr.LanceFragmentWriter(ds.uri, schema=data.schema, **args)(data)
    if replace_fields:
        ds.add_columns(pa.table({"keep": [1]}))
        ds.drop_columns(["b", "c"])
        ds.add_columns(pa.table({"b": [200], "c": [300]}))
        ds.drop_columns(["keep"])
        assert ds.schema.equals(data.schema)
        assert ds.lance_schema != original
    else:
        lance.write_dataset(data, mode="append", **nsargs)
    committer = lr.LanceFragmentCommitter(mode="overwrite", **args)
    committer.on_write_start()
    fragments = committer.write([receipt], None)
    if replace_fields:
        with pytest.raises(ValueError, match="different Lance field identities"):
            committer.on_write_complete([fragments])
        assert lance.dataset(**nsargs).version == ds.version
        assert lance.dataset(**nsargs).to_table().to_pylist() == [{"b": 200, "c": 300}]
    else:
        committer.on_write_complete([fragments])
        assert lance.dataset(**nsargs).to_table().equals(data)


def test_managed_fragment_staging_uses_planned_schema(tmp_path: Path) -> None:
    properties = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    namespace = ln.connect("dir", properties)
    table_id = ["events"]
    data = pa.table({"id": [1]})
    ds = lance.write_dataset(data, namespace_client=namespace, table_id=table_id)
    args: dict[str, Any] = dict(
        namespace_impl="dir", namespace_properties=properties, table_id=table_id
    )
    sink = LanceDatasink(mode="append", **args)
    sink.on_write_start()
    writer = lr.LanceFragmentWriter(ds.uri, schema=data.schema, **args)
    # A later physical manifest has a schema incompatible with our pinned v1.
    lance.write_dataset(pa.table({"id": ["unpublished"]}), ds.uri, mode="overwrite")
    assert sink.read_version == 1
    assert len(sink.write([data], ctx=None)) == 1
    assert writer(data).num_rows == 1


@pytest.mark.parametrize(
    ("intervening_mode", "managed_writer"),
    [("append", True), ("overwrite", True), ("overwrite", False)],
)
def test_staged_append_uses_writer_read_version(
    tmp_path: Path, intervening_mode: str, managed_writer: bool
) -> None:
    props = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    namespace = ln.connect("dir", props)
    nsargs: dict[str, Any] = dict(namespace_client=namespace, table_id=["events"])
    args: dict[str, Any] = dict(
        namespace_impl="dir", namespace_properties=props, table_id=["events"]
    )
    data = pa.table({"a": [10], "b": [20]})
    ds = lance.write_dataset(data, **nsargs)
    writer_args = args if managed_writer else {}
    receipt = lr.LanceFragmentWriter(ds.uri, schema=data.schema, **writer_args)(data)
    replacement = data.select(["b", "a"]) if intervening_mode == "overwrite" else data
    lance.write_dataset(replacement, mode=intervening_mode, **nsargs)
    committer = lr.LanceFragmentCommitter(mode="append", **args)
    committer.on_write_start()
    if not managed_writer:
        # URI-only and persisted two-column receipts carry no snapshot.
        assert receipt.column_names == ["fragment", "schema"]
        with pytest.raises(ValueError, match="Restage.*namespace and table ID"):
            committer.write([receipt], None)
        assert lance.dataset(**nsargs).to_table().equals(replacement)
        return
    fragments = committer.write([receipt], None)
    if intervening_mode == "overwrite":
        # The new schema assigns the same field IDs to different names.
        with pytest.raises(OSError, match="(?i)conflict"):
            committer.on_write_complete([fragments])
        assert lance.dataset(**nsargs).version == 2
    else:
        committer.on_write_complete([fragments])
        assert lance.dataset(**nsargs).to_table().to_pylist() == data.to_pylist() * 3


def test_managed_predeclared_table_can_publish_first_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from lance.namespace import DirectoryNamespace

    props = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    namespace = ln.connect("dir", props)
    table_id = ["events"]
    uri = namespace.declare_table(ln.DeclareTableRequest(id=table_id)).location
    assert uri is not None
    describe = DirectoryNamespace.describe_table

    def unknown_status(
        self: DirectoryNamespace, request: ln.DescribeTableRequest
    ) -> ln.DescribeTableResponse:
        response = describe(self, request)
        response.is_only_declared = None
        return response

    monkeypatch.setattr(DirectoryNamespace, "describe_table", unknown_status)
    args: dict[str, Any] = dict(
        namespace_impl="dir", namespace_properties=props, table_id=table_id
    )
    data = pa.table({"id": [1]})
    receipt = lr.LanceFragmentWriter(uri, schema=data.schema, **args)(data)
    committer = lr.LanceFragmentCommitter(mode="overwrite", **args)
    committer.on_write_start()
    committer.on_write_complete([committer.write([receipt], None)])
    assert (
        lance.dataset(namespace_client=namespace, table_id=table_id)
        .to_table()
        .equals(data)
    )
    # Reusing the same receipt as an append would bind pre-v1 field IDs to
    # a schema the writer never saw.
    appender = lr.LanceFragmentCommitter(mode="append", **args)
    appender.on_write_start()
    with pytest.raises(ValueError, match="before the managed table's first version"):
        appender.write([receipt], None)


@pytest.mark.parametrize("existing", [False, True], ids=["not-declared", "other-uri"])
def test_managed_committer_rejects_unbound_fragments(
    tmp_path: Path, existing: bool
) -> None:
    properties = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    with RestAdapter("dir", properties, port=0) as server:
        props = {"uri": f"http://127.0.0.1:{server.port}"}
        client = ln.connect("rest", props)
        table_id = ["events"]
        args: dict[str, Any] = dict(
            namespace_impl="rest", namespace_properties=props, table_id=table_id
        )
        nsargs: dict[str, Any] = dict(namespace_client=client, table_id=table_id)
        data = pa.table({"a": [10], "b": [20]})
        first = data.select(["b", "a"])
        path = tmp_path / ("independent.lance" if existing else "events.lance")
        if existing:
            lance.write_dataset(first, **nsargs)
        receipt = lr.LanceFragmentWriter(str(path), schema=data.schema, **args)(data)
        if existing:
            # A distinct URI can still use this namespace for credentials.
            uri_sink = lr.LanceFragmentCommitter(uri=str(path), mode="create")
            uri_sink.on_write_start()
            uri_sink.on_write_complete([uri_sink.write([receipt], None)])
            assert lance.dataset(path).to_table().equals(data)
        else:
            client.declare_table(ln.DeclareTableRequest(id=table_id))
            lance.write_dataset(first, mode="overwrite", **nsargs)
        sink = lr.LanceFragmentCommitter(mode="append", **args)
        sink.on_write_start()
        message = "different managed table" if existing else "first version"
        with pytest.raises(ValueError, match=message):
            sink.write([receipt], None)
        reader = lance.dataset(**nsargs)
        assert reader.version == 1
        assert reader.to_table().equals(first)


class _NamespaceDouble:
    """Stand-in for ``LanceNamespace`` with an in-memory table registry.

    Mirrors the two contract details the datasink relies on: declaring a table
    registers it and fails when it is already registered, and
    ``deregister_table`` removes that registration without deleting data.
    """

    def __init__(
        self,
        *,
        describe: Optional[TableInfo] = None,
        describe_error: Optional[Exception] = None,
        declare: Optional[TableInfo] = None,
        echo_declare_location: bool = False,
        supports_declare: bool = True,
        deregister_error: Optional[Exception] = None,
    ) -> None:
        self.describe_requests: list[Any] = []
        self.declare_requests: list[Any] = []
        self.create_empty_requests: list[Any] = []
        self.deregister_requests: list[Any] = []
        self.registered: dict[tuple[str, ...], Optional[str]] = {}
        self._describe = describe
        self._describe_error = describe_error
        self._declare = declare
        self._echo_declare_location = echo_declare_location
        self._supports_declare = supports_declare
        self._deregister_error = deregister_error

    def _declared_info(self) -> TableInfo:
        if self._declare is not None:
            return self._declare
        assert self._echo_declare_location, "test did not configure a declared table"
        return None, None

    def _register(self, request: Any) -> SimpleNamespace:
        location, storage_options = self._declared_info()
        if self._echo_declare_location:
            location = request.location
        key = tuple(request.id)
        if key in self.registered:
            raise RuntimeError(f"TableAlreadyExistsError: {list(key)}")
        self.registered[key] = location
        return SimpleNamespace(location=location, storage_options=storage_options)

    def describe_table(self, request: Any) -> SimpleNamespace:
        self.describe_requests.append(request)
        if self._describe_error is not None:
            raise self._describe_error
        if self._describe is None:
            raise TableNotFoundError(f"Table {list(request.id)!r} not found")
        return SimpleNamespace(
            location=self._describe[0], storage_options=self._describe[1]
        )

    def declare_table(self, request: Any) -> SimpleNamespace:
        if not self._supports_declare:
            # Older namespace implementations do not expose declare_table at all.
            raise AttributeError("declare_table")
        self.declare_requests.append(request)
        return self._register(request)

    def create_empty_table(self, request: Any) -> SimpleNamespace:
        self.create_empty_requests.append(request)
        return self._register(request)

    def deregister_table(self, request: Any) -> SimpleNamespace:
        self.deregister_requests.append(request)
        if self._deregister_error is not None:
            raise self._deregister_error
        self.registered.pop(tuple(request.id), None)
        return SimpleNamespace(location=None)

    def drop_table(self, request: Any) -> SimpleNamespace:
        raise AssertionError("drop_table deletes data and must not be called")


def _install_namespace(
    monkeypatch: pytest.MonkeyPatch, namespace: _NamespaceDouble
) -> None:
    monkeypatch.setattr(
        "lance_ray.datasink.get_or_create_namespace",
        lambda _impl, _properties: namespace,
    )


def _make_sink(
    uri: Optional[str],
    mode: WriteMode,
    **kwargs: Any,
) -> LanceDatasink:
    return LanceDatasink(
        uri,
        table_id=TABLE_ID,
        mode=mode,
        namespace_impl="rest",
        namespace_properties={"uri": "http://127.0.0.1:9101/lance"},
        **kwargs,
    )


def test_create_declares_table_at_provided_uri(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller URI is the requested location, not a value to discard."""
    namespace = _NamespaceDouble(echo_declare_location=True)
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(
        "s3://bucket-a/orders.lance",
        "create",
        storage_options={"region": "us-east-1"},
    )

    assert sink.uri == "s3://bucket-a/orders.lance"
    assert sink.dataset_uri == "s3://bucket-a/orders.lance"
    assert sink.table_id == TABLE_ID
    assert len(namespace.declare_requests) == 1
    assert namespace.declare_requests[0].id == TABLE_ID
    assert namespace.declare_requests[0].location == "s3://bucket-a/orders.lance"
    assert len(namespace.describe_requests) == 1


def test_create_merges_namespace_storage_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(
        declare=("s3://bucket-a/orders.lance", {"access_key_id": "ns-ak"}),
    )
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(
        "s3://bucket-a/orders.lance",
        "create",
        storage_options={"region": "us-east-1"},
    )

    assert sink.storage_options == {
        "region": "us-east-1",
        "access_key_id": "ns-ak",
    }


def test_create_uses_provided_uri_when_namespace_omits_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The namespace protocol marks the declared location as optional."""
    namespace = _NamespaceDouble(declare=(None, None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("/tmp/orders.lance", "create")

    assert sink.uri == "/tmp/orders.lance"
    assert namespace.declare_requests[0].location == "/tmp/orders.lance"


@pytest.mark.parametrize(
    ("uri", "namespace_location"),
    [
        ("/tmp/orders.lance", "/tmp/orders.lance"),
        ("/tmp/orders.lance/", "/tmp/orders.lance"),
        ("/tmp/./orders.lance", "/tmp/orders.lance"),
        ("/tmp/orders.lance", "file:///tmp/orders.lance"),
        ("file:///tmp/orders.lance", "/tmp/orders.lance"),
        ("file:///tmp/orders.lance/", "file:///tmp/./orders.lance"),
        ("s3://bucket-a/orders.lance/", "s3://bucket-a/orders.lance"),
    ],
)
def test_create_accepts_equivalent_locations(
    monkeypatch: pytest.MonkeyPatch, uri: str, namespace_location: str
) -> None:
    """Equivalent spellings of one location are not a conflict."""
    namespace = _NamespaceDouble(declare=(namespace_location, None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(uri, "create")

    assert sink.uri == namespace_location
    assert namespace.deregister_requests == []
    assert tuple(TABLE_ID) in namespace.registered


@pytest.mark.parametrize(
    ("uri", "namespace_location"),
    [
        ("/tmp/orders.lance", "/tmp/other.lance"),
        ("s3://bucket-a/orders.lance", "s3://bucket-b/orders.lance"),
        ("file:///tmp/orders.lance", "/tmp/other.lance"),
        ("file://server-a/share/events.lance", "file://server-b/share/events.lance"),
        # Object-store keys are literal, so "." is data rather than navigation.
        ("s3://bucket-a/./orders.lance", "s3://bucket-a/orders.lance"),
    ],
)
def test_create_rejects_different_locations(
    monkeypatch: pytest.MonkeyPatch, uri: str, namespace_location: str
) -> None:
    """Writing away from the catalog entry would strand the written data."""
    namespace = _NamespaceDouble(declare=(namespace_location, None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="conflicts with the provided uri"):
        _make_sink(uri, "create")

    # A new table's location is only known after declare, so undo it without
    # deleting any data.
    assert namespace.registered == {}
    assert len(namespace.deregister_requests) == 1
    assert namespace.deregister_requests[0].id == TABLE_ID


def test_rejected_create_can_be_retried_without_uri(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected create leaves no catalog entry behind, so the retry works."""
    namespace = _NamespaceDouble(declare=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="Drop 'uri' to write to the namespace"):
        _make_sink("s3://bucket-a/orders.lance", "create")

    sink = _make_sink(None, "create")

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert namespace.registered == {tuple(TABLE_ID): "s3://bucket-b/orders.lance"}


def test_conflicting_create_reports_underegisterable_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed undo is reported instead of hiding the leftover entry."""
    namespace = _NamespaceDouble(
        declare=("s3://bucket-b/orders.lance", None),
        deregister_error=RuntimeError("access denied"),
    )
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="left registered"):
        _make_sink("s3://bucket-a/orders.lance", "create")

    assert tuple(TABLE_ID) in namespace.registered


def test_create_without_uri_uses_namespace_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(declare=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(None, "create")

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert namespace.declare_requests[0].location is None


def test_create_existing_table_fails_before_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Describe catches an existing table without creating more metadata."""
    namespace = _NamespaceDouble(describe=("s3://bucket-a/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(TableAlreadyExistsError, match="already exists"):
        _make_sink("s3://bucket-a/orders.lance", "create")

    assert namespace.declare_requests == []
    assert namespace.deregister_requests == []


def test_create_empty_table_fallback_without_uri(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The legacy fallback remains available when no location is requested."""
    namespace = _NamespaceDouble(declare=(None, None), supports_declare=False)
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(None, "create")

    assert sink.uri is None
    assert namespace.declare_requests == []
    assert len(namespace.create_empty_requests) == 1
    assert namespace.create_empty_requests[0].id == TABLE_ID


def test_create_empty_table_fallback_rejects_uri_before_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a location field, the requested location cannot be validated."""
    namespace = _NamespaceDouble(supports_declare=False)
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="cannot be validated before registration"):
        _make_sink("s3://bucket-a/orders.lance", "create")

    assert namespace.registered == {}
    assert namespace.create_empty_requests == []
    assert namespace.deregister_requests == []


def test_overwrite_keeps_registered_location(monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = _NamespaceDouble(
        describe=("s3://bucket-b/orders.lance", {"access_key_id": "ns-ak"}),
    )
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(None, "overwrite")

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert sink.storage_options == {"access_key_id": "ns-ak"}
    assert namespace.declare_requests == []
    assert namespace.create_empty_requests == []


def test_overwrite_accepts_uri_matching_registered_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(describe=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("s3://bucket-b/orders.lance", "overwrite")

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert len(namespace.describe_requests) == 1


def test_overwrite_accepts_uri_spelled_differently_than_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(describe=("/tmp/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("file:///tmp/./orders.lance", "overwrite")

    assert sink.uri == "/tmp/orders.lance"


def test_overwrite_rejects_uri_conflicting_with_registered_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(describe=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="conflicts with the provided uri"):
        _make_sink("s3://bucket-a/orders.lance", "overwrite")

    # Describing an existing table registered nothing, so there is nothing to undo.
    assert namespace.declare_requests == []
    assert namespace.deregister_requests == []


def test_overwrite_declares_at_uri_when_table_is_unregistered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(
        describe_error=TableNotFoundError("table not found"),
        echo_declare_location=True,
    )
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("s3://bucket-a/orders.lance", "overwrite")

    assert sink.uri == "s3://bucket-a/orders.lance"
    assert namespace.declare_requests[0].location == "s3://bucket-a/orders.lance"


def test_append_rejects_uri_with_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Append cannot retarget a registered table, so refuse instead of guessing."""
    namespace = _NamespaceDouble(describe=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="cannot provide both 'uri' and namespace"):
        _make_sink("s3://bucket-b/orders.lance", "append")

    assert namespace.describe_requests == []


def test_append_without_uri_uses_registered_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(
        describe=("s3://bucket-b/orders.lance", {"access_key_id": "ns-ak"}),
    )
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(None, "append", storage_options={"region": "us-east-1"})

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert sink.storage_options == {
        "region": "us-east-1",
        "access_key_id": "ns-ak",
    }


def test_uri_only_sink_skips_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = _NamespaceDouble(describe=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = LanceDatasink("/tmp/orders.lance", mode="create")

    assert sink.uri == "/tmp/orders.lance"
    assert sink.table_id is None
    assert namespace.describe_requests == []
    assert namespace.declare_requests == []
