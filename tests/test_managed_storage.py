"""Exercise PyLance's native credential refresh with scoped storage options."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import lance
import lance_namespace as ln
import pyarrow as pa
import pytest
from lance.namespace import DescribeTableRequest
from lance_ray._managed import (
    _CommitNamespace,
    _WorkerNamespace,
    dataset_open,
    guard_publication,
    guard_worker,
    storage_route,
)


@pytest.mark.parametrize("repeat_shared", [True, False])
def test_worker_refresh_preserves_base_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, repeat_shared: bool
) -> None:
    client = ln.connect("dir", {"root": str(tmp_path)})
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    route = {"tos_endpoint": "shared", "base_7.tos_endpoint": "separate"}
    options = {**route, "token": "old", "expires_at_millis": "1"}
    reply = client.describe_table(DescribeTableRequest(id=["t"]))
    reply.storage_options = {"token": "new"}
    if repeat_shared:
        reply.storage_options["tos_endpoint"] = "shared"

    def vend(request: Any) -> Any:
        assert request["vend_credentials"]
        return reply

    monkeypatch.setattr(client, "describe_table", vend)
    namespace = guard_worker({"namespace_client": client, "table_id": ["t"]}, options)
    worker = lance.LanceDataset(ds.uri, storage_options=options, **namespace)
    # PyLance scopes the refreshed map independently for each base. Repeating
    # the shared endpoint alone would redirect base 7 to the primary store.
    assert worker.latest_storage_options() == {**route, "token": "new"}
    assert "base_7.tos_endpoint" not in (reply.storage_options or {})


def test_storage_route_covers_proxy_tls_and_routing_keys() -> None:
    options = {
        "proxy_url": "http://proxy",
        "proxy_excludes": "a,b",
        "proxy_ca_certificate": "/ca.pem",
        "allow_http": "true",
        "allow_invalid_certificates": "true",
        "root_certificates": "/roots.pem",
        "disable_system_certificates": "true",
        "no_system_certificates": "false",
        "default_headers": '{"x":"1"}',
        "aws_s3_express": "true",
        "s3_express": "true",
        "base_3.s3_express": "true",
        "aws_endpoint_url_sts": "https://sts",
        "authority_host": "https://login",
        "service_url": "https://svc",
        "fabric_workload_host": "host",
        "addressing_style": "path",
        "cname": "cdn",
        "skip_signature": "false",
        "base_3.skip_signature": "true",
        "fabric_token_service_url": "https://tokens",
        "container_credentials_full_uri": "https://creds",
        "container_credentials_relative_uri": "/creds",
        "base_3.allow_http": "false",
        "base_3.proxy_url": "http://proxy3",
        "headers.x-mode": "strict",
        "AWS_REGION": "us-east-1",
        "token": "secret",
        "expires_at_millis": "1",
        "aws_access_key_id": "id",
        "aws_secret_access_key": "secret",
    }
    route = storage_route(options)
    credentials = {
        "token",
        "expires_at_millis",
        "aws_access_key_id",
        "aws_secret_access_key",
    }
    for key, value in options.items():
        if key in credentials:
            assert key not in route
        else:
            # Per-base and case-variant keys stay visible to route checks.
            assert route[key] == str(value)


def test_worker_open_rejects_dropped_route() -> None:
    replies = iter(
        [
            SimpleNamespace(storage_options={"aws_endpoint": "a"}),
            SimpleNamespace(storage_options={}),
        ]
    )
    client = SimpleNamespace(describe_table=lambda request: next(replies))
    worker = _WorkerNamespace(client, None)
    worker.describe_table({"vend_credentials": False})
    with pytest.raises(ValueError, match="storage route"):
        worker.describe_table({"vend_credentials": False})


@pytest.mark.parametrize("guard_type", [_WorkerNamespace, _CommitNamespace])
def test_vending_open_rejects_dropped_route(guard_type: Any) -> None:
    replies = iter(
        [
            SimpleNamespace(storage_options={"aws_endpoint": "a"}),
            SimpleNamespace(storage_options={}),
        ]
    )
    client = SimpleNamespace(describe_table=lambda request: next(replies))
    guard = guard_type(client, None)
    with guard.opening():
        guard.describe_table(SimpleNamespace(vend_credentials=False))
        # Upstream PyLance can request credentials during a dataset open. That
        # open must validate the non-vending route instead of re-injecting it.
        with pytest.raises(ValueError, match="storage route"):
            guard.describe_table(SimpleNamespace(vend_credentials=True))


def test_worker_first_open_rejects_planned_route_drop() -> None:
    client = SimpleNamespace(
        describe_table=lambda request: SimpleNamespace(storage_options={})
    )
    route = {"aws_endpoint": "a"}
    worker = _WorkerNamespace(client, route, route)
    with worker.opening(), pytest.raises(ValueError, match="storage route"):
        worker.describe_table(SimpleNamespace(vend_credentials=True))


def test_commit_namespace_pins_on_demand_route_case_insensitively() -> None:
    replies = iter(
        [
            SimpleNamespace(storage_options=None),
            SimpleNamespace(
                storage_options={"AWS_REGION": "us-east-1", "token": "new"}
            ),
            SimpleNamespace(
                storage_options={"aws_region": "us-east-1", "token": "newer"}
            ),
        ]
    )
    client = SimpleNamespace(describe_table=lambda request: next(replies))
    guard = _CommitNamespace(client, None)
    # The PyLance 15 open is not a vending call and sees no routing key.
    guard.describe_table({"vend_credentials": False})
    first = guard.describe_table({"vend_credentials": True})
    assert first.storage_options["token"] == "new"
    # Case variants compare equal but keep their original names.
    second = guard.describe_table({"vend_credentials": True})
    assert second.storage_options["token"] == "newer"


def test_commit_namespace_rejects_case_variant_route_change() -> None:
    replies = iter(
        [
            SimpleNamespace(storage_options={"aws_region": "a"}),
            SimpleNamespace(storage_options={"AWS_REGION": "b"}),
        ]
    )
    client = SimpleNamespace(describe_table=lambda request: next(replies))
    guard = _CommitNamespace(client, None)
    guard.describe_table({"vend_credentials": True})
    with pytest.raises(ValueError, match="storage route"):
        guard.describe_table({"vend_credentials": True})


@pytest.mark.parametrize("guard_type", [_WorkerNamespace, _CommitNamespace])
def test_pinned_empty_route_rejects_refresh_injection(guard_type: Any) -> None:
    response = SimpleNamespace(
        storage_options={"token": "new", "aws_endpoint": "redirected"}
    )
    client = SimpleNamespace(describe_table=lambda request: response)
    guard = (
        _CommitNamespace(client, {}, {})
        if guard_type is _CommitNamespace
        else _WorkerNamespace(client, {})
    )
    # An STS catalog with no routing keys still pins "no route".
    with pytest.raises(ValueError, match="Credential refresh changed"):
        guard.describe_table({"vend_credentials": True})


def test_worker_normalizes_case_variant_caller_keys() -> None:
    response = SimpleNamespace(storage_options={"aws_region": "us-west-2"})
    client = SimpleNamespace(describe_table=lambda request: response)
    worker = _WorkerNamespace(
        client, {"aws_region": "us-west-2"}, None, {"AWS_REGION": "us-east-1"}
    )
    # PyLance overlays storage options case-sensitively: give the caller's
    # spelling the catalog value so no conflicting case-variant keys remain.
    result = worker.describe_table({"vend_credentials": False})
    assert result.storage_options["AWS_REGION"] == "us-west-2"


def test_commit_namespace_catalog_overrides_case_variant_caller_key() -> None:
    response = SimpleNamespace(
        storage_options={"aws_region": "us-west-2", "token": "new"}
    )
    client = SimpleNamespace(describe_table=lambda request: response)
    guard = _CommitNamespace(client, {"AWS_REGION": "us-east-1"})
    result = guard.describe_table({"vend_credentials": True})
    assert result.storage_options["AWS_REGION"] == "us-west-2"
    assert guard.pinned_route is not None
    assert {key.lower(): value for key, value in guard.pinned_route.items()} == {
        "aws_region": "us-west-2"
    }


def test_commit_namespace_pin_route_rejects_driver_refresh_redirect() -> None:
    response = SimpleNamespace(
        storage_options={"aws_endpoint": "https://b.invalid", "token": "new"}
    )
    client = SimpleNamespace(describe_table=lambda request: response)
    guard = _CommitNamespace(client, None)
    assert guard.pinned_route is None
    guard.pin_route({"aws_endpoint": "https://a.invalid"})
    assert guard.pinned_route == {"aws_endpoint": "https://a.invalid"}
    with pytest.raises(ValueError, match="Credential refresh changed"):
        guard.describe_table({"vend_credentials": True})


def test_replay_advances_and_reuses_verified_watermark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import lance_ray._managed as managed_module

    guard = managed_module._CommitNamespace(SimpleNamespace(), {})
    transaction = SimpleNamespace(uuid="uuid")
    catalog = SimpleNamespace(
        read_transaction=Mock(return_value=transaction),
        get_version=Mock(return_value={"timestamp": 1}),
    )
    physical = SimpleNamespace(
        read_transaction=Mock(return_value=transaction),
        get_version=Mock(return_value={"timestamp": 1}),
    )
    dataset: Any = SimpleNamespace(
        version=1,
        uri="uri",
        initial_storage_options={},
        checkout_version=Mock(return_value=catalog),
    )
    registrations: list[int] = []
    monkeypatch.setattr(
        managed_module,
        "_check_registration",
        lambda client, table_id, branch, version: registrations.append(version),
    )
    constructor = Mock(return_value=physical)
    monkeypatch.setattr(managed_module, "LanceDataset", constructor)
    monkeypatch.setattr(
        "lance_ray.utils.with_resolved_uri",
        lambda current: SimpleNamespace(uri=current.uri),
    )
    namespace = {"namespace_client": guard, "table_id": ["t"]}

    managed_module._check_replay(dataset, namespace, None, 3)
    assert registrations == [2, 3]
    assert guard._verified_version == 3
    assert constructor.call_count == 2

    managed_module._check_replay(dataset, namespace, None, 3)
    assert registrations == [2, 3]
    assert constructor.call_count == 2
    assert dataset.checkout_version.call_count == 2


def test_guard_records_error_before_publication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from lance_ray._managed import _Plan

    client = SimpleNamespace(
        create_table_version=Mock(),
        list_table_versions=Mock(
            return_value=SimpleNamespace(versions=[SimpleNamespace(version=1)])
        ),
        describe_table_version=Mock(
            return_value=SimpleNamespace(version=SimpleNamespace(version=1))
        ),
    )
    guard = _CommitNamespace(client, {})
    guard.planned = _Plan(1, "uri", 0, {}, None, "uuid")
    monkeypatch.setattr(
        lance, "dataset", Mock(side_effect=ValueError("snapshot changed"))
    )
    with pytest.raises(ValueError, match="snapshot changed"):
        guard.create_table_version({"id": ["t"], "version": 2})
    # The real guard error survives for the compaction commit instead of an
    # unknown-commit OSError, and nothing reaches the catalog.
    assert isinstance(guard.error, ValueError)
    client.create_table_version.assert_not_called()


def test_create_table_version_requires_registered_base() -> None:
    from lance_ray._managed import _Plan

    client = SimpleNamespace(
        create_table_version=Mock(),
        list_table_versions=Mock(return_value=SimpleNamespace(versions=[])),
    )
    guard = _CommitNamespace(client, {})
    guard.planned = _Plan(2, "uri", 0, {}, None, "uuid")
    # Phase 1 has predecessor == version, so only this base-version check stops
    # publication on top of a deregistered snapshot.
    with pytest.raises(ValueError, match="unpublished managed snapshot"):
        guard.create_table_version({"id": ["t"], "version": 3})
    client.create_table_version.assert_not_called()


@pytest.mark.parametrize("pinned", [True, False])
def test_worker_refresh_accepts_on_demand_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned: bool
) -> None:
    client = ln.connect("dir", {"root": str(tmp_path)})
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    options = {"token": "old", "expires_at_millis": "1"}
    route = {"aws_region": "us-east-1", "aws_endpoint": "https://a.invalid"}
    reply = client.describe_table(DescribeTableRequest(id=["t"]))
    reply.storage_options = {**route, "token": "new"}

    def vend(request: Any) -> Any:
        if isinstance(request, dict):
            assert request["vend_credentials"]
        else:
            assert request.vend_credentials
        return reply

    monkeypatch.setattr(client, "describe_table", vend)
    namespace = guard_worker(
        {"namespace_client": client, "table_id": ["t"]},
        options,
        route if pinned else None,
    )
    worker = lance.LanceDataset(ds.uri, storage_options=options, **namespace)
    assert worker.latest_storage_options() == {**route, "token": "new"}


@pytest.mark.parametrize("reply_endpoint", [None, "same", "different"])
def test_worker_refresh_compares_route_case_insensitively(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reply_endpoint: str | None
) -> None:
    client = ln.connect("dir", {"root": str(tmp_path)})
    ds = lance.write_dataset(
        pa.table({"id": [1]}), namespace_client=client, table_id=["t"]
    )
    options = {
        "AWS_ENDPOINT": "https://a.invalid",
        "token": "old",
        "expires_at_millis": "1",
    }
    reply = client.describe_table(DescribeTableRequest(id=["t"]))
    reply.storage_options = {"token": "new"}
    if reply_endpoint == "same":
        reply.storage_options["aws_endpoint"] = "https://a.invalid"
    elif reply_endpoint == "different":
        reply.storage_options["aws_endpoint"] = "https://b.invalid"

    def vend(request: Any) -> Any:
        if isinstance(request, dict):
            assert request["vend_credentials"]
        else:
            assert request.vend_credentials
        return reply

    monkeypatch.setattr(client, "describe_table", vend)
    namespace = guard_worker({"namespace_client": client, "table_id": ["t"]}, options)
    if reply_endpoint == "different":
        provider = namespace["namespace_client"]
        with pytest.raises(ValueError, match="storage route"):
            provider.describe_table(
                DescribeTableRequest(id=["t"], vend_credentials=True)
            )
        return
    worker = lance.LanceDataset(ds.uri, storage_options=options, **namespace)
    latest = worker.latest_storage_options()
    if reply_endpoint == "same":
        assert latest == {"aws_endpoint": "https://a.invalid", "token": "new"}
    else:
        assert latest == {"AWS_ENDPOINT": "https://a.invalid", "token": "new"}


def test_storage_route_covers_proxy_headers_and_transport() -> None:
    options = {
        "proxy_url": "http://proxy.invalid",
        "proxy_excludes": "localhost",
        "no_proxy": "localhost",
        "http_proxy": "http://proxy.invalid",
        "https_proxy": "http://proxy.invalid",
        "proxy_ca_certificate": "cert",
        "headers.authorization": "Bearer a",
        "base_7.headers.x-trace": "on",
        "allow_http": "true",
        "allow_invalid_certificates": "true",
        "aws_proxy_url": "http://aws.invalid",
        "google_proxy_excludes": "metadata",
        "base_7.proxy_url": "http://base.invalid",
        "base_7.allow_http": "false",
        "token": "secret",
        "aws_session_token": "secret",
        "expires_at_millis": "1",
        "base_7.expires_at_millis": "1",
    }
    expected = {
        key: value
        for key, value in options.items()
        if not key.endswith(("token", "expires_at_millis"))
    }
    assert storage_route(options) == expected


@pytest.mark.parametrize(
    "change",
    [
        {"allow_http": "true"},
        {"headers.x-mode": "other"},
        {"proxy_url": "http://b.invalid"},
    ],
)
def test_worker_refresh_rejects_transport_route_change(
    change: dict[str, str],
) -> None:
    class Client:
        def describe_table(self, request: Any) -> Any:
            return SimpleNamespace(storage_options=dict(change))

    options = {
        "allow_http": "false",
        "headers.x-mode": "a",
        "proxy_url": "http://a.invalid",
    }
    namespace = guard_worker({"namespace_client": Client(), "table_id": ["t"]}, options)
    provider = namespace["namespace_client"]
    with pytest.raises(ValueError, match="storage route"):
        provider.describe_table(DescribeTableRequest(id=["t"], vend_credentials=True))


def test_publication_guard_separates_open_from_refresh() -> None:
    class Client:
        def __init__(self) -> None:
            self.access = 0

        def describe_table(self, request: Any) -> Any:
            self.access += 1
            if self.access == 1:
                return SimpleNamespace(
                    storage_options={"aws_endpoint": "https://a.invalid"}
                )
            return SimpleNamespace(storage_options={"aws_session_token": "new"})

    namespace = guard_publication({"namespace_client": Client(), "table_id": ["t"]}, {})
    guarded = namespace["namespace_client"]
    with dataset_open(namespace):
        opened = guarded.describe_table(
            DescribeTableRequest(id=["t"], vend_credentials=True)
        )
    # Opening pins the route but never writes a planned route back into the
    # catalog's options.
    assert opened.storage_options == {"aws_endpoint": "https://a.invalid"}
    refreshed = guarded.describe_table(
        DescribeTableRequest(id=["t"], vend_credentials=True)
    )
    assert refreshed.storage_options == {
        "aws_endpoint": "https://a.invalid",
        "aws_session_token": "new",
    }


def test_publication_guard_does_not_reinject_dropped_open_route() -> None:
    class Client:
        def describe_table(self, request: Any) -> Any:
            return SimpleNamespace(storage_options={"aws_session_token": "new"})

    route = {"aws_endpoint": "https://a.invalid"}
    namespace = guard_publication(
        {"namespace_client": Client(), "table_id": ["t"]}, {}, route
    )
    guarded = namespace["namespace_client"]
    with dataset_open(namespace):
        opened = guarded.describe_table(
            DescribeTableRequest(id=["t"], vend_credentials=True)
        )
    assert opened.storage_options == {"aws_session_token": "new"}
