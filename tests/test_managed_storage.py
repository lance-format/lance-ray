"""Exercise PyLance's native credential refresh with scoped storage options."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import lance
import lance_namespace as ln
import pyarrow as pa
import pytest
from lance.namespace import DescribeTableRequest
from lance_ray._managed import (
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
        if isinstance(request, dict):
            assert request["vend_credentials"]
        else:
            assert request.vend_credentials
        return reply

    monkeypatch.setattr(client, "describe_table", vend)
    namespace = guard_worker({"namespace_client": client, "table_id": ["t"]}, options)
    worker = lance.LanceDataset(ds.uri, storage_options=options, **namespace)
    # PyLance scopes the refreshed map independently for each base. Repeating
    # the shared endpoint alone would redirect base 7 to the primary store.
    assert worker.latest_storage_options() == {**route, "token": "new"}
    assert "base_7.tos_endpoint" not in (reply.storage_options or {})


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
