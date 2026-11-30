"""Unit tests for how the datasink resolves a URI against a Lance namespace."""

from types import SimpleNamespace
from typing import Any, Literal, Optional

import pytest
from lance_ray.datasink import LanceDatasink

WriteMode = Literal["create", "append", "overwrite"]

#: ``(location, storage_options)`` as returned by the namespace table calls.
TableInfo = tuple[Optional[str], Optional[dict[str, str]]]

TABLE_ID = ["sales", "orders"]


class _NamespaceDouble:
    """Stand-in for ``LanceNamespace`` that records the requests it receives."""

    def __init__(
        self,
        *,
        describe: Optional[TableInfo] = None,
        describe_error: Optional[Exception] = None,
        declare: Optional[TableInfo] = None,
        echo_declare_location: bool = False,
        supports_declare: bool = True,
    ) -> None:
        self.describe_requests: list[Any] = []
        self.declare_requests: list[Any] = []
        self.create_empty_requests: list[Any] = []
        self._describe = describe
        self._describe_error = describe_error
        self._declare = declare
        self._echo_declare_location = echo_declare_location
        self._supports_declare = supports_declare

    def _table_info(self, requests: list[Any], request: Any) -> SimpleNamespace:
        requests.append(request)
        assert self._declare is not None, "test did not configure a declared table"
        return SimpleNamespace(
            location=self._declare[0], storage_options=self._declare[1]
        )

    def describe_table(self, request: Any) -> SimpleNamespace:
        self.describe_requests.append(request)
        if self._describe_error is not None:
            raise self._describe_error
        assert self._describe is not None, "test did not configure a described table"
        return SimpleNamespace(
            location=self._describe[0], storage_options=self._describe[1]
        )

    def declare_table(self, request: Any) -> SimpleNamespace:
        if not self._supports_declare:
            # Older namespace implementations do not expose declare_table at all.
            raise AttributeError("declare_table")
        if self._echo_declare_location:
            self.declare_requests.append(request)
            return SimpleNamespace(location=request.location, storage_options=None)
        return self._table_info(self.declare_requests, request)

    def create_empty_table(self, request: Any) -> SimpleNamespace:
        return self._table_info(self.create_empty_requests, request)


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
    assert namespace.describe_requests == []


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


def test_create_rejects_uri_conflicting_with_namespace_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Writing away from the catalog entry would strand the written data."""
    namespace = _NamespaceDouble(declare=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="conflicts with the provided uri"):
        _make_sink("s3://bucket-a/orders.lance", "create")


def test_create_tolerates_trailing_slash_difference(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(declare=("/tmp/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("/tmp/orders.lance/", "create")

    assert sink.uri == "/tmp/orders.lance"


def test_create_without_uri_uses_namespace_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(declare=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink(None, "create")

    assert sink.uri == "s3://bucket-b/orders.lance"
    assert namespace.declare_requests[0].location is None


def test_create_empty_table_fallback_uses_provided_uri(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``create_empty_table`` cannot request a location, so the URI wins."""
    namespace = _NamespaceDouble(declare=(None, None), supports_declare=False)
    _install_namespace(monkeypatch, namespace)

    sink = _make_sink("/tmp/orders.lance", "create")

    assert sink.uri == "/tmp/orders.lance"
    assert namespace.declare_requests == []
    assert len(namespace.create_empty_requests) == 1
    assert namespace.create_empty_requests[0].id == TABLE_ID


def test_create_empty_table_fallback_rejects_conflicting_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(
        declare=("s3://bucket-b/orders.lance", None), supports_declare=False
    )
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="conflicts with the provided uri"):
        _make_sink("s3://bucket-a/orders.lance", "create")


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


def test_overwrite_rejects_uri_conflicting_with_registered_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(describe=("s3://bucket-b/orders.lance", None))
    _install_namespace(monkeypatch, namespace)

    with pytest.raises(ValueError, match="conflicts with the provided uri"):
        _make_sink("s3://bucket-a/orders.lance", "overwrite")


def test_overwrite_declares_at_uri_when_table_is_unregistered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _NamespaceDouble(
        describe_error=RuntimeError("table not found"),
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
