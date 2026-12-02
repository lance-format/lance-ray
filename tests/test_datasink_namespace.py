"""Unit tests for how the datasink resolves a URI against a Lance namespace."""

from types import SimpleNamespace
from typing import Any, Literal, Optional

import pytest
from lance_namespace import TableAlreadyExistsError, TableNotFoundError
from lance_ray.datasink import LanceDatasink

WriteMode = Literal["create", "append", "overwrite"]

#: ``(location, storage_options)`` as returned by the namespace table calls.
TableInfo = tuple[Optional[str], Optional[dict[str, str]]]

TABLE_ID = ["sales", "orders"]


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
