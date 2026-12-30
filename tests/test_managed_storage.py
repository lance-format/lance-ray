"""Exercise PyLance's native credential refresh with scoped storage options."""

from pathlib import Path
from typing import Any

import lance
import lance_namespace as ln
import pyarrow as pa
import pytest
from lance.namespace import DescribeTableRequest
from lance_ray._managed import guard_worker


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
