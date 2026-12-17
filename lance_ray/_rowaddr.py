"""Physical row addresses used by metadata reads and positional column merges."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.compute as pc

if TYPE_CHECKING:
    from lance.fragment import LanceFragment


def integer_column(batch: pa.Table, name: str) -> pa.ChunkedArray[Any]:
    column = batch.column(name)
    if not pa.types.is_integer(column.type):
        raise ValueError(f"{name} must contain integers")
    return column


def with_fragment_ids(batch: pa.Table) -> pa.Table:
    addresses = integer_column(batch, "_rowaddr").cast(pa.uint64())
    # Both operands must be unsigned to preserve fragment IDs with bit 31 set.
    fragids = cast(
        "pa.ChunkedArray[Any]", pc.shift_right(addresses, pa.scalar(32, pa.uint64()))
    )
    return batch.append_column("_fragid", fragids)


def addresses_match_fragment(
    fragment: LanceFragment, addresses: pa.ChunkedArray[Any], batch_size: int
) -> bool:
    """Check sorted addresses of a nonempty group with the fragment's live row count."""
    if addresses.null_count or addresses[0].as_py() < 0:
        return False
    if fragment.deletion_file() is None:
        # At equal row counts, both endpoints and strict increase prove coverage.
        first = fragment.fragment_id << 32
        if (
            addresses[0].as_py() != first
            or addresses[-1].as_py() != first + len(addresses) - 1
        ):
            return False
        previous = addresses.slice(0, len(addresses) - 1)
        return not pc.any(pc.less_equal(addresses.slice(1), previous)).as_py()

    offset = 0
    for batch in fragment.to_batches(
        columns=[], with_row_address=True, batch_size=batch_size, batch_readahead=1
    ):
        live = pa.chunked_array([batch.column("_rowaddr")])
        if not addresses.slice(offset, len(live)).cast(pa.uint64()).equals(live):
            return False
        offset += len(live)
    return offset == len(addresses)
