"""End-to-end coverage of Ray incremental optimization for Lance's built-in indices."""

from collections import Counter
from typing import Any, cast
from unittest.mock import patch

import lance
import lance_ray as lr
import numpy as np
import pyarrow as pa
import pytest
from lance.indices import IndexConfig
from lance.query import MatchQuery, MinHashQuery
from ray.util.multiprocessing import Pool

SCALAR_TYPES = (
    "BTREE",
    "BITMAP",
    "ZONEMAP",
    "BLOOMFILTER",
    "LABEL_LIST",
    "NGRAM",
    "FM",
    "INVERTED",
    "MINHASHLSH",
    "JSON",
    "LIST_ELEMENT",
    "RTREE",
)
VECTOR_TYPES = (
    "IVF_FLAT",
    "IVF_PQ",
    "IVF_SQ",
    "IVF_RQ",
    "IVF_HNSW_FLAT",
    "IVF_HNSW_PQ",
    "IVF_HNSW_SQ",
    "IVF_HNSW_RQ",
)
INDEX_TYPES = (*SCALAR_TYPES, *VECTOR_TYPES)


def make_rows(row_ids: range) -> pa.Table:
    from geoarrow.rust.core import point, points

    ids = pa.array(row_ids, type=pa.int64())
    words = [f"document value token{i:06d}" for i in row_ids]
    text = pa.array(words)
    table = pa.table(
        {
            "id": ids,
            "btree": ids,
            "bitmap": ids,
            "zonemap": ids,
            "bloomfilter": ids,
            "label_list": pa.array([[word] for word in words]),
            "ngram": text,
            "fm": text,
            "inverted": text,
            "minhashlsh": text,
            "list_element": pa.array([[{"k": i}] for i in row_ids]),
        }
    )
    # Arrow's canonical JSON extension can also be expressed on PyArrow 17.
    json_field = pa.field(
        "json", pa.string(), metadata={b"ARROW:extension:name": b"arrow.json"}
    )
    table = table.append_column(json_field, pa.array([f'{{"x":{i}}}' for i in row_ids]))
    xy = np.asarray(row_ids, dtype=np.float64)
    geo_field = pa.field(point("xy")).with_name("rtree")  # type: ignore[call-overload]
    table = table.append_column(geo_field, cast(Any, points([xy, xy])))

    rng = np.random.default_rng(42)
    for index_type in VECTOR_TYPES:
        vectors = rng.standard_normal((len(row_ids), 16), dtype=np.float32)
        column = pa.FixedSizeListArray.from_arrays(pa.array(vectors.ravel()), 16)
        table = table.append_column(index_type.lower(), column)
    return table


def create_scalar_indices(ds: lance.LanceDataset) -> None:
    configs = {
        "INVERTED": "FTS",  # Public creation alias of the Inverted index.
        "JSON": IndexConfig(
            index_type="json", parameters={"target_index_type": "btree", "path": "x"}
        ),
        "LIST_ELEMENT": IndexConfig(
            index_type="listelement", parameters={"keys": ["k"]}
        ),
    }
    for index_type in SCALAR_TYPES:
        ds.create_scalar_index(
            index_type.lower(),
            cast(Any, configs.get(index_type, index_type)),
            name=index_type,
        )


def assert_scalar_query(ds: lance.LanceDataset, index_type: str, row_id: int) -> None:
    column = index_type.lower()
    token = f"token{row_id:06d}"
    text = f"document value {token}"
    if index_type == "INVERTED":
        scanner = ds.scanner(
            columns=["id", "_score"],
            full_text_query=MatchQuery(token, column),
            fast_search=True,
        )
        expected_plan = "MatchQuery"
    elif index_type == "MINHASHLSH":
        scanner = ds.scanner(
            columns=["id", "_distance"],
            nearest=MinHashQuery(text, column),
            limit=1,
            fast_search=True,
        )
        expected_plan = "MinHashSearch"
    else:
        filters = {
            "JSON": f"json_get_int(json, 'x') = {row_id}",
            "LIST_ELEMENT": f"any_element(list_element, 'k = {row_id}')",
            "LABEL_LIST": f"array_contains(label_list, '{text}')",
            "NGRAM": f"contains(ngram, '{token}')",
            "FM": f"contains(fm, '{token}')",
            "RTREE": f"ST_Intersects(rtree, ST_GeomFromText('POINT ({row_id} {row_id})'))",
        }
        predicate = filters.get(index_type, f"{column} = {row_id}")
        scanner = ds.scanner(columns=["id"], filter=predicate, fast_search=True)
        expected_plan = f"@{index_type}("
    assert expected_plan in scanner.explain_plan(), index_type
    assert scanner.to_table()["id"].to_pylist() == [row_id], index_type


def create_vector_indices(ds: lance.LanceDataset) -> None:
    for index_type in VECTOR_TYPES:
        options: dict[str, Any] = {}
        if index_type.endswith("_PQ"):
            options = {"num_sub_vectors": 2, "num_bits": 4}
        elif index_type.endswith("_RQ"):
            options = {"num_bits": 1}
        ds.create_index(
            index_type.lower(), index_type, name=index_type, num_partitions=2, **options
        )


def assert_vector_query(ds: lance.LanceDataset, index_type: str, row_id: int) -> None:
    column = index_type.lower()
    query = ds.to_table(columns=[column], filter=f"id = {row_id}")[column][0].as_py()
    # Probe both partitions and rerank enough candidates to cover the new segment.
    scanner = ds.scanner(
        columns=["id", "_distance"],
        fast_search=True,
        nearest={
            "column": column,
            "q": query,
            "k": 1,
            "nprobes": 2,
            "refine_factor": 128,
        },
    )
    assert f"ANNSubIndex: name={index_type}," in scanner.explain_plan()
    assert scanner.to_table()["id"].to_pylist() == [row_id], index_type


@pytest.fixture(scope="module", params=[False, True], ids=["row-address", "stable-id"])
def optimized_dataset(
    tmp_path_factory: pytest.TempPathFactory, request: pytest.FixtureRequest
) -> lance.LanceDataset:
    stable_ids = request.param
    uri = str(tmp_path_factory.mktemp("optimize_types") / "mixed.lance")
    rows = make_rows(range(640))

    ds = lance.write_dataset(rows.slice(0, 512), uri, enable_stable_row_ids=stable_ids)
    create_scalar_indices(ds)
    create_vector_indices(ds)
    ds = lance.write_dataset(rows.slice(512), uri, mode="append", max_rows_per_file=64)
    for name in INDEX_TYPES:
        assert ds.stats.index_stats(name)["num_unindexed_rows"] == 128, name

    # Inspect the submitted work while the real Ray pool executes both stages.
    with (
        patch.object(Pool, "map", autospec=True, side_effect=Pool.map) as builds,
        patch.object(
            Pool, "starmap", autospec=True, side_effect=Pool.starmap
        ) as merges,
    ):
        updated = lr.optimize_indices(
            uri,
            indices=list(INDEX_TYPES),
            num_workers=2,
            ray_remote_args={"num_cpus": 1},
            num_indices_to_merge=0,
            max_rows_per_task=64,
            max_rows_per_segment=128,
        )
    builds.assert_called_once()
    merges.assert_called_once()
    unsplit = {"ZONEMAP", "FM", "JSON", "LIST_ELEMENT"}
    if stable_ids:
        unsplit.add("INVERTED")
    build_tasks = builds.call_args.args[2]
    assert Counter(task.index_name for task in build_tasks) == {
        name: 1 if name in unsplit else 2 for name in INDEX_TYPES
    }
    assert len(merges.call_args.args[2]) == len(INDEX_TYPES)

    reopened = lance.dataset(uri)
    assert reopened.version == updated.version == ds.version + 1
    return reopened


@pytest.mark.parametrize("index_type", INDEX_TYPES)
def test_incremental_index_coverage_and_query(
    optimized_dataset: lance.LanceDataset, index_type: str
) -> None:
    index = next(
        i for i in optimized_dataset.describe_indices() if i.name == index_type
    )
    fragment_ids = [frag for seg in index.segments for frag in seg.fragment_ids]
    assert sorted(fragment_ids) == [0, 1, 2]
    stats = optimized_dataset.stats.index_stats(index_type)
    assert stats["num_indexed_rows"] == 640
    assert stats["num_unindexed_rows"] == 0

    query = assert_vector_query if index_type in VECTOR_TYPES else assert_scalar_query
    for row_id in (540, 600):  # One hit in each newly indexed fragment.
        query(optimized_dataset, index_type, row_id)
