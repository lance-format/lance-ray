
# Distributed Index Building

Lance-Ray provides distributed index building functionality that leverages Ray's distributed computing capabilities to efficiently create indices for Lance datasets. This is particularly useful for large-scale datasets as it can distribute index building work across multiple Ray worker nodes.

## Distributed APIs

### Scalar Indexing

`create_scalar_index()` - Distributedly create scalar index using ray. Currently Inverted/FTS/BTREE/BITMAP/LABEL_LIST/NGRAM/ZONEMAP/BLOOMFILTER/RTREE are supported. Will add more index type support in the future.

To construct GeoArrow data for an RTREE index, install the PyLance geo extra:

```shell
pip install "pylance[geo]"
```

#### How It Works
The `create_scalar_index` function allows you to create scalar indices for Lance datasets using the Ray distributed computing framework. This function distributes the index building process across multiple Ray worker nodes, with each node responsible for creating uncommitted index segments for a subset of dataset fragments. These segments are then committed as a single index.

**`create_scalar_index`**

```python
def create_scalar_index(
    uri: Optional[str] = None,
    *,
    column: str,
    index_type: Union[
        Literal["BTREE"],
        Literal["BITMAP"],
        Literal["LABEL_LIST"],
        Literal["INVERTED"],
        Literal["FTS"],
        Literal["NGRAM"],
        Literal["ZONEMAP"],
        Literal["BLOOMFILTER"],
        Literal["RTREE"],
        IndexConfig,
    ],
    table_id: Optional[list[str]] = None,
    name: Optional[str] = None,
    replace: bool = True,
    train: bool = True,
    fragment_ids: Optional[list[int]] = None,
    index_uuid: Optional[str] = None,
    num_workers: int = 4,
    num_segments: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    **kwargs: Any,
) -> "lance.LanceDataset":

```

#### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `uri` | `str`, optional | The URI of the Lance dataset. Either `uri` OR (`namespace_impl` + `table_id`) must be provided. |
| `column` | `str` | Column name to index |
| `index_type` | `str` or `IndexConfig` | Index type, can be `"INVERTED"`, `"FTS"`, `"BTREE"`, `"BITMAP"`, `"LABEL_LIST"`, `"NGRAM"`, `"ZONEMAP"`, `"BLOOMFILTER"`, `"RTREE"`, or `IndexConfig` object |
| `table_id` | `list[str]`, optional | The table identifier as a list of strings. |
| `name` | `str`, optional | Index name, auto-generated if not provided |
| `replace` | `bool`, optional | Whether to replace existing index with the same name, default is `True` |
| `train` | `bool`, optional | Whether to train the index, default is `True` |
| `fragment_ids` | `list[int]`, optional | Optional list of fragment IDs to build index on |
| `index_uuid` | `str`, optional | Optional fragment UUID for distributed indexing |
| `num_workers` | `int`, optional | Maximum number of Ray Pool workers to use, default is 4 |
| `num_segments` | `int`, optional | Number of fragment batches / index segments to create. Defaults to `num_workers` for backwards compatibility |
| `storage_options` | `Dict[str, str]`, optional | Storage options for the dataset |
| `block_size` | `int`, optional | Block size in bytes to use when loading the dataset |
| `namespace_impl` | `str`, optional | The namespace implementation type (e.g., `"rest"`, `"dir"`) |
| `namespace_properties` | `Dict[str, str]`, optional | Properties for connecting to the namespace |
| `ray_remote_args` | `Dict[str, Any]`, optional | Ray task options (e.g., `num_cpus`, `resources`) |
| `**kwargs` | `Any` | Additional arguments passed to `create_scalar_index` |

**Note:** For distributed scalar indexing, currently `"INVERTED"`, `"FTS"`, `"BTREE"`, `"BITMAP"`, `"LABEL_LIST"`, `"NGRAM"`, `"ZONEMAP"`, `"BLOOMFILTER"`, and `"RTREE"` index types are supported.

#### Return Value

The function returns an updated Lance dataset with the newly created index.

### Vector Indexing

`create_index()` - Distributedly create vector indices using Ray. It leverages Ray to parallelize the index building process across multiple workers.

#### Supported Index Types
The following vector index types are supported for distributed building:
- `IVF_FLAT`
- `IVF_PQ`
- `IVF_RQ`
- `IVF_SQ`
- `IVF_HNSW_FLAT`
- `IVF_HNSW_PQ`
- `IVF_HNSW_SQ`

#### `create_index`

```python
def create_index(
    uri: Optional[Union[str, "lance.LanceDataset"]] = None,
    column: str = "",
    index_type: str = "",
    name: Optional[str] = None,
    *,
    replace: bool = True,
    num_workers: int = 4,
    num_segments: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    max_task_retries: int = 0,
    training_ray_remote_args: Optional[dict[str, Any]] = None,
    accelerator: Optional[Any] = None,
    metric: str = "l2",
    num_partitions: Optional[int] = None,
    num_sub_vectors: Optional[int] = None,
    sample_rate: int = 256,
    ivf_centroids: Optional["pyarrow.Array"] = None,
    pq_codebook: Optional["pyarrow.Array"] = None,
    rabitq_model: Optional[str] = None,
    **kwargs: Any,
) -> "lance.LanceDataset":
```

#### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `uri` | `str` or `lance.LanceDataset`, optional | Lance dataset object, or its URI. Either `uri` OR (`namespace_impl` + `table_id`) must be provided when using URI mode. If you pass a `lance.LanceDataset` object, namespace parameters are ignored. |
| `column` | `str` | Vector column name to index |
| `index_type` | `str` | Vector index type (e.g., `"IVF_PQ"`, `"IVF_RQ"`, `"IVF_SQ"`, `"IVF_FLAT"`) |
| `name` | `str`, optional | Index name, auto-generated if not provided |
| `replace` | `bool`, optional | Whether to replace existing index, default is `True` |
| `num_workers` | `int`, optional | Maximum number of Ray Pool workers to use, default is 4 |
| `num_segments` | `int`, optional | Number of fragment batches / index segments to create. Defaults to `num_workers` for backwards compatibility |
| `storage_options` | `Dict[str, str]`, optional | Storage options for the dataset. These are merged with the storage options returned by the namespace (if any). |
| `block_size` | `int`, optional | Block size in bytes to use when loading the dataset |
| `namespace_impl` | `str`, optional | The namespace implementation type (e.g., `"rest"`, `"dir"`) |
| `namespace_properties` | `Dict[str, str]`, optional | Properties for connecting to the namespace |
| `table_id` | `list[str]`, optional | The table identifier as a list of strings. Must be provided together with `namespace_impl`. |
| `ray_remote_args` | `Dict[str, Any]`, optional | Ray actor options for the workers (e.g., `num_cpus`, `resources`). `num_cpus` also sizes Lance's compute thread pool on each worker (`LANCE_CPU_THREADS`), so several workers can share a node without oversubscribing it. Add `max_restarts` so a worker whose process crashes is restarted instead of dropped |
| `max_task_retries` | `int`, optional | How many times a failed fragment batch is resubmitted to another idle worker before the build fails, default is 0. Batches are retried as soon as they fail |
| `training_ray_remote_args` | `Dict[str, Any]`, optional | When set, Phase 1 (IVF/PQ training and the RaBitQ model) runs as a Ray task with these options instead of on the driver, e.g. `{"num_cpus": 16, "memory": 64 * 2**30}` to keep a small head node out of k-means, or `{"num_gpus": 1}` with `accelerator="cuda"` to train on a GPU node. The dataset is handed to the task pinned to the version the build was planned on |
| `accelerator` | `str` or `torch.Device`, optional | Accelerator for Phase 1 IVF centroid training, e.g. `"cuda"` or `"mps"`. Not forwarded to fragment workers, whose builds run on CPU |
| `metric` | `str`, optional | Distance metric to use (e.g., `"l2"`, `"cosine"`, `"dot"`, `"hamming"`), default is `"l2"` |
| `num_partitions` | `int`, optional | Number of IVF partitions |
| `num_sub_vectors` | `int`, optional | Number of PQ sub-vectors |
| `sample_rate` | `int`, optional | Number of rows sampled per IVF partition and PQ centroid, default is 256 |
| `ivf_centroids` | `pyarrow.Array`, optional | Pre-computed IVF centroids (advanced) |
| `pq_codebook` | `pyarrow.Array`, optional | Pre-computed PQ codebook for PQ-based indices (advanced) |
| `rabitq_model` | `str`, optional | Pre-built RaBitQ model for IVF_RQ. If omitted for IVF_RQ, Lance-Ray builds one shared model on the driver |
| `num_bits` | `int`, optional | RaBitQ bits per vector dimension for IVF_RQ, default is 1. Passed through to Lance for validation |
| `**kwargs` | `Any` | Additional arguments to pass through to Lance index creation |

For `IVF_RQ`, Lance-Ray builds one shared RaBitQ rotation model on the driver
when `rabitq_model` is not provided, then passes that same model to every
fragment worker. To pin or reuse a model yourself, pass the JSON string returned
by `lance.lance.indices.build_rq_model(...)` as `rabitq_model`.

The RaBitQ model dimension is the vector column width and must be divisible by
8. `num_bits` controls how many RaBitQ code bits are used per vector dimension:
larger values can increase quantized-code fidelity at the cost of more index
storage and memory. The default is 1, matching Lance's IVF_RQ default, and
supported values are validated by Lance.

#### Return Value

The function returns an updated Lance dataset with the newly created vector index.

### Index Optimization (Incremental Updates)

`optimize_indices()` updates existing indices after an append. Pass the index
names in one call to update a mix of scalar and vector indices. Each index has
its own fragment coverage, so two indices on the same table may have different
work to do.

#### `optimize_indices`

```python
def optimize_indices(
    uri: Optional[str] = None,
    *,
    table_id: Optional[list[str]] = None,
    indices: Optional[list[str]] = None,
    num_indices_to_merge: Optional[int] = 1,
    retrain: bool = False,
    num_workers: Optional[int] = None,
    ray_remote_args: Optional[dict[str, Any]] = None,
    max_rows_per_task: Optional[int] = None,
    max_rows_per_segment: Optional[int] = None,
    max_rows_to_consolidate: Optional[int] = None,
    storage_options: Optional[dict[str, str]] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    **kwargs: Any,
) -> "lance.LanceDataset":
```

#### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `uri` | `str`, optional | Dataset URI. Either this or the namespace parameters must be provided. |
| `table_id` | `list[str]`, optional | The table identifier as a list of strings. |
| `indices` | `list[str]`, optional | Names of existing indices to update together. Omitting this selects all eligible indices. |
| `num_indices_to_merge` | `int`, optional | Number of existing segments to consider for merging. Defaults to 1 for incremental updates. For split vector updates, 0 keeps the existing live segments and merges only the new results. |
| `retrain` | `bool`, optional | If `True`, retrain the whole index from current data (default `False`). |
| `num_workers` | `int`, optional | Maximum size of a new Ray Pool for build and merge tasks. Omitting it runs the optimizer locally. |
| `ray_remote_args` | `dict[str, Any]`, optional | Ray actor options for a newly created Pool, such as `{"num_cpus": 1}`. Use with `num_workers`. |
| `max_rows_per_task` | `int`, optional | Target rows per build task. Lance groups whole fragments, so a single large fragment can exceed this target. |
| `max_rows_per_segment` | `int`, optional | Target rows per output segment. Controls how Lance groups the task results and eligible existing segments for merging. |
| `max_rows_to_consolidate` | `int`, optional | Row budget for consolidating existing vector segments. This leaves newly appended fragments for the next incremental update. Omit `num_indices_to_merge` in this mode. |
| `storage_options` | `Dict[str, str]`, optional | Storage options for the dataset |
| `namespace_impl` | `str`, optional | The namespace implementation type (e.g., `"rest"`, `"dir"`) |
| `namespace_properties` | `Dict[str, str]`, optional | Constructor properties for `namespace_impl`. The driver and every Ray worker use the same properties to obtain a process-local namespace client. |
| `**kwargs` | `Any` | Additional Lance optimization options. |

#### Update a vector index and a scalar index together

This table already has an `IVF_FLAT` index named `embedding_idx` and a
`BTREE` index named `price_idx`. After appending rows, run the following
on a driver whose workers can read and write the same dataset URI.

```python
import lance_ray as lr

ds = lr.optimize_indices(
    "s3://example-bucket/products.lance",
    indices=["embedding_idx", "price_idx"],
    num_workers=4,
    ray_remote_args={"num_cpus": 1},
    max_rows_per_task=100_000,
    max_rows_per_segment=400_000,
)
```

The driver plans both indices at one dataset version. The Pool executes build
tasks across both indices, then merges the results in parallel by group. Each
group belongs to one index. The driver publishes the results in a single
commit and returns the updated Lance dataset. Data appended after planning is
eligible for the next call. When the namespace manages table versions, the
driver registers this commit through the namespace so other catalog readers
can open the updated version.

With both row targets omitted, Lance typically plans one build task per index.
Set a row target to let Lance split a large index across workers when its type
supports it. A plan can also contain merge groups that use only existing
segments.

#### Namespace parameters

Namespace-backed optimization uses the same connection model as distributed
compaction and distributed index creation. `namespace_properties` is passed to
the `namespace_impl` constructor in the driver and in each Ray worker. The
namespace implementation owns authentication, storage-credential vending, and
credential refresh in each process.

```python
import lance_ray as lr

updated = lr.optimize_indices(
    namespace_impl="rest",
    namespace_properties={"uri": "https://your-namespace.example.com"},
    table_id=["catalog", "table"],
    indices=["embedding_idx", "price_idx"],
    num_workers=4,
    ray_remote_args={"num_cpus": 1},
)
```

The driver reconnects through the namespace to plan and commit. Each worker
reconnects independently, opens the dataset at the version captured by the
plan, and asks its process-local namespace client for fresh, table-scoped
storage credentials before opening the dataset. The temporary storage options
are used only for that task and are not copied from the driver into the Ray
task closure. Explicit `storage_options` provide non-secret connection
configuration and fallback values. Any storage option returned with the fresh
credentials overrides the same key. Authentication settings passed through
`namespace_properties` also enter the Ray task closure through the namespace
constructor, so protect those values with the same controls used for other Ray
task inputs and rotate them as needed. Prefer a namespace context provider when
it can supply authentication without a static long-lived secret in the
properties.

### Distributed Vector Search

`vector_search()` - Run vector search with Ray workers and merge the global top-k on the driver.

The driver opens one fixed dataset version, reads vector index segment metadata once, and plans work by index segment ownership.  Indexed worker tasks receive only their assigned `index_segments`, so a segment covering multiple fragments is never split across workers.  Fragments not covered by an index can be included as separate flat-search fallback work unless `fast_search=True`; fallback tasks use regular fragment scans and compute vector distances in Lance-Ray.

#### `vector_search`

```python
def vector_search(
    uri: Optional[Union[str, "lance.LanceDataset"]] = None,
    *,
    nearest: dict[str, Any],
    index_name: Optional[str] = None,
    columns: Optional[Union[list[str], dict[str, str]]] = None,
    filter: Optional[Any] = None,
    storage_options: Optional[dict[str, Any]] = None,
    block_size: Optional[int] = None,
    namespace_impl: Optional[str] = None,
    namespace_properties: Optional[dict[str, str]] = None,
    table_id: Optional[list[str]] = None,
    num_workers: int = 4,
    ray_remote_args: Optional[dict[str, Any]] = None,
    oversample_factor: float = 1.0,
    include_unindexed: bool = True,
    fast_search: bool = False,
    analyze_plan: bool = False,
    scanner_options: Optional[dict[str, Any]] = None,
) -> Union[pyarrow.Table, str]:
```

#### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `uri` | `str` or `lance.LanceDataset`, optional | Lance dataset object, or its URI. Either `uri` OR (`namespace_impl` + `table_id`) must be provided when using URI mode. If a `LanceDataset` object is provided, namespace parameters are ignored and workers reopen the same dataset URI/version. |
| `nearest` | `dict[str, Any]` | Lance vector search options. Must include `column`, `q`, and `k`. Other Lance nearest options such as `minimum_nprobes`, `maximum_nprobes`, `refine_factor`, and distance range are forwarded to every worker. Lance-Ray raises worker-side `k` to at least `k * oversample_factor` before global merge. |
| `index_name` | `str`, optional | Vector index name to use. If provided and not found, `vector_search()` raises `ValueError` instead of silently falling back. If omitted, Lance-Ray uses the first vector index covering `nearest["column"]`; if none exists, the search uses flat fallback plans unless `fast_search=True`. |
| `columns` | `list[str]` or `dict[str, str]`, optional | Projection passed to the Lance scanner. When a list is provided and `_distance` is missing, Lance-Ray appends `_distance` automatically because the driver needs it for global top-k merge. |
| `filter` | `Any`, optional | Filter passed unchanged to every worker scanner. |
| `storage_options` | `Dict[str, Any]`, optional | Storage options for the dataset. These are merged with namespace storage options when available. |
| `block_size` | `int`, optional | Block size in bytes to use when loading the dataset on the driver and workers. |
| `namespace_impl` | `str`, optional | Namespace implementation type, such as `"dir"` or `"rest"`. |
| `namespace_properties` | `Dict[str, str]`, optional | Namespace connection properties used with `namespace_impl`. |
| `table_id` | `list[str]`, optional | Table identifier used with namespace parameters. Must be provided together with `namespace_impl` in namespace mode. |
| `num_workers` | `int`, optional | Maximum number of Ray Pool workers to use. Lance-Ray may create fewer worker tasks when there are fewer search plans. |
| `ray_remote_args` | `Dict[str, Any]`, optional | Ray task options for Pool workers, such as `num_cpus` or custom resources. |
| `oversample_factor` | `float`, optional | Multiplier for local worker candidates. Each worker returns at least `nearest["k"] * oversample_factor` rows before driver-side merge. Must be greater than or equal to 1. |
| `include_unindexed` | `bool`, optional | Include fragments not covered by vector index segments using separate flat-search fallback plans. Fallback plans use regular fragment scans and compute vector distance in Lance-Ray. Ignored when `fast_search=True`. |
| `fast_search` | `bool`, optional | Search only indexed data. When enabled, Lance-Ray does not schedule flat-search fallback plans for fragments not covered by vector index segments. |
| `analyze_plan` | `bool`, optional | If `True`, execute `LanceScanner.analyze_plan()` for each planned shard and return runtime metrics as a string. This skips Lance-Ray's fallback distance computation and global top-k merge, but still executes the underlying scanners. |
| `scanner_options` | `Dict[str, Any]`, optional | Extra Lance scanner options, such as `batch_size`, `prefilter`, `with_row_id`, or `late_materialization`. Lance-Ray manages `nearest`, `fragments`, `index_segments`, `fast_search`, `limit`, and `offset` internally, so those options cannot be supplied here. |

#### Return Value

The function returns a `pyarrow.Table` containing the global top-k rows sorted by `_distance`. If `analyze_plan=True`, it returns a `str` containing one Lance scanner analysis section per planned shard.

Indexed and unindexed candidates use the same distance convention as Lance:
L2 is squared Euclidean distance (`sum((q - v) ** 2)`), cosine is
`1 - cosine_similarity(q, v)`, and dot is `1 - dot(q, v)`. All are sorted in
ascending order. If `nearest["metric"]` is omitted, flat fallback plans use the
selected index's metric; when no index exists, the default is L2. Approximate
index scores can still differ from exact flat-search distances.

## Examples

### FTS Index (Scalar)
```python
import lance
import lance_ray as lr

# Create or load Lance dataset
dataset = lance.dataset("path/to/dataset")

# Build distributed index
updated_dataset = lr.create_scalar_index(
   uri=dataset.uri,
   column="text",
   index_type="INVERTED",
   num_workers=4
)

# Verify index creation
indices = updated_dataset.describe_indices()
print(f"Index list: {indices}")

# Use index for search
results = updated_dataset.scanner(
   full_text_query="search term",
   columns=["id", "text"]
).to_table()
print(f"Search results: {results}")
```

### BTREE Index (Scalar)
```python
# Assume a LanceDataset with a numeric column "id" exists at this path
import lance_ray as lr

updated_dataset = lr.create_scalar_index(
    uri="path/to/dataset",
    column="id",
    index_type="BTREE",
    name="btree_multiple_fragment_idx",
    replace=False,
    num_workers=4,
)

# Example queries
updated_dataset.scanner(filter="id = 100", columns=["id", "text"]).to_table()
updated_dataset.scanner(filter="id >= 200 AND id < 800", columns=["id", "text"]).to_table()
```

### Vector Index (IVF_PQ / IVF_RQ / IVF_SQ / IVF_FLAT)
```python
import lance_ray as lr

# Build a distributed IVF_PQ index
updated_dataset = lr.create_index(
    uri="path/to/dataset.lance",
    column="vector",
    index_type="IVF_PQ",
    name="idx_ivf_pq",
    num_workers=4,
    num_partitions=256,
    num_sub_vectors=16,
    sample_rate=64,
    metric="l2"
)

# Build a distributed IVF_SQ index
updated_dataset = lr.create_index(
    uri="path/to/dataset.lance",
    column="vector",
    index_type="IVF_SQ",
    name="idx_ivf_sq",
    num_workers=4,
    num_partitions=256,
)

# Build a distributed IVF_RQ index
updated_dataset = lr.create_index(
    uri="path/to/dataset.lance",
    column="vector",
    index_type="IVF_RQ",
    name="idx_ivf_rq",
    num_workers=4,
    num_partitions=256,
)

# Or provide a pre-built shared RaBitQ model explicitly.
from lance.lance import indices

rabitq_model = indices.build_rq_model(dimension=128, num_bits=1)
updated_dataset = lr.create_index(
    uri="path/to/dataset.lance",
    column="vector",
    index_type="IVF_RQ",
    name="idx_ivf_rq",
    num_workers=4,
    num_partitions=256,
    num_bits=1,
    rabitq_model=rabitq_model,
)

# Build a distributed IVF_FLAT index
updated_dataset = lr.create_index(
    uri="path/to/dataset.lance",
    column="vector",
    index_type="IVF_FLAT",
    name="idx_ivf_flat",
    num_workers=4,
    num_partitions=256,
)

# Run distributed vector search against index-owned shards.
results = lr.vector_search(
    uri="path/to/dataset.lance",
    nearest={
        "column": "vector",
        "q": query_vector,
        "k": 10,
        "minimum_nprobes": 20,
    },
    index_name="idx_ivf_flat",
    columns=["id", "vector"],
    num_workers=8,
    oversample_factor=2,
    fast_search=False,
)

# Inspect the per-shard Lance scanner plans instead of executing the search.
plan = lr.vector_search(
    uri="path/to/dataset.lance",
    nearest={"column": "vector", "q": query_vector, "k": 10},
    index_name="idx_ivf_flat",
    analyze_plan=True,
)
print(plan)
```

### Binary Vector Search

For binary vectors, set `nearest["metric"] = "hamming"`. The fallback requires
list-like `uint8` vectors containing packed bits and a query of integer bytes
in `[0, 255]`. It uses the same bit-level Hamming distance as Lance:
`sum(popcount(q[i] ^ v[i]))`, not the number of unequal bytes. Distances are
returned as `float32` and sorted in ascending order. For example, the distance
between `[0, 0]` and `[255, 0]` is 8, not 1. Null vectors and null byte elements
are rejected by the fallback instead of silently producing a distance.

### Custom Ray Options

```python
updated_dataset = lr.create_scalar_index(
   uri="path/to/dataset",
   column="text",
   index_type="INVERTED",
   num_workers=4,
   ray_remote_args={"num_cpus": 2, "resources": {"custom_resource": 1}}
)
```

### Reusing a Ray Pool

Call `init_global_pool()` to share a process-wide Pool across `vector_search()`
calls and distributed `optimize_indices()` calls from the same driver.

Use this when the same driver process will call `vector_search()` multiple times in a serial workflow:

```python
import lance_ray as lr

lr.init_global_pool(
    processes=16,
    ray_remote_args={"num_cpus": 2},
)

try:
    results = lr.vector_search(
        uri="path/to/dataset.lance",
        nearest={"column": "vector", "q": query_vector, "k": 10},
        num_workers=16,
    )
finally:
    lr.clear_global_pool(close=True)
```

`init_global_pool()` returns the existing global Pool on subsequent calls.
With a shared Pool, its original worker count and Ray actor options apply
across operations. Lance-Ray logs a warning when the requested worker count
differs from the known Pool size. For `optimize_indices()`, set `num_workers`
to enable Ray execution even when a global Pool is registered.

When Lance-Ray creates a Pool, it submits the requested worker count to Ray,
together with any CPU, GPU, memory, or custom-resource requirements in
`ray_remote_args`. Ray handles placement and queueing, which allows a
serverless cluster's autoscaler to add capacity in response to the actor
requests. If the workers are still waiting to start after 120 seconds,
Lance-Ray releases the actors and raises `TimeoutError`.

If a worker dies permanently during an operation, the call raises the Ray
error. Lance-Ray unregisters a shared Pool it created, so retrying the
operation can create a fresh Pool. To replace a Pool created by
`init_global_pool()`, call `clear_global_pool(close=True)` so its actors are
released, then call `set_global_pool()` with the replacement. For a Pool
registered with `set_global_pool()`, its owner can call
`clear_global_pool(close=False)` and then register a replacement before
retrying.

Call `clear_global_pool(close=True)` when the driver is done with the shared Pool.  If you manage the Pool lifecycle yourself, use `set_global_pool(pool)` to register it and `clear_global_pool(close=False)` to clear Lance-Ray's reference without closing the Pool.

The global Pool registry is protected for basic set/get/clear operations, but the intended usage is still a single driver process that reuses the Pool serially across operations.  Avoid concurrently mutating the global Pool while other threads are running Lance-Ray operations.

### Index Replacement Control

```python
# Create index with custom name
updated_dataset = lr.create_scalar_index(
   uri="path/to/dataset",
   column="text",
   index_type="INVERTED",
   name="my_text_index",
   num_workers=4
)

# Try to create another index with the same name (will replace by default)
updated_dataset = lr.create_scalar_index(
   uri="path/to/dataset",
   column="text",
   index_type="INVERTED",
   name="my_text_index",  # Same name as before
   replace=True,          # Explicitly allow replacement (default behavior)
   num_workers=4
)

# Prevent index replacement
import lance_ray as lr

try:
    updated_dataset = lr.create_scalar_index(
       uri="path/to/dataset",
       column="text",
       index_type="INVERTED",
       name="my_text_index",  # Same name as existing index
       replace=False,         # Prevent replacement
       num_workers=4
    )
except ValueError as e:
    print(f"Index creation failed: {e}")
    # Handle the error appropriately
```

### Performance Considerations

- For very large datasets, use Ray worker nodes with sufficient CPU and memory. Increasing `num_workers` can improve index build speed when there are enough segment batches to process, but requires more cluster resources.
- `num_segments` determines the number of index segments. More segments can slow FTS queries because more index segments need to be loaded during search.
- `num_segments` is capped at the number of fragments, and `num_workers` is capped at the number of non-empty segment batches.
- Index segments cover contiguous ranges in dataset fragment-ID order. Row counts are balanced within this constraint by minimizing the largest segment's row count. If that initial layout has fewer segments than requested, the heaviest multi-fragment segment is split near its row-count midpoint, avoiding avoidable singleton tail segments. This preserves opportunities to compact adjacent small fragments within each segment; compaction still cannot cross different index-coverage boundaries. Equivalent index builds with the same selected fragments, row counts, and segment count use the same boundaries.

### Important Notes

- **Index Type Support**: For distributed indexing, currently only `"INVERTED"`/`"FTS"`/`"BTREE"`/`"BITMAP"`/`"ZONEMAP"` index types are supported, even though the function signature accepts other index types.
- **Default Behavior**: The `replace` parameter defaults to `True`, meaning existing indices with the same name will be replaced without warning. Set `replace=False` to prevent accidental overwrites.
- **Fragment Selection**: Use `fragment_ids` parameter to build indices on specific fragments only. This is useful for incremental index building or testing.
- **Error Handling**: When `replace=False` and an index with the same name exists, a `ValueError` or `RuntimeError` will be raised depending on the execution context.
