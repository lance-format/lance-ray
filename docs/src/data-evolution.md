# Data Evolution

## `delete`

Use `lance_ray.delete` to apply a SQL predicate across the fragments of a
Lance dataset. For example, a retention job can choose a cutoff before
starting its workers.

```python
import lance_ray

result = lance_ray.delete(
    "events.lance",
    predicate="event_time < TIMESTAMP '2025-01-01 00:00:00'",
    num_workers=4,
)
print(result["num_deleted_rows"])
```

The driver and workers must have access to the same table. Local paths must
be on a shared filesystem when the cluster spans multiple nodes.
Each worker evaluates the predicate on the same dataset version. Use literals
for time-dependent values so all workers evaluate the same condition. The
driver publishes the deletion in one commit after all workers succeed. Rows
appended after that snapshot survive. An overlapping write can cause the
commit to fail. A successful call creates a version even when no rows match,
as in PyLance. For a namespace table, supply `namespace_impl`,
`namespace_properties` and `table_id` in place of the URI.

## Reading and backfilling by tag

For tables with REST namespace-managed versioning, pass a tag in
`dataset_options={"version": "release"}` to `read_lance` or in
`read_version="release"` to `add_columns`, `add_columns_from` or
`merge_columns_from`. The driver asks the namespace for the branch and
version once per plan. Workers keep that snapshot even if the tag moves.
If the lookup fails, the operation stops. Direct URI access still uses
the tag in storage.

Separate calls resolve the tag independently. When supplying rows to
`merge_columns_from`, use the same source and target snapshot. Row
addresses can repeat across branches.

## `add_columns`

```python
add_columns(
    uri=None, 
    *, 
    namespace=None, 
    table_id=None, 
    transform, 
    **kwargs)
```

Add columns to an existing Lance dataset using Ray's distributed processing.

When a callable reads a Blob v2 field, it receives the payload bytes in each
Arrow batch. Nulls stay null and empty payloads are empty bytes. Return one
output row per input row, in the same order. Use `read_columns` to limit the
fields read and `batch_size` to limit the number of rows per batch.

**Parameters:**

- `uri`: Path to the Lance dataset (either uri OR namespace+table_id required)
- `namespace`: LanceNamespace instance for metadata catalog integration (requires table_id)
- `table_id`: Table identifier as list of strings (requires namespace)
- `transform`: Transform function to apply for adding columns
- `filter`: Optional filter expression to apply
- `read_columns`: Optional list of columns to read from original dataset
- `reader_schema`: Optional schema for the reader
- `read_version`: Optional version to read
- `ray_remote_args`: Optional kwargs for Ray remote tasks
- `storage_options`: Optional storage configuration dictionary
- `batch_size`: Batch size for processing (default: 1024)
- `concurrency`: Optional number of concurrent processes

**Returns:** None
