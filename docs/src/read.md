# Reading Lance Datasets

## `read_lance`

```python
read_lance(
    uri=None, 
    *, 
    namespace=None, 
    table_id=None, 
    columns=None, 
    filter=None, 
    storage_options=None, 
    fragment_ids=None,
    **kwargs)
```

Read a Lance dataset and return a Ray Dataset.

**Parameters:**

- `uri`: The URI of the Lance dataset to read from (either uri OR namespace+table_id required)
- `namespace`: LanceNamespace instance for metadata catalog integration (requires table_id)
- `table_id`: Table identifier as list of strings (requires namespace)
- `fragment_ids`: A nonempty list restricts the scan to matching fragments. Omit it or pass `None` to read all fragments. An empty list currently reads all fragments and emits a `FutureWarning`.
- `columns`: Optional list of column names to read
- `filter`: Optional filter expression to apply
- `storage_options`: Optional storage configuration dictionary
- `base_store_params`: Optional runtime storage options keyed by registered base path URI, used for BlobV2 references outside the dataset root
- `scanner_options`: Optional scanner configuration dictionary
- `ray_remote_args`: Optional kwargs for Ray remote tasks
- `concurrency`: Optional maximum number of concurrent Ray tasks
- `override_num_blocks`: Optional override for number of output blocks

**Returns:** Ray Dataset

!!! warning "`fragment_ids=[]` will select zero rows"
    `read_lance(fragment_ids=[])` currently reads every fragment and emits a
    `FutureWarning`. A future release will treat an empty list as an empty
    selection and return zero rows, as native Lance does for
    `scanner(fragments=[])`. To read all fragments in current and future
    releases, omit `fragment_ids` or pass `None`. Where a computed empty list
    should mean "no fragments", skip the read until that release, because `[]`
    still reads every fragment today.
