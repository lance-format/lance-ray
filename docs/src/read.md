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
    **kwargs)
```

Read a Lance dataset and return a Ray Dataset.

**Parameters:**

- `uri`: The URI of the Lance dataset to read from (either uri OR namespace+table_id required)
- `namespace`: LanceNamespace instance for metadata catalog integration (requires table_id)
- `table_id`: Table identifier as list of strings (requires namespace)
- `columns`: Optional list of column names, or a mapping from output names to SQL expressions
- `filter`: Optional filter expression to apply
- `storage_options`: Optional storage configuration dictionary
- `base_store_params`: Optional runtime storage options keyed by registered base path URI, used for BlobV2 references outside the dataset root
- `scanner_options`: Optional scanner configuration dictionary
- `blob_ranges`: Optional opt-in byte-range read mapping for Blob v2 columns. Maps each top-level Blob v2 source column name to a constant `(offset, length)` window read for every row. Every projected Blob v2 column must be listed, and each ranged column must be projected directly (an unaliased name or a direct alias such as `{"payload": "blob"}`). Other projected fields must be direct columns or simple column paths; complex expressions and wildcards are rejected because they cannot be proven free of Blob v2. Legacy blob columns, nested Blob v2 columns, and `blob_handling`/`with_row_address` in `scanner_options` are rejected. Null blobs stay null, empty ranges on non-null blobs return `b""`, and ranges on non-null blobs must fit within the blob size or the read fails. Ranged columns are returned as plain `large_binary` columns.
- `blob_io_buffer_size`: Optional positive I/O buffer size override used while materializing `blob_ranges`. Requires `blob_ranges`.
- `ray_remote_args`: Optional kwargs for Ray remote tasks
- `concurrency`: Optional maximum number of concurrent Ray tasks
- `override_num_blocks`: Optional override for number of output blocks

By default, Blob v2 columns are read in full as raw bytes. With `blob_ranges`, each worker materializes one batch of ranges at a time per ranged column, so peak worker memory grows with the requested bytes of a batch; lower `scanner_options["batch_size"]` to bound it.

**Returns:** Ray Dataset

