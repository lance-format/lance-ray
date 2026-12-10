"""Test cases for lance_ray.compaction module."""

import os
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import lance
import lance_ray as lr
import pyarrow as pa
import pytest
import ray
from lance.file import LanceFileSession
from lance.lance import CompactionMetrics
from lance.optimize import Compaction, CompactionOptions
from lance_ray import compaction as compaction_mod
from lance_ray import index as index_mod

import pandas as pd
from _ray_test_support import fail_first_attempt


@pytest.fixture
def temp_dir() -> Iterator[str]:
    """Create a temporary directory for testing."""
    with tempfile.TemporaryDirectory() as temp_dir:
        yield temp_dir


def create_dataset_with_fragments(
    path: str | Path, fragment_data: list[pd.DataFrame]
) -> lance.LanceDataset:
    """
    Create a Lance dataset with multiple fragments.

    Args:
        path: Path to create the dataset
        fragment_data: List of DataFrames, each becomes a separate fragment
    """
    # Create the dataset with the first fragment
    first_df = fragment_data[0]
    first_ray_ds = ray.data.from_pandas(first_df)
    lr.write_lance(
        first_ray_ds,
        str(path),
        min_rows_per_file=len(first_df),
        max_rows_per_file=len(first_df),
    )

    # Append remaining fragments
    for df in fragment_data[1:]:
        ray_ds = ray.data.from_pandas(df)
        lr.write_lance(
            ray_ds,
            str(path),
            mode="append",
            min_rows_per_file=len(df),
            max_rows_per_file=len(df),
        )

    return lance.dataset(str(path))


class TestDistributedCompaction:
    """Test cases for distributed compaction functionality."""

    @pytest.mark.parametrize("index_type", ["BTREE", "IVF_FLAT"])
    def test_distributed_index_preserves_compaction(
        self, tmp_path: Path, index_type: str
    ) -> None:
        """Index segments must leave adjacent small fragments mergeable (#5317)."""
        dataset_path = str(tmp_path / "indexed_compaction.lance")
        table = pa.table(
            {
                "id": range(800),
                "value": range(800),
                "vector": pa.array(
                    [[float(i), float(i % 7)] for i in range(800)],
                    type=pa.list_(pa.float32(), 2),
                ),
            }
        )
        dataset = lance.write_dataset(
            table, dataset_path, max_rows_per_file=100, max_rows_per_group=100
        )
        assert len(dataset.get_fragments()) == 8

        if index_type == "BTREE":
            # Equivalent column-index builds must align their coverage so that
            # the intersection of both index layouts still permits compaction.
            for column in ["id", "value"]:
                dataset = lr.create_scalar_index(
                    dataset_path,
                    column=column,
                    index_type="BTREE",
                    name=f"{column}_idx",
                    num_workers=2,
                    num_segments=2,
                )
        else:
            dataset = lr.create_index(
                dataset_path,
                column="vector",
                index_type="IVF_FLAT",
                name="vector_idx",
                num_workers=2,
                num_segments=2,
                num_partitions=2,
            )

        for index in dataset.describe_indices():
            assert sorted(
                sorted(segment.fragment_ids) for segment in index.segments
            ) == [
                [0, 1, 2, 3],
                [4, 5, 6, 7],
            ]

        def query_ids(dataset: lance.LanceDataset) -> list[int]:
            if index_type == "BTREE":
                scanner = dataset.scanner(
                    filter="id >= 120 AND value < 130", columns=["id"]
                )
                assert "ScalarIndexQuery" in scanner.explain_plan()
            else:
                scanner = dataset.scanner(
                    nearest={"column": "vector", "q": [123.0, 4.0], "k": 1},
                    columns=["id"],
                )
                assert "ANNSubIndex" in scanner.explain_plan()
            return sorted(cast(list[int], scanner.to_table()["id"].to_pylist()))

        expected_ids = list(range(120, 130)) if index_type == "BTREE" else [123]
        assert query_ids(dataset) == expected_ids

        metrics = lr.compact_files(
            dataset_path,
            compaction_options=CompactionOptions(
                target_rows_per_fragment=1000, num_threads=1
            ),
            num_workers=2,
        )
        assert metrics is not None
        assert metrics.fragments_removed == 8
        assert metrics.fragments_added == 2

        dataset = lance.dataset(dataset_path)
        assert [fragment.count_rows() for fragment in dataset.get_fragments()] == [
            400,
            400,
        ]
        assert dataset.to_table().sort_by("id") == table
        assert query_ids(dataset) == expected_ids

    def test_basic_compaction(self, temp_dir: str) -> None:
        """
        Test basic compaction that merges two fragments into one.
        """
        dataset_path = Path(temp_dir) / "test_dataset_for_compaction"

        # Create two fragments with 10 rows each
        fragment1 = pd.DataFrame(
            {
                "id": range(1, 11),
                "value": [f"row_{i}" for i in range(1, 11)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(11, 21),
                "value": [f"row_{i}" for i in range(11, 21)],
            }
        )

        dataset = create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Verify we have 2 fragments initially
        assert len(dataset.get_fragments()) == 2, "Should start with 2 fragments"
        assert dataset.count_rows() == 20, "Should have 20 total rows"

        # Configure compaction to merge fragments (target 100 rows per fragment)
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Execute distributed compaction
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
        )

        # Verify compaction metrics
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

        # Reload dataset and verify final state
        dataset = lance.dataset(str(dataset_path))
        fragments = dataset.get_fragments()

        assert len(fragments) == 1, "Should have 1 fragment after compaction"
        assert fragments[0].count_rows() == 20, "Fragment should have 20 rows"
        assert dataset.count_rows() == 20, "Should still have 20 total rows"

    def test_compaction_options_are_passed_to_commit(
        self, temp_dir: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dataset_path = Path(temp_dir) / "test_dataset_commit_options"

        fragments = [
            pd.DataFrame({"id": range(i * 10, (i + 1) * 10)}) for i in range(2)
        ]
        create_dataset_with_fragments(dataset_path, fragments)

        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            defer_index_remap=True,
        )
        commit_options: list[CompactionOptions | None] = []
        real_commit = Compaction.commit

        def record_commit(
            dataset: lance.LanceDataset,
            rewrites: list[Any],
            options: CompactionOptions | None = None,
        ) -> CompactionMetrics:
            commit_options.append(options)
            return real_commit(dataset, rewrites, options)

        monkeypatch.setattr("lance_ray.compaction.Compaction.commit", record_commit)

        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=1,
        )

        assert metrics is not None
        assert commit_options == [compaction_options]

    def test_compaction_without_options(self, temp_dir: str) -> None:
        """
        Test that compact_files works when compaction_options is omitted.

        Regression test: the default None used to be passed straight into
        Compaction.plan, which rejects non-dict values with
        "TypeError: 'None' is not an instance of 'dict'".
        """
        dataset_path = Path(temp_dir) / "test_dataset_default_options"

        fragments = [
            pd.DataFrame({"id": range(i * 10, (i + 1) * 10)}) for i in range(2)
        ]
        dataset = create_dataset_with_fragments(dataset_path, fragments)
        assert len(dataset.get_fragments()) == 2

        metrics = lr.compact_files(uri=str(dataset_path), num_workers=1)

        assert metrics is not None, "Two small fragments should be compacted"
        assert metrics is not None
        assert metrics.fragments_removed == 2
        dataset = lance.dataset(str(dataset_path))
        assert dataset.count_rows() == 20

    def test_deletion_compaction(self, temp_dir: str) -> None:
        """
        Test compaction that materializes deletions.
        """
        dataset_path = Path(temp_dir) / "test_dataset_for_deletion_compaction"

        # Create two fragments with 10 rows each
        fragment1 = pd.DataFrame(
            {
                "id": range(1, 11),
                "value": [f"row_{i}" for i in range(1, 11)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(11, 21),
                "value": [f"row_{i}" for i in range(11, 21)],
            }
        )

        dataset = create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Verify initial state
        assert len(dataset.get_fragments()) == 2, "Should start with 2 fragments"
        assert dataset.count_rows() == 20, "Should have 20 total rows"

        # Delete rows where id <= 9 (9 rows total)
        # This leaves 11 rows: id 10 from fragment1, and ids 11-20 from fragment2
        dataset.delete("id <= 9")

        # Reload to see the deletion
        dataset = lance.dataset(str(dataset_path))

        # Should still have 2 fragments (deletions not materialized yet)
        assert len(dataset.get_fragments()) == 2, "Should still have 2 fragments"
        assert dataset.count_rows() == 11, "Should have 11 rows after deletion"

        # Configure compaction to materialize deletions
        compaction_options = CompactionOptions(
            materialize_deletions=True,
            materialize_deletions_threshold=0.5,  # 50% threshold
            num_threads=1,
        )

        # Execute distributed compaction
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
        )

        # Verify compaction metrics
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

        # Reload dataset and verify final state
        dataset = lance.dataset(str(dataset_path))
        fragments = dataset.get_fragments()

        assert len(fragments) == 1, "Should have 1 fragment after compaction"
        assert fragments[0].count_rows() == 11, "Fragment should have 11 rows"
        assert dataset.count_rows() == 11, "Should have 11 total rows"

    def test_compaction_with_many_fragments(self, temp_dir: str) -> None:
        """Test compaction with many small fragments."""
        dataset_path = Path(temp_dir) / "test_many_fragments_compaction"

        # Create 1000 fragments with 5 rows each
        fragments = [
            pd.DataFrame(
                {
                    "id": range(i * 5, (i + 1) * 5),
                    "value": [f"frag_{i}_row_{j}" for j in range(5)],
                }
            )
            for i in range(1000)
        ]

        dataset = create_dataset_with_fragments(dataset_path, fragments)

        # Verify initial state
        assert len(dataset.get_fragments()) == 1000, "Should start with 1000 fragments"
        assert dataset.count_rows() == 5000, "Should have 5000 total rows"

        # Configure compaction to merge small fragments
        compaction_options = CompactionOptions(
            target_rows_per_fragment=20,
            num_threads=1,
        )

        # Execute distributed compaction with 4 workers
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=4,
        )

        # Verify compaction happened
        assert metrics is not None
        assert metrics.fragments_removed == 1000, "Should remove all fragments"
        assert metrics.fragments_added == 250, (
            "Should add 250 fragments as target_rows_per_fragment = 20"
        )

        # Reload dataset and verify data integrity
        dataset = lance.dataset(str(dataset_path))
        assert dataset.count_rows() == 5000, "Should still have 5000 total rows"

    def test_compaction_no_work_needed(self, temp_dir: str) -> None:
        """Test compaction when no work is needed."""
        dataset_path = Path(temp_dir) / "test_no_compaction_needed"

        # Create a single fragment with optimal size
        fragment = pd.DataFrame(
            {
                "id": range(100),
                "value": [f"row_{i}" for i in range(100)],
            }
        )

        dataset = create_dataset_with_fragments(dataset_path, [fragment])

        # Verify initial state
        assert len(dataset.get_fragments()) == 1, "Should start with 1 fragment"

        # Configure compaction with target that matches current state
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Execute distributed compaction
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
        )

        # Should be no-op (returns None when no work is needed)
        assert metrics is None, "Should return None when no compaction work is needed"

    def test_compaction_with_ray_remote_args(self, temp_dir: str) -> None:
        """Test compaction with Ray remote args."""
        dataset_path = Path(temp_dir) / "test_ray_args_compaction"

        # Create two fragments
        fragment1 = pd.DataFrame(
            {
                "id": range(10),
                "value": [f"row_{i}" for i in range(10)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(10, 20),
                "value": [f"row_{i}" for i in range(10, 20)],
            }
        )

        create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Configure compaction
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Execute distributed compaction with Ray options
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
            ray_remote_args={"num_cpus": 1},
        )

        # Verify compaction worked
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

    def test_compaction_with_storage_options(self, temp_dir: str) -> None:
        """Test compaction with storage options."""
        dataset_path = Path(temp_dir) / "test_storage_options_compaction"

        # Create two fragments
        fragment1 = pd.DataFrame(
            {
                "id": range(10),
                "value": [f"row_{i}" for i in range(10)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(10, 20),
                "value": [f"row_{i}" for i in range(10, 20)],
            }
        )

        create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Configure compaction
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Execute distributed compaction with storage options
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
            storage_options={},  # Empty storage options should work
        )

        # Verify compaction worked
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

    def test_compaction_auto_adjust_workers(self, temp_dir: str) -> None:
        """Test that num_workers is automatically adjusted if it exceeds task count."""
        dataset_path = Path(temp_dir) / "test_auto_adjust_workers"

        # Create two fragments
        fragment1 = pd.DataFrame(
            {
                "id": range(10),
                "value": [f"row_{i}" for i in range(10)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(10, 20),
                "value": [f"row_{i}" for i in range(10, 20)],
            }
        )

        create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Configure compaction
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Request more workers than tasks
        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=10,  # More than needed
        )

        # Should still work and create the compaction
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

    def test_compaction_preserves_data(self, temp_dir: str) -> None:
        """Test that compaction preserves all data correctly."""
        dataset_path = Path(temp_dir) / "test_data_preservation"

        # Create fragments with specific data we can verify
        fragment1 = pd.DataFrame(
            {
                "id": [1, 2, 3],
                "name": ["Alice", "Bob", "Charlie"],
                "score": [95.5, 87.3, 92.1],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": [4, 5, 6],
                "name": ["David", "Eve", "Frank"],
                "score": [88.7, 91.2, 85.9],
            }
        )

        dataset = create_dataset_with_fragments(dataset_path, [fragment1, fragment2])

        # Get original data
        original_data = (
            dataset.to_table().to_pandas().sort_values("id").reset_index(drop=True)
        )

        # Configure and execute compaction
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        metrics = lr.compact_files(
            uri=str(dataset_path),
            compaction_options=compaction_options,
            num_workers=2,
        )

        # Reload dataset and verify data
        dataset = lance.dataset(str(dataset_path))
        compacted_data = (
            dataset.to_table().to_pandas().sort_values("id").reset_index(drop=True)
        )

        # Verify all data is preserved
        pd.testing.assert_frame_equal(original_data, compacted_data)
        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

    def test_compaction_with_directory_namespace(self, temp_dir: str) -> None:
        """Test compaction using DirectoryNamespace for credentials vending."""
        import lance_namespace as ln

        table_id = ["compaction_test_table"]

        fragment1 = pd.DataFrame(
            {
                "id": range(1, 11),
                "value": [f"row_{i}" for i in range(1, 11)],
            }
        )
        fragment2 = pd.DataFrame(
            {
                "id": range(11, 21),
                "value": [f"row_{i}" for i in range(11, 21)],
            }
        )

        first_ray_ds = ray.data.from_pandas(fragment1)
        lr.write_lance(
            first_ray_ds,
            namespace_impl="dir",
            namespace_properties={"root": temp_dir},
            table_id=table_id,
            min_rows_per_file=10,
            max_rows_per_file=10,
        )

        second_ray_ds = ray.data.from_pandas(fragment2)
        lr.write_lance(
            second_ray_ds,
            namespace_impl="dir",
            namespace_properties={"root": temp_dir},
            table_id=table_id,
            mode="append",
            min_rows_per_file=10,
            max_rows_per_file=10,
        )

        from lance_namespace import DescribeTableRequest

        namespace = ln.connect("dir", {"root": temp_dir})
        describe_response = namespace.describe_table(DescribeTableRequest(id=table_id))
        uri = describe_response.location

        dataset = lance.dataset(uri)
        assert len(dataset.get_fragments()) == 2, "Should start with 2 fragments"
        assert dataset.count_rows() == 20, "Should have 20 total rows"

        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        # Use namespace params only - compact_files will resolve URI internally
        metrics = lr.compact_files(
            compaction_options=compaction_options,
            num_workers=2,
            namespace_impl="dir",
            namespace_properties={"root": temp_dir},
            table_id=table_id,
        )

        assert metrics is not None
        assert metrics.fragments_removed == 2, "Should remove 2 fragments"
        assert metrics.fragments_added == 1, "Should add 1 fragment"

        dataset = lance.dataset(uri)
        assert len(dataset.get_fragments()) == 1, (
            "Should have 1 fragment after compaction"
        )
        assert dataset.count_rows() == 20, "Should still have 20 total rows"


def _create_small_fragments(path: Path, count: int = 8) -> lance.LanceDataset:
    return create_dataset_with_fragments(
        path,
        [pd.DataFrame({"id": range(i * 10, (i + 1) * 10)}) for i in range(count)],
    )


class TestCompactionTaskFailures:
    """Failed compaction tasks stop the run early or are retried."""

    def test_late_failure_discards_acknowledged_rewrites(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = tmp_path / "late-failure.lance"
        rows = pa.table({"id": range(80)})
        dataset = lance.write_dataset(rows, path, max_rows_per_file=10)
        options = CompactionOptions(target_rows_per_fragment=20, num_threads=1)
        plan = Compaction.plan(dataset, options)
        assert plan.num_tasks() == 4
        data_dir = path / "data"
        other_writer = data_dir / "pending.lance"
        other_writer.write_bytes(b"another writer")
        original_files = set(data_dir.iterdir())
        reclaimed = []
        delete_file = LanceFileSession.delete_file

        def record_delete(session: LanceFileSession, name: str) -> None:
            assert (path / name).is_file()
            reclaimed.append(name)
            delete_file(session, name)

        monkeypatch.setattr(LanceFileSession, "delete_file", record_delete)
        source = data_dir / plan.tasks[-1].fragments[0].files[0].path
        hidden = tmp_path / source.name
        source.rename(hidden)
        try:
            with pytest.raises(RuntimeError, match="Compaction failed"):
                lr.compact_files(str(path), num_workers=1, compaction_options=options)
        finally:
            hidden.rename(source)

        reopened = lance.dataset(path)
        assert reopened.version == dataset.version
        assert reopened.to_table() == rows
        assert len(set(reclaimed)) == 3
        assert set(data_dir.iterdir()) == original_files
        assert other_writer.read_bytes() == b"another writer"

    def test_discard_keeps_original_and_alternate_base_files(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        dataset = MagicMock()
        delete_file = dataset.new_file_session.return_value.delete_file
        delete_file.side_effect = [OSError("busy"), None]
        source = lance.fragment.DataFile("input.lance", [0])
        external = lance.fragment.DataFile("external.lance", [1], base_id=0)
        rewrite = MagicMock(
            new_fragments=[
                MagicMock(
                    files=[
                        source,
                        external,
                        lance.fragment.DataFile("fresh-a.lance", [0]),
                        lance.fragment.DataFile("fresh-b.lance", [1]),
                    ]
                )
            ],
        )
        completed = [{"result": rewrite, "fragments": [MagicMock(files=[source])]}]
        compaction_mod._discard_uncommitted_rewrites(dataset, completed)
        assert {call.args[0] for call in delete_file.call_args_list} == {
            "data/fresh-a.lance",
            "data/fresh-b.lance",
        }
        assert "Could not discard 1 uncommitted compaction files" in caplog.text

    def test_lost_commit_acknowledgement_keeps_published_files(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = tmp_path / "published.lance"
        rows = pa.table({"id": range(20)})
        dataset = lance.write_dataset(rows, path, max_rows_per_file=5)
        commit = Compaction.commit

        def lose_reply(*args: Any) -> None:
            commit(*args)
            raise OSError("commit acknowledgement lost")

        monkeypatch.setattr(Compaction, "commit", lose_reply)
        with pytest.raises(OSError, match="acknowledgement lost"):
            lr.compact_files(str(path), num_workers=1)
        reopened = lance.dataset(path)
        assert reopened.version > dataset.version
        assert len(reopened.get_fragments()) == 1
        assert reopened.to_table() == rows

    @pytest.mark.parametrize("retries", [0, 2])
    def test_failed_task_stops_the_run(self, temp_dir: str, retries: int) -> None:
        """Once a task fails for good, no further task is started.

        With one worker the failing task runs first, and its retries run before
        any other task, so no other task may write a rewritten fragment.
        """
        path = Path(temp_dir) / "fail_fast"
        dataset = _create_small_fragments(path)
        options = CompactionOptions(target_rows_per_fragment=20, num_threads=1)
        plan = Compaction.plan(dataset, options)
        assert plan.num_tasks() >= 3
        first_fragment = plan.tasks[0].fragments[0].id
        fragment = next(
            f for f in dataset.get_fragments() if f.fragment_id == first_fragment
        )
        os.remove(path / "data" / fragment.data_files()[0].path)
        files_before = set(os.listdir(path / "data"))
        version_before = lance.dataset(str(path)).version

        with pytest.raises(RuntimeError, match="Compaction failed: task for fragments"):
            lr.compact_files(
                uri=str(path),
                compaction_options=options,
                num_workers=1,
                max_task_retries=retries,
            )

        assert set(os.listdir(path / "data")) == files_before
        assert lance.dataset(str(path)).version == version_before

    def test_fail_fast_acknowledges_ready_siblings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A success finishing alongside the failure is acknowledged before the raise."""
        from types import SimpleNamespace

        class Ref:
            def __init__(self, value: Any) -> None:
                self.value = value

        class Ready:
            def remote(self) -> Ref:
                return Ref("ready")

        class Run:
            def remote(self, handler: Any, batch: int) -> Ref:
                return Ref(handler(batch))

        class Worker:
            def __init__(self) -> None:
                self.run = Run()
                self.__ray_ready__ = Ready()

        class WorkerClass:
            def remote(self) -> Worker:
                return Worker()

        def handler(batch: int) -> dict[str, Any]:
            if batch == 1:
                return {"status": "error", "error": "boom"}
            return {"status": "success", "fragments": [batch]}

        def wait(refs: list[Any], *, num_returns: int, timeout: Any = None) -> Any:
            if timeout == 0:
                return list(refs), []
            # The last dispatched ref wins when several finish together.
            return [refs[-1]], refs[:-1]

        monkeypatch.setattr(
            index_mod,
            "ray",
            SimpleNamespace(
                remote=lambda **kwargs: lambda cls: WorkerClass(),
                wait=wait,
                get=lambda ref: ref.value,
                kill=lambda worker: None,
            ),
        )
        acknowledged: list[int] = []

        with pytest.raises(RuntimeError, match="boom"):
            index_mod._map_async_with_pool(
                lambda: handler,
                [0, 1, 2],
                num_workers=2,
                ray_remote_args=None,
                error_prefix="Compaction failed",
                fail_fast=True,
                on_result=lambda index, result: acknowledged.append(index),
            )

        assert acknowledged == [1, 0]

    def test_failed_tasks_are_retried(
        self, temp_dir: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every task fails once; with a retry each succeeds and the table commits."""
        path = Path(temp_dir) / "retry"
        _create_small_fragments(path)
        markers = Path(temp_dir) / "markers"
        markers.mkdir()
        real_handler = compaction_mod._handle_compaction_task
        monkeypatch.setattr(
            compaction_mod,
            "_handle_compaction_task",
            lambda **kwargs: fail_first_attempt(real_handler(**kwargs), str(markers)),
        )
        options = CompactionOptions(target_rows_per_fragment=20, num_threads=1)

        metrics = lr.compact_files(
            uri=str(path),
            compaction_options=options,
            num_workers=2,
            max_task_retries=1,
        )

        assert metrics is not None
        assert metrics.fragments_removed == 8
        assert len(os.listdir(markers)) == metrics.fragments_added
        dataset = lance.dataset(str(path))
        ids = [
            value for value in dataset.to_table()["id"].to_pylist() if value is not None
        ]
        assert sorted(ids) == list(range(80))

    def test_task_failure_without_retries_raises(
        self, temp_dir: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The default of zero retries keeps a failing task fatal."""
        path = Path(temp_dir) / "no_retry"
        _create_small_fragments(path)
        markers = Path(temp_dir) / "markers"
        markers.mkdir()
        real_handler = compaction_mod._handle_compaction_task
        monkeypatch.setattr(
            compaction_mod,
            "_handle_compaction_task",
            lambda **kwargs: fail_first_attempt(real_handler(**kwargs), str(markers)),
        )
        version_before = lance.dataset(str(path)).version

        with pytest.raises(RuntimeError, match="Compaction failed: transient failure"):
            lr.compact_files(
                uri=str(path),
                compaction_options=CompactionOptions(
                    target_rows_per_fragment=20, num_threads=1
                ),
                num_workers=2,
            )

        assert lance.dataset(str(path)).version == version_before

    def test_invalid_max_task_retries_raises(self, temp_dir: str) -> None:
        with pytest.raises(ValueError, match="max_task_retries must be non-negative"):
            lr.compact_files(uri=str(Path(temp_dir) / "any"), max_task_retries=-1)
        with pytest.raises(ValueError, match="max_task_retries must be non-negative"):
            lr.compact_database(
                database=["db"],
                namespace_impl="dir",
                namespace_properties={"root": temp_dir},
                max_task_retries=-1,
            )

    def test_compact_database_non_positive_num_workers_raises(
        self, temp_dir: str
    ) -> None:
        with pytest.raises(ValueError, match="num_workers must be positive"):
            lr.compact_database(
                database=["db"],
                namespace_impl="dir",
                namespace_properties={"root": temp_dir},
                num_workers=0,
            )

    def test_non_positive_num_workers_raises(self, temp_dir: str) -> None:
        path = Path(temp_dir) / "workers"
        _create_small_fragments(path, count=2)

        for count in (0, -1):
            with pytest.raises(ValueError, match="num_workers must be positive"):
                lr.compact_files(
                    uri=str(path),
                    compaction_options=CompactionOptions(target_rows_per_fragment=100),
                    num_workers=count,
                )

    def test_non_positive_num_workers_raises_when_nothing_to_compact(
        self, temp_dir: str
    ) -> None:
        path = Path(temp_dir) / "workers_idle"
        _create_small_fragments(path, count=1)

        with pytest.raises(ValueError, match="num_workers must be positive"):
            lr.compact_files(uri=str(path), num_workers=0)


class TestCompactDatabase:
    """Test cases for compact_database functionality."""

    def test_compact_database_empty_database_raises(self) -> None:
        """compact_database raises ValueError when database is empty."""
        with pytest.raises(ValueError, match="database.*non-empty"):
            lr.compact_database(
                database=[],
                namespace_impl="dir",
                namespace_properties={"root": "/tmp"},
            )

    def test_compact_database_missing_namespace_impl_raises(self) -> None:
        """compact_database raises ValueError when namespace_impl is empty."""
        with pytest.raises(ValueError, match="namespace_impl.*required"):
            lr.compact_database(
                database=["my_db"],
                namespace_impl="",
                namespace_properties={"root": "/tmp"},
            )

    def test_compact_database_empty_tables_returns_empty_list(self) -> None:
        """When database has no tables, compact_database returns empty list."""
        mock_response = MagicMock()
        mock_response.tables = []
        mock_response.page_token = None

        mock_namespace = MagicMock()
        mock_namespace.list_tables.return_value = mock_response

        with patch(
            "lance_ray.compaction.get_or_create_namespace",
            return_value=mock_namespace,
        ):
            results = lr.compact_database(
                database=["my_db"],
                namespace_impl="dir",
                namespace_properties={"root": "/tmp"},
            )

        assert results == []
        mock_namespace.list_tables.assert_called_once()
        # list_tables(request) may be called with request as positional or keyword arg
        args, kwargs = mock_namespace.list_tables.call_args
        request = args[0] if args else kwargs.get("request")
        assert request is not None and request.id == ["my_db"]

    def test_compact_database_passes_max_task_retries_to_every_table(self) -> None:
        mock_response = MagicMock()
        mock_response.tables = ["t1", "t2"]
        mock_response.page_token = None
        mock_namespace = MagicMock()
        mock_namespace.list_tables.return_value = mock_response

        with (
            patch(
                "lance_ray.compaction.get_or_create_namespace",
                return_value=mock_namespace,
            ),
            patch("lance_ray.compaction.compact_files") as compact_files,
        ):
            lr.compact_database(
                database=["db"],
                namespace_impl="dir",
                namespace_properties={"root": "/tmp"},
                max_task_retries=3,
            )

        assert [c.kwargs["table_id"] for c in compact_files.call_args_list] == [
            ["db", "t1"],
            ["db", "t2"],
        ]
        retries = {c.kwargs["max_task_retries"] for c in compact_files.call_args_list}
        assert retries == {3}

    def test_compact_database_two_tables_both_compacted(self, temp_dir: str) -> None:
        """compact_database compacts all tables under the given database."""
        import lance_namespace as ln
        from lance_namespace import CreateNamespaceRequest

        database = ["compact_db"]
        table_names = ["table_a", "table_b"]
        compaction_options = CompactionOptions(
            target_rows_per_fragment=100,
            num_threads=1,
        )

        namespace = ln.connect("dir", {"root": temp_dir})
        namespace.create_namespace(CreateNamespaceRequest(id=database))

        for table_name in table_names:
            table_id = database + [table_name]
            fragment1 = pd.DataFrame(
                {"id": range(1, 11), "value": [f"row_{i}" for i in range(1, 11)]}
            )
            fragment2 = pd.DataFrame(
                {"id": range(11, 21), "value": [f"row_{i}" for i in range(11, 21)]}
            )
            first_ray_ds = ray.data.from_pandas(fragment1)
            lr.write_lance(
                first_ray_ds,
                namespace_impl="dir",
                namespace_properties={"root": temp_dir},
                table_id=table_id,
                min_rows_per_file=10,
                max_rows_per_file=10,
            )
            second_ray_ds = ray.data.from_pandas(fragment2)
            lr.write_lance(
                second_ray_ds,
                namespace_impl="dir",
                namespace_properties={"root": temp_dir},
                table_id=table_id,
                mode="append",
                min_rows_per_file=10,
                max_rows_per_file=10,
            )

        from lance_namespace import DescribeTableRequest

        for table_name in table_names:
            table_id = database + [table_name]
            describe_response = namespace.describe_table(
                DescribeTableRequest(id=table_id)
            )
            dataset = lance.dataset(describe_response.location)
            assert len(dataset.get_fragments()) == 2, (
                f"Table {table_id} should start with 2 fragments"
            )

        results = lr.compact_database(
            database=database,
            namespace_impl="dir",
            namespace_properties={"root": temp_dir},
            compaction_options=compaction_options,
            num_workers=2,
        )

        assert len(results) == 2, "Should have compacted 2 tables"
        result_table_ids = [tuple(item["table_id"]) for item in results]
        assert set(result_table_ids) == {
            ("compact_db", "table_a"),
            ("compact_db", "table_b"),
        }, "Should have one result per table"
        for item in results:
            assert item["metrics"] is not None
            assert item["metrics"].fragments_removed == 2
            assert item["metrics"].fragments_added == 1

        for table_name in table_names:
            table_id = database + [table_name]
            describe_response = namespace.describe_table(
                DescribeTableRequest(id=table_id)
            )
            dataset = lance.dataset(describe_response.location)
            assert len(dataset.get_fragments()) == 1, (
                f"Table {table_id} should have 1 fragment after compaction"
            )
            assert dataset.count_rows() == 20
