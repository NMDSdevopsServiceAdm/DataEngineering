import unittest
from unittest.mock import Mock, patch

import polars as pl
import polars.testing as pl_testing
import pytest

from projects._01_ingest.cqc_api.fargate.utils import convert_delta_to_full_utils as job
from projects._01_ingest.unittest_data.polars_ingest_test_file_data import (
    ConvertDeltaToFullUtilsData as Data,
)
from projects._01_ingest.unittest_data.polars_ingest_test_file_schema import (
    ConvertDeltaToFullUtilsSchema as Schemas,
)
from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedColumns as CQCLClean,
)

PATCH_PATH = "projects._01_ingest.cqc_api.fargate.utils.convert_delta_to_full_utils"


class AllocateImportDatesTests(unittest.TestCase):
    def setUp(self) -> None:
        self.delta_dates = [20250101, 20250201, 20250301]

    @patch(f"{PATCH_PATH}.file_utils.list_s3_parquet_import_dates")
    def test_allocate_import_dates_when_processed_list_populated(
        self, list_s3_mock: Mock
    ):
        processed_dates = [20250101]
        list_s3_mock.side_effect = [self.delta_dates, processed_dates]

        returned_dates_to_process, returned_processed_dates = job.allocate_import_dates(
            "s3://delta_path", "s3://full_path"
        )

        self.assertEqual(list_s3_mock.call_count, 2)

        self.assertEqual(returned_dates_to_process, [20250201, 20250301])
        self.assertEqual(returned_processed_dates, processed_dates)

    @patch(f"{PATCH_PATH}.file_utils.list_s3_parquet_import_dates")
    def test_allocate_import_dates_when_processed_list_empty(self, list_s3_mock: Mock):
        processed_dates = []
        list_s3_mock.side_effect = [self.delta_dates, processed_dates]

        returned_dates_to_process, returned_processed_dates = job.allocate_import_dates(
            "s3://delta_path", "s3://full_path"
        )

        self.assertEqual(list_s3_mock.call_count, 2)

        self.assertEqual(returned_dates_to_process, self.delta_dates)
        self.assertEqual(returned_processed_dates, processed_dates)


class LoadLatestSnapshotTests(unittest.TestCase):
    def test_load_latest_snapshot_when_no_existing_snapshots(self):
        result = job.load_latest_snapshot("s3://some_path", [])
        self.assertIsNone(result)

    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_load_latest_snapshot_returns_latest_lf(self, scan_parquet_mock: Mock):
        lf = pl.LazyFrame(
            data=Data.load_latest_snapshot,
            schema=Schemas.load_latest_snapshot_schema,
        )
        scan_parquet_mock.return_value = lf

        returned_lf = job.load_latest_snapshot(
            "s3://some_path", Data.load_latest_snapshot_existing_dates
        )

        expected_lf = pl.LazyFrame(
            data=Data.expected_load_latest_snapshot,
            schema=Schemas.load_latest_snapshot_schema,
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


@pytest.fixture
def full_lf() -> pl.LazyFrame:
    return pl.LazyFrame(
        data=Data.create_full_snapshot_full_lf,
        schema=Schemas.create_full_snapshot_schema,
    )


@pytest.fixture
def delta_lf() -> pl.LazyFrame:
    return pl.LazyFrame(
        data=Data.create_full_snapshot_delta_lf,
        schema=Schemas.create_full_snapshot_schema,
    )


class TestCreateFullSnapshot:
    def test_returns_delta_when_no_full(self, delta_lf: pl.LazyFrame):
        returned_lf = job.create_full_snapshot(None, delta_lf, CQCLClean.location_id)

        pl_testing.assert_frame_equal(returned_lf, delta_lf)

    def test_keeps_latest_record_per_key(
        self, full_lf: pl.LazyFrame, delta_lf: pl.LazyFrame
    ):
        returned_lf = job.create_full_snapshot(full_lf, delta_lf, CQCLClean.location_id)

        expected_lf = pl.LazyFrame(
            data=Data.expected_create_full_snapshot_lf,
            schema=Schemas.create_full_snapshot_schema,
        )

        pl_testing.assert_frame_equal(
            returned_lf.sort(CQCLClean.location_id),
            expected_lf.sort(CQCLClean.location_id),
        )

    def test_merges_when_snapshot_structs_differ_from_delta(self):
        full_lf = pl.LazyFrame(
            {"id": ["a"], "s": [{"x": "1", "y": "2"}], "l": [[{"p": "1", "q": "2"}]]}
        )
        delta_lf = pl.LazyFrame(
            {
                "id": ["b"],
                "s": [{"x": "1", "y": "2", "z": "3"}],
                "l": [[{"q": "2", "p": "1"}]],
            }
        )

        returned_lf = job.create_full_snapshot(full_lf, delta_lf, "id")

        assert returned_lf.sort("id").collect().to_dicts() == [
            {
                "id": "a",
                "s": {"x": "1", "y": "2", "z": None},
                "l": [{"q": "2", "p": "1"}],
            },
            {
                "id": "b",
                "s": {"x": "1", "y": "2", "z": "3"},
                "l": [{"q": "2", "p": "1"}],
            },
        ]


class TestAlignToDeltaSchema:
    def test_raises_when_columns_differ(self):
        full_lf = pl.LazyFrame({"id": ["a"]})
        delta_lf = pl.LazyFrame({"id": ["a"], "extra": ["b"]})

        with pytest.raises(ValueError, match="columns differ"):
            job.align_to_delta_schema(full_lf, delta_lf)

    def test_raises_when_non_struct_dtype_differs(self):
        full_lf = pl.LazyFrame({"id": ["a"], "n": ["not_a_number"]})
        delta_lf = pl.LazyFrame({"id": ["a"], "n": [1]})

        with pytest.raises(ValueError, match="Non-struct dtype mismatch"):
            job.align_to_delta_schema(full_lf, delta_lf)

    def test_matches_delta_column_order(self):
        full_lf = pl.LazyFrame({"b": [1], "a": [2]})
        delta_lf = pl.LazyFrame({"a": [2], "b": [1]})

        returned_lf = job.align_to_delta_schema(full_lf, delta_lf)

        assert returned_lf.collect_schema().names() == ["a", "b"]


@pytest.mark.parametrize(
    "dtype, expected",
    [
        (pl.Struct({"a": pl.String}), True),
        (pl.List(pl.Struct({"a": pl.String})), True),
        (pl.List(pl.String), False),
        (pl.String, False),
    ],
)
def test_is_struct_based(dtype: pl.DataType, expected: bool):
    assert job.is_struct_based(dtype) is expected


class ApplyPartitionsTests(unittest.TestCase):
    def test_apply_partitions_when_import_date_is_int(self):
        lf = pl.LazyFrame(
            data=Data.apply_partitions,
            schema=Schemas.apply_partitions_schema,
        )

        returned_lf = job.apply_partitions(lf, Data.apply_partitions_import_date_int)

        expected_lf = pl.LazyFrame(
            data=Data.expected_apply_partitions,
            schema=Schemas.apply_partitions_schema,
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    def test_apply_partitions_when_import_date_is_str(self):
        lf = pl.LazyFrame(
            data=Data.apply_partitions,
            schema=Schemas.apply_partitions_schema,
        )

        returned_lf = job.apply_partitions(lf, Data.apply_partitions_import_date_str)

        expected_lf = pl.LazyFrame(
            data=Data.expected_apply_partitions,
            schema=Schemas.apply_partitions_schema,
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)
