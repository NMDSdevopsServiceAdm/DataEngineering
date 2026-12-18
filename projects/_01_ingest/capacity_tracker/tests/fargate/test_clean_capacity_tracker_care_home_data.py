from unittest.mock import Mock, patch

import polars as pl
import pytest

import projects._01_ingest.capacity_tracker.fargate.clean_capacity_tracker_care_home_data as job
from projects._01_ingest.capacity_tracker.unittest_data.capacity_tracker_test_file_data import (
    CLEAN_CARE_HOME_MAIN_INPUT_DATA,
)
from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerCareHomeCleanColumns as CTCHClean,
)
from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerCareHomeColumns as CTCH,
)

PATCH_PATH = (
    "projects._01_ingest.capacity_tracker.fargate.clean_capacity_tracker_care_home_data"
)


class TestMain:
    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_main_cleans_and_sinks_care_home_data(
        self, scan_parquet_mock: Mock, sink_to_parquet_mock: Mock
    ):
        scan_parquet_mock.return_value = pl.LazyFrame(CLEAN_CARE_HOME_MAIN_INPUT_DATA)

        job.main("source", "destination")

        sink_to_parquet_mock.assert_called_once()
        returned_lf = sink_to_parquet_mock.call_args[0][0]
        assert sink_to_parquet_mock.call_args[0][1] == "destination"
        assert CTCHClean.care_home in returned_lf.collect_schema().names()
        assert (
            CTCHClean.ct_care_home_total_employed
            in returned_lf.collect_schema().names()
        )
        assert returned_lf.collect()[CTCHClean.hours_agency][0] == 12.5

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    @pytest.mark.parametrize(
        "raw_value, expected_value",
        [
            pytest.param("1001", None, id="nulls_value_above_upper_bound"),
            pytest.param("1000", 1000, id="keeps_value_at_upper_bound"),
            pytest.param("0", 0, id="keeps_zero_as_there_is_no_lower_bound"),
            pytest.param(None, None, id="keeps_null_as_null"),
        ],
    )
    def test_main_bounds_directly_employed_values(
        self,
        scan_parquet_mock: Mock,
        sink_to_parquet_mock: Mock,
        raw_value: str | None,
        expected_value: int | None,
    ):
        scan_parquet_mock.return_value = pl.LazyFrame(
            {**CLEAN_CARE_HOME_MAIN_INPUT_DATA, CTCH.nurses_employed: [raw_value]}
        )

        job.main("source", "destination")

        returned_df = sink_to_parquet_mock.call_args[0][0].collect()
        assert returned_df[CTCH.nurses_employed][0] == expected_value
