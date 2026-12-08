import json
from datetime import date
from unittest.mock import Mock, call, patch

import pointblank as pb
import polars as pl
import pytest

import projects._02_sfc_internal._02_cqc_coverage.fargate.validate_merge_coverage_data as job
from projects._02_sfc_internal.unittest_data.polars_sfc_test_file_data import (
    ValidateMergeCoverageData as Data,
)
from projects._02_sfc_internal.unittest_data.polars_sfc_test_file_schemas import (
    ValidateMergeCoverageSchemas as Schemas,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys

PATCH_PATH = (
    "projects._02_sfc_internal._02_cqc_coverage.fargate.validate_merge_coverage_data"
)

SHARED_ASSERTIONS = {
    "col_vals_not_null",
    "col_exists",
    "col_vals_ge",
    "col_vals_between",
    "col_vals_in_set",
    "specially",
}


def merged_coverage_df() -> pl.DataFrame:
    return pl.DataFrame(
        Data.merged_coverage_rows,
        Schemas.merged_coverage_schema,
        strict=False,
        orient="row",
    )


def monthly_coverage_df() -> pl.DataFrame:
    return merged_coverage_df().filter(
        pl.col(IndCqcColumns.cqc_location_import_date) == date(2024, 1, 1)
    )


def report_steps(validation: pb.Validate) -> list[dict]:
    return json.loads(validation.get_json_report())


class TestMain:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.validate_monthly_coverage_data")
    @patch(f"{PATCH_PATH}.validate_merged_coverage_data")
    def test_writes_both_reports_when_validations_pass(
        self,
        validate_merged_mock: Mock,
        validate_monthly_mock: Mock,
        write_reports_mock: Mock,
    ):
        job.main("bucket", "merged/", "merged_reports/", "cmp/", "month/", "month_rep/")

        validate_merged_mock.assert_called_once_with("bucket", "merged/", "cmp/")
        validate_monthly_mock.assert_called_once_with("bucket", "month/", "merged/")
        assert write_reports_mock.call_args_list == [
            call(validate_merged_mock.return_value, "bucket", "merged_reports/"),
            call(validate_monthly_mock.return_value, "bucket", "month_rep/"),
        ]

    @patch(f"{PATCH_PATH}.vl.write_reports", side_effect=AssertionError)
    @patch(f"{PATCH_PATH}.validate_monthly_coverage_data")
    @patch(f"{PATCH_PATH}.validate_merged_coverage_data")
    def test_raises_without_validating_monthly_when_merged_fails(
        self,
        validate_merged_mock: Mock,
        validate_monthly_mock: Mock,
        write_reports_mock: Mock,
    ):
        with pytest.raises(AssertionError):
            job.main(
                "bucket", "merged/", "merged_reports/", "cmp/", "month/", "month_rep/"
            )

        validate_monthly_mock.assert_not_called()
        write_reports_mock.assert_called_once()

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.validate_monthly_coverage_data")
    @patch(f"{PATCH_PATH}.validate_merged_coverage_data")
    def test_raises_when_monthly_fails(
        self,
        validate_merged_mock: Mock,
        validate_monthly_mock: Mock,
        write_reports_mock: Mock,
    ):
        write_reports_mock.side_effect = [None, AssertionError]

        with pytest.raises(AssertionError):
            job.main(
                "bucket", "merged/", "merged_reports/", "cmp/", "month/", "month_rep/"
            )

        assert write_reports_mock.call_count == 2


class TestValidateMergedCoverageData:
    @patch(f"{PATCH_PATH}.calculate_expected_size_of_merged_coverage_dataset")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_includes_expected_checks(
        self, read_parquet_mock: Mock, expected_size_mock: Mock
    ):
        read_parquet_mock.side_effect = [merged_coverage_df(), pl.DataFrame()]
        expected_size_mock.return_value = 4

        validation = job.validate_merged_coverage_data("bucket", "my/dataset/", "cmp/")

        assertions = {step["assertion_type"] for step in report_steps(validation)}
        assert assertions >= SHARED_ASSERTIONS | {"row_count_match", "rows_distinct"}

    @patch(f"{PATCH_PATH}.calculate_expected_size_of_merged_coverage_dataset")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_reads_source_and_compare_datasets(
        self, read_parquet_mock: Mock, expected_size_mock: Mock
    ):
        read_parquet_mock.side_effect = [merged_coverage_df(), pl.DataFrame()]
        expected_size_mock.return_value = 4

        job.validate_merged_coverage_data("bucket", "my/dataset/", "cmp/")

        assert read_parquet_mock.call_args_list == [
            call("s3://bucket/my/dataset/", exclude_complex_types=True),
            call("s3://bucket/cmp/"),
        ]

    @patch(f"{PATCH_PATH}.calculate_expected_size_of_merged_coverage_dataset")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_rows_distinct_on_location_and_import_date(
        self, read_parquet_mock: Mock, expected_size_mock: Mock
    ):
        read_parquet_mock.side_effect = [merged_coverage_df(), pl.DataFrame()]
        expected_size_mock.return_value = 4

        validation = job.validate_merged_coverage_data("bucket", "my/dataset/", "cmp/")

        distinct_step = report_steps(validation)[1]
        assert distinct_step["assertion_type"] == "rows_distinct"
        assert distinct_step["column"] == [
            IndCqcColumns.location_id,
            IndCqcColumns.cqc_location_import_date,
        ]


class TestLatLongNotNullChecks:
    @pytest.mark.parametrize(
        "column",
        [
            IndCqcColumns.current_latitude,
            IndCqcColumns.current_longitude,
            IndCqcColumns.contemporary_latitude,
            IndCqcColumns.contemporary_longitude,
        ],
    )
    @patch(f"{PATCH_PATH}.calculate_expected_size_of_merged_coverage_dataset")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_not_null_check_fails_when_column_has_null(
        self, read_parquet_mock: Mock, expected_size_mock: Mock, column: str
    ):
        merged_df = merged_coverage_df().with_columns(
            pl.when(pl.int_range(pl.len()) == 0)
            .then(None)
            .otherwise(pl.col(column))
            .alias(column)
        )
        read_parquet_mock.side_effect = [merged_df, pl.DataFrame()]
        expected_size_mock.return_value = 4

        validation = job.validate_merged_coverage_data("bucket", "my/dataset/", "cmp/")

        step = next(
            s
            for s in report_steps(validation)
            if s["assertion_type"] == "col_vals_not_null" and s["column"] == column
        )
        assert step["all_passed"] is False

    @patch(f"{PATCH_PATH}.calculate_expected_size_of_merged_coverage_dataset")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_not_null_checks_pass_when_lat_long_populated(
        self, read_parquet_mock: Mock, expected_size_mock: Mock
    ):
        read_parquet_mock.side_effect = [merged_coverage_df(), pl.DataFrame()]
        expected_size_mock.return_value = 4

        validation = job.validate_merged_coverage_data("bucket", "my/dataset/", "cmp/")

        lat_long_steps = [
            s
            for s in report_steps(validation)
            if s["assertion_type"] == "col_vals_not_null"
            and s["column"]
            in {
                IndCqcColumns.current_latitude,
                IndCqcColumns.current_longitude,
                IndCqcColumns.contemporary_latitude,
                IndCqcColumns.contemporary_longitude,
            }
        ]
        assert len(lat_long_steps) == 4
        assert all(s["all_passed"] for s in lat_long_steps)


class TestValidateMonthlyCoverageData:
    @patch(f"{PATCH_PATH}.count_rows_on_import_date", return_value=2)
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_includes_expected_checks(
        self, read_parquet_mock: Mock, count_rows_mock: Mock
    ):
        read_parquet_mock.return_value = monthly_coverage_df()

        validation = job.validate_monthly_coverage_data("bucket", "month/", "merged/")

        assertions = {step["assertion_type"] for step in report_steps(validation)}
        assert assertions >= SHARED_ASSERTIONS | {"row_count_match", "rows_distinct"}

    @patch(f"{PATCH_PATH}.count_rows_on_import_date", return_value=2)
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_counts_merged_rows_on_the_monthly_import_date(
        self, read_parquet_mock: Mock, count_rows_mock: Mock
    ):
        read_parquet_mock.return_value = monthly_coverage_df()

        job.validate_monthly_coverage_data("bucket", "month/", "merged/")

        read_parquet_mock.assert_called_once_with(
            "s3://bucket/month/", exclude_complex_types=True
        )
        count_rows_mock.assert_called_once_with("s3://bucket/merged/", date(2024, 1, 1))

    @patch(f"{PATCH_PATH}.count_rows_on_import_date", return_value=2)
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_rows_distinct_on_location_id(
        self, read_parquet_mock: Mock, count_rows_mock: Mock
    ):
        read_parquet_mock.return_value = monthly_coverage_df()

        validation = job.validate_monthly_coverage_data("bucket", "month/", "merged/")

        distinct_step = report_steps(validation)[2]
        assert distinct_step["assertion_type"] == "rows_distinct"
        assert distinct_step["column"] == [IndCqcColumns.location_id]


class TestCountRowsOnImportDate:
    @pytest.mark.parametrize(
        "import_date, expected_count",
        [
            pytest.param(date(2024, 1, 1), 2, id="counts_rows_on_date"),
            pytest.param(date(2024, 3, 1), 0, id="zero_when_date_absent"),
        ],
    )
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_returns_row_count_for_import_date(
        self, scan_parquet_mock: Mock, import_date, expected_count
    ):
        scan_parquet_mock.return_value = merged_coverage_df().lazy()

        result = job.count_rows_on_import_date("s3://bucket/merged/", import_date)

        assert result == expected_count
        scan_parquet_mock.assert_called_once_with(
            "s3://bucket/merged/",
            selected_columns=[IndCqcColumns.cqc_location_import_date],
        )


class TestCalculateExpectedSizeOfMergedCoverageDataset:
    def test_returns_expected_row_count(self):
        schema = pl.Schema(
            [
                (IndCqcColumns.location_id, pl.String()),
                (IndCqcColumns.cqc_location_import_date, pl.Date()),
                (IndCqcColumns.name, pl.String()),
                (IndCqcColumns.postcode, pl.String()),
                (IndCqcColumns.care_home, pl.String()),
                (Keys.year, pl.Int32()),
                (Keys.month, pl.Int32()),
                (Keys.day, pl.Int32()),
            ]
        )
        input_df = pl.DataFrame(
            data=Data.calculate_expected_size_rows,
            schema=schema,
            orient="row",
        )

        result = job.calculate_expected_size_of_merged_coverage_dataset(input_df)

        assert result == Data.expected_row_count
