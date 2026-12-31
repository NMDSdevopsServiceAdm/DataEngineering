import json
from unittest.mock import Mock, call, patch

import polars as pl
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_03_impute as job
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)

PATCH_PATH = "projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_03_impute"


@pytest.fixture
def source_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            IndCqcColumns.location_id: ["1-001"],
            SLVCols.ascwds_starter_rate_rolling_avg: [0.1],
            SLVCols.ascwds_turnover_rate_rolling_avg: [0.2],
            SLVCols.ascwds_vacancy_rate_rolling_avg: [0.3],
            SLVCols.ascwds_starter_rate: [0.1],
            SLVCols.ascwds_turnover_rate: [0.2],
            SLVCols.ascwds_vacancy_rate: [0.3],
            SLVCols.ascwds_starter_rate_imputed: [0.1],
            SLVCols.ascwds_turnover_rate_imputed: [0.2],
            SLVCols.ascwds_vacancy_rate_imputed: [0.3],
        }
    )


class TestMain:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_runs(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
        source_df: pl.DataFrame,
    ):
        mock_read_parquet.side_effect = [
            source_df,
            source_df.select(IndCqcColumns.location_id),
        ]
        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        assert mock_read_parquet.call_count == 2
        mock_read_parquet.assert_has_calls(
            [
                call(source="s3://bucket/my/source/"),
                call(
                    source="s3://bucket/my/compare/",
                    selected_columns=job.COMPARE_COLS_TO_IMPORT,
                ),
            ]
        )
        mock_write_reports.assert_called_once()

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_report_checks_each_rolling_avg_column(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
        source_df: pl.DataFrame,
    ):
        mock_read_parquet.side_effect = [
            source_df,
            source_df.select(IndCqcColumns.location_id),
        ]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        validation_arg = mock_write_reports.call_args[0][0]
        report = json.loads(validation_arg.get_json_report())
        assertions = {(item["assertion_type"], item["column"]) for item in report}

        assert "row_count_match" in {assertion for assertion, _ in assertions}
        for column in job.ROLLING_AVG_COLUMNS:
            assert ("col_vals_not_null", column) in assertions
        assert ("col_vals_ge", SLVCols.ascwds_starter_rate_rolling_avg) in assertions
        assert ("col_vals_ge", SLVCols.ascwds_turnover_rate_rolling_avg) in assertions
        assert (
            "col_vals_between",
            SLVCols.ascwds_vacancy_rate_rolling_avg,
        ) in assertions

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_report_checks_each_imputed_rate_column(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
        source_df: pl.DataFrame,
    ):
        mock_read_parquet.side_effect = [
            source_df,
            source_df.select(IndCqcColumns.location_id),
        ]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        validation_arg = mock_write_reports.call_args[0][0]
        report = json.loads(validation_arg.get_json_report())
        briefs = {item["brief"] for item in report}

        for rate, imputed_rate in job.IMPUTED_RATE_COLUMN_PAIRS:
            assert f"{imputed_rate} is null or greater than or equal to 0" in briefs
            assert f"{imputed_rate} equals {rate} where {rate} is populated" in briefs
        assert (
            f"{SLVCols.ascwds_vacancy_rate_imputed} is null or no more than 0.9 where "
            f"{SLVCols.ascwds_vacancy_rate} is null"
        ) in briefs
