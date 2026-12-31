import json
from unittest.mock import Mock, call, patch

import polars as pl
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_03_impute as job
from projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.impute_utils import (
    MAX_VACANCY_ESTIMATE,
)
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
            f"{SLVCols.ascwds_vacancy_rate_imputed} is null or no more than "
            f"{MAX_VACANCY_ESTIMATE} where {SLVCols.ascwds_vacancy_rate} is null"
        ) in briefs

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_imputed_rate_checks_pass_for_valid_rows(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
        source_df: pl.DataFrame,
    ):
        # submitted, estimated, estimate at the cap, and null with nothing to fill from
        valid_df = pl.DataFrame(
            {
                IndCqcColumns.location_id: ["1-001"] * 4,
                SLVCols.ascwds_starter_rate_rolling_avg: [0.1] * 4,
                SLVCols.ascwds_turnover_rate_rolling_avg: [0.2] * 4,
                SLVCols.ascwds_vacancy_rate_rolling_avg: [0.3] * 4,
                SLVCols.ascwds_starter_rate: [0.1, None, None, None],
                SLVCols.ascwds_turnover_rate: [0.2, None, None, None],
                SLVCols.ascwds_vacancy_rate: [0.95, None, None, None],
                SLVCols.ascwds_starter_rate_imputed: [0.1, 0.0, 0.5, None],
                SLVCols.ascwds_turnover_rate_imputed: [0.2, 0.0, 0.5, None],
                SLVCols.ascwds_vacancy_rate_imputed: [
                    0.95,
                    0.5,
                    MAX_VACANCY_ESTIMATE,
                    None,
                ],
            }
        )
        mock_read_parquet.side_effect = [
            valid_df,
            valid_df.select(IndCqcColumns.location_id),
        ]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        assert [item["brief"] for item in report if not item["all_passed"]] == []

    @pytest.mark.parametrize(
        "imputed_column, bad_values",
        [
            (SLVCols.ascwds_starter_rate_imputed, [-0.1, 0.5]),
            (SLVCols.ascwds_starter_rate_imputed, [0.7, 0.5]),
            (SLVCols.ascwds_vacancy_rate_imputed, [0.95, 0.5]),
        ],
        ids=["negative", "differs_from_submitted", "vacancy_estimate_over_cap"],
    )
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_imputed_rate_checks_fail_for_invalid_rows(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
        imputed_column: str,
        bad_values: list,
    ):
        is_vacancy = imputed_column == SLVCols.ascwds_vacancy_rate_imputed
        invalid_df = pl.DataFrame(
            {
                IndCqcColumns.location_id: ["1-001"] * 2,
                SLVCols.ascwds_starter_rate_rolling_avg: [0.1] * 2,
                SLVCols.ascwds_turnover_rate_rolling_avg: [0.2] * 2,
                SLVCols.ascwds_vacancy_rate_rolling_avg: [0.3] * 2,
                SLVCols.ascwds_starter_rate: (
                    [0.5, None] if not is_vacancy else [None] * 2
                ),
                SLVCols.ascwds_turnover_rate: [None] * 2,
                SLVCols.ascwds_vacancy_rate: [None] * 2,
                SLVCols.ascwds_starter_rate_imputed: [None] * 2,
                SLVCols.ascwds_turnover_rate_imputed: [None] * 2,
                SLVCols.ascwds_vacancy_rate_imputed: [None] * 2,
            }
        ).with_columns(pl.Series(imputed_column, bad_values))
        mock_read_parquet.side_effect = [
            invalid_df,
            invalid_df.select(IndCqcColumns.location_id),
        ]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        assert any(not item["all_passed"] for item in report)
