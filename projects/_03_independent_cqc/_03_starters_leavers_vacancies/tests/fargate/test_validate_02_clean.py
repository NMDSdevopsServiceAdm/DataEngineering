import json
from datetime import date
from unittest.mock import Mock, call, patch

import polars as pl
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_02_clean as job
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.categorical_column_values import (
    LeaversFilteringRule,
    StartersFilteringRule,
    VacanciesFilteringRule,
)

PATCH_PATH = "projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_02_clean"


class TestMain:
    @pytest.fixture(autouse=True)
    def setup(self):
        source_schema = {
            IndCqcColumns.location_id: pl.String,
            IndCqcColumns.establishment_id: pl.String,
            IndCqcColumns.cqc_location_import_date: pl.Date,
            EmpStatus.estimated_employees: pl.Float64,
            SLVCols.ascwds_starters: pl.Int64,
            SLVCols.ascwds_leavers: pl.Int64,
            SLVCols.ascwds_vacancies: pl.Int64,
            SLVCols.ascwds_starters_clean: pl.Int64,
            SLVCols.ascwds_leavers_clean: pl.Int64,
            SLVCols.ascwds_vacancies_clean: pl.Int64,
            SLVCols.ascwds_turnover_rate: pl.Float32,
            SLVCols.ascwds_starter_rate: pl.Float32,
            SLVCols.ascwds_vacancy_rate: pl.Float32,
            SLVCols.ascwds_starter_rate_for_rolling_avg: pl.Float32,
            SLVCols.ascwds_turnover_rate_for_rolling_avg: pl.Float32,
            SLVCols.ascwds_vacancy_rate_for_rolling_avg: pl.Float32,
            SLVCols.ascwds_starters_filtering_rule: pl.Categorical,
            SLVCols.ascwds_leavers_filtering_rule: pl.Categorical,
            SLVCols.ascwds_vacancies_filtering_rule: pl.Categorical,
        }
        source_rows = [
            (
                "1-001",
                "1",
                date(2025, 1, 1),
                10.0,
                1,
                1,
                1,
                1,
                1,
                1,
                0.1,
                0.2,
                0.3,
                0.2,
                0.1,
                0.3,
                StartersFilteringRule.populated,
                LeaversFilteringRule.populated,
                VacanciesFilteringRule.populated,
            ),
        ]
        self.source_df = pl.DataFrame(source_rows, source_schema, orient="row")
        self.compare_df = self.source_df.select([IndCqcColumns.location_id])

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_runs(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        mock_read_parquet.side_effect = [self.source_df, self.compare_df]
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
    def test_validation_report_includes_expected_validations(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        mock_read_parquet.side_effect = [self.source_df, self.compare_df]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        validation_arg = mock_write_reports.call_args[0][0]
        report_json = json.loads(validation_arg.get_json_report())

        assertion_types_present = {item["assertion_type"] for item in report_json}

        expected_assertions = {
            "row_count_match",
            "col_vals_ge",
            "col_vals_between",
            "col_vals_in_set",
            "col_vals_expr",
        }

        for assertion in expected_assertions:
            assert (
                assertion in assertion_types_present
            ), f"{assertion} not found in validation report"

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_flags_rows_where_cleaned_breaks_rules(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        # cleaned populated but rule says missing, and cleaned differs from raw
        bad_df = self.source_df.with_columns(
            pl.lit(StartersFilteringRule.missing_data)
            .cast(pl.Categorical)
            .alias(SLVCols.ascwds_starters_filtering_rule),
            pl.lit(99).alias(SLVCols.ascwds_leavers_clean),
        )
        mock_read_parquet.side_effect = [bad_df, self.compare_df]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report_json = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        failed_briefs = {item["brief"] for item in report_json if item["n_failed"] > 0}
        assert failed_briefs == {
            "ascwds_starters_clean is populated exactly when ascwds_starters_filtering_rule is populated",
            "ascwds_leavers_clean equals ascwds_leavers where populated",
        }

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_flags_rate_copies_breaking_minimum_rules(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        # 5 employees is below the workplace minimum, so every copy should be
        # null; the starter copy also differs from its rate
        bad_df = self.source_df.with_columns(
            pl.lit(5.0).alias(EmpStatus.estimated_employees),
            pl.lit(0.9, dtype=pl.Float32).alias(
                SLVCols.ascwds_starter_rate_for_rolling_avg
            ),
        )
        mock_read_parquet.side_effect = [bad_df, self.compare_df]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report_json = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        failed_briefs = {item["brief"] for item in report_json if item["n_failed"] > 0}
        assert failed_briefs == {
            "ascwds_starter_rate_for_rolling_avg is null or equals ascwds_starter_rate",
            "ascwds_starter_rate_for_rolling_avg is null where a minimum employees is not met",
            "ascwds_turnover_rate_for_rolling_avg is null where a minimum employees is not met",
            "ascwds_vacancy_rate_for_rolling_avg is null where a minimum employees is not met",
        }

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_flags_missing_copy_and_out_of_range_copies(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        # minimums met but the starter copy is null while its rate is populated;
        # turnover copy is negative and vacancy copy is above 1
        bad_df = self.source_df.with_columns(
            pl.lit(None, dtype=pl.Float32).alias(
                SLVCols.ascwds_starter_rate_for_rolling_avg
            ),
            pl.lit(-1.0, dtype=pl.Float32).alias(SLVCols.ascwds_turnover_rate),
            pl.lit(-1.0, dtype=pl.Float32).alias(
                SLVCols.ascwds_turnover_rate_for_rolling_avg
            ),
            pl.lit(1.5, dtype=pl.Float32).alias(SLVCols.ascwds_vacancy_rate),
            pl.lit(1.5, dtype=pl.Float32).alias(
                SLVCols.ascwds_vacancy_rate_for_rolling_avg
            ),
        )
        mock_read_parquet.side_effect = [bad_df, self.compare_df]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report_json = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        failed_briefs = {item["brief"] for item in report_json if item["n_failed"] > 0}
        assert failed_briefs == {
            "ascwds_starter_rate_for_rolling_avg is populated where ascwds_starter_rate is and minimums are met",
            "ascwds_turnover_rate is greater than or equal to 0",
            "ascwds_turnover_rate_for_rolling_avg is greater than or equal to 0",
            "ascwds_vacancy_rate is between 0 and 1",
            "ascwds_vacancy_rate_for_rolling_avg is between 0 and 1",
        }

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_sums_employees_across_workplace_roles(
        self,
        mock_read_parquet: Mock,
        mock_write_reports: Mock,
    ):
        # two roles of 5 employees: each row is below 10 but the workplace
        # total of 10 meets the minimum, so populated copies pass
        two_role_df = pl.concat([self.source_df, self.source_df]).with_columns(
            pl.lit(5.0).alias(EmpStatus.estimated_employees)
        )
        mock_read_parquet.side_effect = [two_role_df, two_role_df]

        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        report_json = json.loads(mock_write_reports.call_args[0][0].get_json_report())
        assert all(item["n_failed"] == 0 for item in report_json)
