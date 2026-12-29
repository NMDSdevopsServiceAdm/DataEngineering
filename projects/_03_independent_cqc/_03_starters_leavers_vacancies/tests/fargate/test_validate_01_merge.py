import json
from unittest.mock import Mock, call, patch

import polars as pl

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_01_merge as job
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.categorical_columns_by_dataset import (
    EstimatedIndCQCFilledPostsByJobRoleCategoricalValues as CatValues,
)
from utils.column_values.categorical_columns_by_dataset import (
    SLVPrepareCategoricalValues,
)

PATCH_PATH = "projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.validate_01_merge"


class TestMain:
    def setup_method(self):
        source_schema = {
            IndCqcColumns.location_id: pl.String,
            IndCqcColumns.provider_id: pl.String,
            IndCqcColumns.primary_service_type: pl.String,
            IndCqcColumns.current_region: pl.String,
            IndCqcColumns.current_cssr: pl.String,
            IndCqcColumns.published_job_role_label: pl.String,
            SLVCols.ascwds_workplace_employees: pl.Int64,
            SLVCols.ascwds_worker_employees: pl.Int64,
        }
        source_rows = [
            (
                "1-001",
                "1-1001",
                CatValues.primary_service_type_column_values.categorical_values[0],
                CatValues.current_region_column_values.categorical_values[0],
                CatValues.current_cssr_column_values.categorical_values[0],
                SLVPrepareCategoricalValues.published_job_role_labels_column_values.categorical_values[
                    0
                ],
                10,
                9,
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

        assert assertion_types_present == {
            "row_count_match",
            "col_vals_ge",
            "col_vals_not_null",
            "col_vals_in_set",
            "specially",
        }
