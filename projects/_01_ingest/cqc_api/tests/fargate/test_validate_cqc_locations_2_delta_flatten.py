import json
from unittest.mock import Mock, call, patch

import polars as pl

import projects._01_ingest.cqc_api.fargate.validate_cqc_locations_2_delta_flatten as job
from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedColumns as CQCLClean,
)
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys

PATCH_PATH = (
    "projects._01_ingest.cqc_api.fargate.validate_cqc_locations_2_delta_flatten"
)


def build_source_df(location_ids: list[str]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            CQCLClean.location_id: location_ids,
            Keys.import_date: ["20240101"] * len(location_ids),
        }
    )


def run_main_and_get_report(source_df: pl.DataFrame) -> list[dict]:
    compare_df = source_df.select(Keys.import_date, CQCLClean.location_id)
    with patch(f"{PATCH_PATH}.vl.write_reports") as mock_write_reports, patch(
        f"{PATCH_PATH}.utils.read_parquet", side_effect=[source_df, compare_df]
    ):
        job.main("bucket", "my/dataset/", "my/reports/", "other/dataset/")

    validation = mock_write_reports.call_args[0][0]
    return json.loads(validation.get_json_report())


class TestMain:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_reads_only_validated_columns(
        self, mock_read_parquet: Mock, mock_write_reports: Mock
    ):
        source_df = build_source_df(["1-00001"])
        mock_read_parquet.side_effect = [source_df, source_df]

        job.main("bucket", "my/dataset/", "my/reports/", "other/dataset/")

        mock_read_parquet.assert_has_calls(
            [
                call(
                    "s3://bucket/my/dataset/",
                    selected_columns=[CQCLClean.location_id, Keys.import_date],
                ),
                call(
                    "s3://bucket/other/dataset/",
                    selected_columns=[Keys.import_date, CQCLClean.location_id],
                ),
            ]
        )
        mock_write_reports.assert_called_once()

    def test_report_includes_expected_validations(self):
        report = run_main_and_get_report(build_source_df(["1-00001"]))

        assertion_types = {step["assertion_type"] for step in report}

        assert {"row_count_match", "col_vals_not_null", "rows_distinct"} <= (
            assertion_types
        )

    def test_every_step_can_be_evaluated(self):
        report = run_main_and_get_report(build_source_df(["1-00001"]))

        assert not [step["i"] for step in report if step.get("eval_error")]

    def test_all_steps_pass_when_data_is_valid(self):
        report = run_main_and_get_report(build_source_df(["1-00001", "1-00002"]))

        assert all(step["all_passed"] for step in report)

    def test_rows_distinct_check_fails_for_duplicate_location_and_import_date(self):
        report = run_main_and_get_report(build_source_df(["1-00001", "1-00001"]))

        distinct_step = next(
            step for step in report if step["assertion_type"] == "rows_distinct"
        )
        assert distinct_step["all_passed"] is False
