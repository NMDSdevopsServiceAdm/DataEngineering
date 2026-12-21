import json
from datetime import date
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


def build_source_df(relationships_types: list[list[str] | None]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            CQCLClean.location_id: [
                f"1-0000{i}" for i in range(len(relationships_types))
            ],
            Keys.import_date: ["20240101"] * len(relationships_types),
            CQCLClean.relationships_types: relationships_types,
        },
        schema_overrides={CQCLClean.relationships_types: pl.List(pl.String)},
    )


def run_main_and_get_report(source_df: pl.DataFrame) -> list[dict]:
    compare_df = pl.DataFrame(
        {
            Keys.import_date: ["20240101"] * source_df.height,
            CQCLClean.location_id: source_df[CQCLClean.location_id],
        }
    )
    with patch(f"{PATCH_PATH}.vl.write_reports") as mock_write_reports, patch(
        f"{PATCH_PATH}.utils.read_parquet", side_effect=[source_df, compare_df]
    ):
        job.main("bucket", "my/dataset/", "my/reports/", "other/dataset/")

    validation = mock_write_reports.call_args[0][0]
    return json.loads(validation.get_json_report())


class TestMain:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_reads_only_validated_columns_from_source(
        self, mock_read_parquet: Mock, mock_write_reports: Mock
    ):
        source_df = build_source_df([["Predecessor"]])
        mock_read_parquet.side_effect = [source_df, source_df]

        job.main("bucket", "my/dataset/", "my/reports/", "other/dataset/")

        mock_read_parquet.assert_has_calls(
            [
                call(
                    "s3://bucket/my/dataset/",
                    selected_columns=[
                        CQCLClean.location_id,
                        Keys.import_date,
                        CQCLClean.relationships_types,
                    ],
                ),
                call(
                    "s3://bucket/other/dataset/",
                    selected_columns=[Keys.import_date, CQCLClean.location_id],
                ),
            ]
        )
        mock_write_reports.assert_called_once()

    def test_report_includes_expected_validations(self):
        report = run_main_and_get_report(build_source_df([["Predecessor"]]))

        assertion_types = {step["assertion_type"] for step in report}

        assert {
            "row_count_match",
            "col_vals_not_null",
            "col_vals_in_set",
            "rows_distinct",
        } <= assertion_types

    def test_every_step_can_be_evaluated(self):
        report = run_main_and_get_report(build_source_df([["Predecessor"]]))

        assert not [step["i"] for step in report if step.get("eval_error")]

    def test_all_steps_pass_when_data_is_valid(self):
        report = run_main_and_get_report(
            build_source_df([["Predecessor"], ["Successor"]])
        )

        assert all(step["all_passed"] for step in report)

    def test_relationships_types_check_fails_when_a_value_is_null(self):
        report = run_main_and_get_report(build_source_df([["Predecessor"], None]))

        failed_columns = [step["column"] for step in report if not step["all_passed"]]
        assert failed_columns == ["relationships_types_is_not_null"]

    def test_rows_distinct_check_fails_for_duplicate_location_and_import_date(self):
        source_df = pl.DataFrame(
            {
                CQCLClean.location_id: ["1-00001", "1-00001"],
                Keys.import_date: ["20240101", "20240101"],
                CQCLClean.relationships_types: [["Predecessor"], ["Predecessor"]],
            }
        )

        report = run_main_and_get_report(source_df)

        distinct_step = next(
            s for s in report if s["assertion_type"] == "rows_distinct"
        )
        assert distinct_step["all_passed"] is False
