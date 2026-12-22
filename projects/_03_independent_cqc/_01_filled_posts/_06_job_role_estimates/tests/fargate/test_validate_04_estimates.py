import json
from collections import Counter
from datetime import date
from unittest.mock import Mock, call, patch

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._01_filled_posts._06_job_role_estimates.fargate.validate_04_estimates as job
from polars_utils.column_types import CategoricalColumnTypes
from projects._03_independent_cqc._01_filled_posts.unittest_data.polars_ind_cqc_test_file_data import (
    ValidateJobRoleRatiosMergedData as Data,
)
from projects._03_independent_cqc._01_filled_posts.unittest_data.polars_ind_cqc_test_file_schemas import (
    ValidateJobRoleRatiosMergedSchemas as Schemas,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns, PartitionKeys
from utils.column_values.ascwds_labelled_vocab import MainJobRoleLabels
from utils.column_values.categorical_columns_by_dataset import (
    EstimatedIndCQCFilledPostsByJobRoleCategoricalValues as CatValues,
)
from utils.column_values.categorical_column_values import (
    JobGroupLabels,
    PrimaryServiceType,
)

PATCH_PATH = "projects._03_independent_cqc._01_filled_posts._06_job_role_estimates.fargate.validate_04_estimates"


INDEX_SCHEMA = {
    IndCqcColumns.id_per_locationid_import_date: pl.UInt32,
    IndCqcColumns.id_per_locationid_import_date_job_role: pl.String,
    IndCqcColumns.location_id: CategoricalColumnTypes.LocationCatType,
    IndCqcColumns.cqc_location_import_date: pl.Date,
    IndCqcColumns.main_job_role_clean_labelled: CategoricalColumnTypes.JobRoleCatType,
}

SOURCE_SCHEMA = {
    IndCqcColumns.id_per_locationid_import_date_job_role: pl.String,
    IndCqcColumns.location_id: CategoricalColumnTypes.LocationCatType,
    IndCqcColumns.cqc_location_import_date: pl.Date,
    IndCqcColumns.estimate_filled_posts: pl.Float32,
    IndCqcColumns.primary_service_type: CategoricalColumnTypes.PrimaryServiceEnumType,
    IndCqcColumns.id_per_locationid_import_date: pl.UInt32,
    IndCqcColumns.main_job_role_clean_labelled: CategoricalColumnTypes.JobRoleCatType,
    IndCqcColumns.ascwds_job_role_counts: pl.Int16,
    IndCqcColumns.job_role_filtering_rule: CategoricalColumnTypes.JobRoleFilteringRuleCatType,
    IndCqcColumns.ascwds_job_role_ratios: pl.Float32,
    IndCqcColumns.imputed_ascwds_job_role_ratios: pl.Float32,
    IndCqcColumns.imputed_ascwds_job_role_counts: pl.Float32,
    IndCqcColumns.estimate_filled_posts_size_group: pl.String,
    IndCqcColumns.ascwds_job_role_rolling_ratio: pl.Float32,
    IndCqcColumns.ascwds_job_role_ratios_merged: pl.Float32,
    IndCqcColumns.ascwds_job_role_ratios_merged_source: pl.String,
    IndCqcColumns.estimate_filled_posts_by_job_role_unadjusted: pl.Float32,
    IndCqcColumns.estimate_filled_posts_by_job_role_pre_reallocation: pl.Float32,
    IndCqcColumns.estimate_filled_posts_by_job_role: pl.Float32,
    IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles: pl.Float32,
    IndCqcColumns.main_job_group_labelled: pl.String,
    PartitionKeys.year: pl.String,
}

SOURCE_ROWS = [
    ("1", "1-001", date(2026, 1, 1), 100.0, PrimaryServiceType.non_residential, 1, MainJobRoleLabels.care_worker,    40, "Rule", 0.1, 0.1, 10.0, "size", 0.1, 0.1, "source", 10.0, 10.0, 10.0, 10.0, JobGroupLabels.direct_care, "2026"),
    ("2", "1-002", date(2026, 1, 1), 100.0, PrimaryServiceType.non_residential, 1, MainJobRoleLabels.support_worker, 30, "Rule", 0.1, 0.1, 10.0, "size", 0.1, 0.1, "source", 10.0, 10.0, 10.0, 10.0, JobGroupLabels.direct_care, "2026"),
]  # fmt: skip

COMPARE_SCHEMA = {
    IndCqcColumns.location_id: pl.String,
    IndCqcColumns.cqc_location_import_date: pl.Date,
}


@pytest.fixture
def source_lf() -> pl.LazyFrame:
    return pl.LazyFrame(SOURCE_ROWS, SOURCE_SCHEMA, orient="row")


@pytest.fixture
def compare_lf() -> pl.LazyFrame:
    rows = [("1-001", date(2026, 1, 1)), ("1-002", date(2026, 1, 1))]
    return pl.LazyFrame(rows, COMPARE_SCHEMA, orient="row")


def reported_assertion_types(mock_write_reports: Mock) -> Counter[str]:
    validation = mock_write_reports.call_args[0][0]
    return Counter(
        step["assertion_type"] for step in json.loads(validation.get_json_report())
    )


class TestMain:
    @patch(f"{PATCH_PATH}.other_validation")
    @patch(f"{PATCH_PATH}.index_validation")
    def test_main_has_expected_calls(
        self,
        mock_index_validation: Mock,
        mock_other_validation: Mock,
    ):
        job.main("bucket", "my/source/", "my/compare/", "my/reports/")

        mock_index_validation.assert_called_once()
        mock_other_validation.assert_called_once()


class TestIndexValidation:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_scans_only_index_columns(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.return_value = source_lf

        job.index_validation("bucket", "my/source/", "my/reports/")

        mock_scan_parquet.assert_called_once_with(
            source="s3://bucket/my/source/",
            selected_columns=list(INDEX_SCHEMA.keys()),
        )

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_validates_a_lazy_source(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.return_value = source_lf

        job.index_validation("bucket", "my/source/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        assert isinstance(validation.data, pl.LazyFrame)

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_writes_report_with_expected_steps(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.return_value = source_lf

        job.index_validation("bucket", "my/source/", "my/reports/")

        mock_write_reports.assert_called_once()
        assert reported_assertion_types(mock_write_reports) == {
            "rows_distinct": 2,
            "col_vals_expr": 1,
        }


class TestOtherValidation:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_scans_source_columns_and_whole_compare_dataset(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
        compare_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        assert mock_scan_parquet.call_args_list == [
            call(
                source="s3://bucket/my/source/",
                selected_columns=list(SOURCE_SCHEMA.keys()),
            ),
            call(source="s3://bucket/my/compare/"),
        ]

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_validates_a_lazy_source(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
        compare_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        assert isinstance(validation.data, pl.LazyFrame)

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_writes_report_with_expected_steps(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
        compare_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        mock_write_reports.assert_called_once()
        assert reported_assertion_types(mock_write_reports) == {
            "col_schema_match": 1,
            "row_count_match": 1,
            "col_vals_not_null": 16,
            "col_vals_in_set": 4,
            "specially": 6,
            "col_vals_gt": 1,
            "col_vals_ge": 7,
            "col_vals_between": 4,
            "col_vals_expr": 9,
        }

    @pytest.mark.parametrize(
        "compare_row_count, row_count_passes",
        [
            pytest.param(2, True, id="matching_row_count"),
            pytest.param(3, False, id="different_row_count"),
        ],
    )
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_row_count_step_compares_source_to_compare_dataset(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        compare_row_count: int,
        row_count_passes: bool,
        source_lf: pl.LazyFrame,
    ):
        rows = [("1-001", date(2026, 1, 1))] * compare_row_count
        compare_lf = pl.LazyFrame(rows, COMPARE_SCHEMA, orient="row")
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        row_count_step = next(
            step
            for step in validation.validation_info
            if step.assertion_type == "row_count_match"
        )
        assert row_count_step.all_passed is row_count_passes

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_specially_steps_aggregate_lazily_to_one_row_before_collecting(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        source_lf: pl.LazyFrame,
        compare_lf: pl.LazyFrame,
    ):
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        specially_steps = [
            step
            for step in validation.validation_info
            if step.assertion_type == "specially"
        ]
        assert len(specially_steps) == 6
        for step in specially_steps:
            aggregated = step.pre(source_lf)
            assert isinstance(aggregated, pl.LazyFrame)
            assert aggregated.collect().height == 1

    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_fewer_nulls_steps_pass_only_for_the_imputed_column_with_fewer_nulls(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        compare_lf: pl.LazyFrame,
    ):
        counts_col = IndCqcColumns.ascwds_job_role_counts
        source_lf = pl.LazyFrame(SOURCE_ROWS, SOURCE_SCHEMA, orient="row").with_columns(
            pl.when(pl.col(IndCqcColumns.location_id) == "1-001")
            .then(None)
            .otherwise(pl.col(counts_col))
            .alias(counts_col),
        )
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        passed_by_brief = {
            step.brief: step.all_passed
            for step in validation.validation_info
            if step.assertion_type == "specially"
        }
        assert passed_by_brief[
            "imputed_ascwds_job_role_counts should have fewer null values than ascwds_job_role_counts"
        ]
        assert not passed_by_brief[
            "imputed_ascwds_job_role_ratios should have fewer null values than ascwds_job_role_ratios"
        ]

    @pytest.mark.parametrize("drop_a_value, passes", [(False, True), (True, False)])
    @pytest.mark.parametrize(
        "column, column_values",
        [
            pytest.param(
                IndCqcColumns.ascwds_job_role_ratios_merged_source,
                CatValues.ascwds_job_role_ratios_merged_source_column_values,
                id="ratios_merged_source",
            ),
            pytest.param(
                IndCqcColumns.primary_service_type,
                CatValues.primary_service_type_column_values,
                id="primary_service_type",
            ),
            pytest.param(
                IndCqcColumns.main_job_role_clean_labelled,
                CatValues.main_job_role_labels_column_values,
                id="main_job_role",
            ),
            pytest.param(
                IndCqcColumns.main_job_group_labelled,
                CatValues.main_job_group_labels_column_values,
                id="main_job_group",
            ),
        ],
    )
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_distinct_count_step_passes_only_with_every_expected_value(
        self,
        mock_scan_parquet: Mock,
        mock_write_reports: Mock,
        compare_lf: pl.LazyFrame,
        column: str,
        column_values,
        drop_a_value: bool,
        passes: bool,
    ):
        values = column_values.categorical_values
        values = values[1:] if drop_a_value else values
        rows = (SOURCE_ROWS * len(values))[: len(values)]
        source_lf = pl.LazyFrame(rows, SOURCE_SCHEMA, orient="row").with_columns(
            pl.Series(column, values).cast(SOURCE_SCHEMA[column])
        )
        mock_scan_parquet.side_effect = [source_lf, compare_lf]

        job.other_validation("bucket", "my/source/", "my/compare/", "my/reports/")

        validation = mock_write_reports.call_args[0][0]
        brief = f"{column} should have exactly {column_values.count_of_categorical_values} distinct values"
        step = next(s for s in validation.validation_info if s.brief == brief)
        assert step.all_passed is passes


class TestEstimatesPercentageExpressions:
    expected_lf = pl.LazyFrame(
        schema={
            IndCqcColumns.location_id: pl.String,
            IndCqcColumns.cqc_location_import_date: pl.Date,
            IndCqcColumns.main_job_role_clean_labelled: pl.String,
            IndCqcColumns.main_job_group_labelled: pl.String,
            IndCqcColumns.estimate_filled_posts_by_job_role: pl.Float32,
            "expression": pl.Boolean,
        },
        data=[
            ("1-001", date(2026, 1, 1), MainJobRoleLabels.care_worker, JobGroupLabels.direct_care, 60.0, True),
            ("1-002", date(2026, 1, 1), MainJobRoleLabels.support_worker, JobGroupLabels.direct_care, 20.0, True),
            ("1-003", date(2026, 1, 1), MainJobRoleLabels.registered_nurse, JobGroupLabels.regulated_professions, 5.0, True),
            ("1-004", date(2026, 1, 1), MainJobRoleLabels.data_analyst, JobGroupLabels.other, 10.0, True),
            ("1-005", date(2026, 1, 1), MainJobRoleLabels.it_manager, JobGroupLabels.managers, 5.0, True),
            ("1-001", date(2026, 2, 1), MainJobRoleLabels.care_worker, JobGroupLabels.direct_care, 20.0, False),
            ("1-002", date(2026, 2, 1), MainJobRoleLabels.support_worker, JobGroupLabels.direct_care, 20.0, False),
            ("1-003", date(2026, 2, 1), MainJobRoleLabels.registered_nurse, JobGroupLabels.regulated_professions, 20.0, False),
            ("1-004", date(2026, 2, 1), MainJobRoleLabels.data_analyst, JobGroupLabels.other, 20.0, False),
            ("1-005", date(2026, 2, 1), MainJobRoleLabels.it_manager, JobGroupLabels.managers, 20.0, False),
        ],
        orient="row",
    ) # fmt: skip
    test_lf = expected_lf.drop("expression")

    def test_required_percentages_dictionary(self):
        assert job.req_pcts[JobGroupLabels.direct_care] == (0.71, 0.81)
        assert job.req_pcts[JobGroupLabels.managers] == (0.03, 0.1)
        assert job.req_pcts[JobGroupLabels.regulated_professions] == (0.02, 0.06)
        assert job.req_pcts[JobGroupLabels.other] == (0.07, 0.21)

    def test_estimates_percentage_expressions(self):
        expr = job.estimates_percentage_expressions(
            JobGroupLabels.direct_care,
            job.req_pcts[JobGroupLabels.direct_care],
        )
        result = self.test_lf.with_columns(expr.alias("expression"))
        pl_testing.assert_frame_equal(result, self.expected_lf)

    def test_estimates_percentage_expressions_invalid_pcts(self):
        with pytest.raises(ValueError) as excinfo:
            job.estimates_percentage_expressions(
                JobGroupLabels.direct_care,
                (0.5,),  # Invalid pcts tuple
            )

        assert "pcts must be a tuple of two values: (lower_bound, upper_bound)" in str(
            excinfo.value
        )


class TestAscwdsJobRoleRatiosMergedMatchesCoalesceSource:
    expected_lf = pl.LazyFrame(
        data=Data.ascwds_job_role_ratios_merged_matches_coalesce_source_rows,
        schema=Schemas.ascwds_job_role_ratios_merged_matches_coalesce_source_schema,
        orient="row",
    )
    test_lf = expected_lf.drop("expression")

    def test_ascwds_job_role_ratios_merged_matches_coalesce_source(self):
        expr = job.ascwds_job_role_ratios_merged_matches_coalesce_source()
        result = self.test_lf.with_columns(expr.alias("expression"))
        pl_testing.assert_frame_equal(result, self.expected_lf)


class TestDifferenceWithinDriftTolerance:
    expected_lf = pl.LazyFrame(
        schema={
            IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles: pl.Float32,
            "expression": pl.Boolean,
        },
        data=[
            # float32 drift just below zero - allowed
            (-0.0003, True),
            # broken reallocation, well outside [0, 1] - fails
            (-50.0, False),
            # registered-manager adjustment can add a whole post - allowed
            (0.9, True),
            # measured production case: allowance plus float32 drift - allowed
            (1.0001, True),
            (1.5, False),
            (None, True),
        ],
        orient="row",
    )  # fmt: skip
    test_lf = expected_lf.drop("expression")

    def test_difference_within_drift_tolerance(self):
        expr = job.difference_within_drift_tolerance_expr()
        result = self.test_lf.with_columns(expr.alias("expression"))
        pl_testing.assert_frame_equal(result, self.expected_lf)


if __name__ == "__main__":
    unittest.main(warnings="ignore")
