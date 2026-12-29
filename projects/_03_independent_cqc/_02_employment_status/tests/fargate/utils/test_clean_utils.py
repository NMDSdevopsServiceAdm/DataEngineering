from datetime import date
from unittest.mock import Mock, patch

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._02_employment_status.fargate.utils.clean_utils as job
from polars_utils.column_types import CategoricalColumnTypes as CatColType
from projects._03_independent_cqc._02_employment_status.unittest_data.polars_employment_status_test_data import (
    TestCleanUtilsData as Data,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_values.categorical_column_values import EmploymentStatusFilteringRule

PATCH_PATH = (
    "projects._03_independent_cqc._02_employment_status.fargate.utils.clean_utils"
)

PCT_COLUMNS = [
    EmpStatus.permanent_pct,
    EmpStatus.temporary_pct,
    EmpStatus.bank_or_pool_pct,
    EmpStatus.agency_pct,
    EmpStatus.other_pct,
]


def _schema_overrides(data: dict) -> dict:
    overrides = {
        column: pl.Int64 for column in job.CLEAN_COUNT_COLUMNS if column in data
    }
    overrides.update({column: pl.Float32 for column in PCT_COLUMNS if column in data})
    if IndCQC.services_offered in data:
        overrides[IndCQC.services_offered] = pl.List(pl.String)
    if IndCQC.estimate_filled_posts_by_job_role in data:
        overrides[IndCQC.estimate_filled_posts_by_job_role] = pl.Float32
    return overrides


def build_input_lf(input_data: dict) -> pl.LazyFrame:
    return pl.LazyFrame(input_data, schema_overrides=_schema_overrides(input_data))


def build_expected_lf(expected_data: dict) -> pl.LazyFrame:
    return pl.LazyFrame(
        expected_data, schema_overrides=_schema_overrides(expected_data)
    ).with_columns(
        pl.col(EmpStatus.filtering_rule).cast(
            CatColType.EmploymentStatusFilteringRuleCatType
        )
    )


class TestDeduplicateEmploymentStatusCounts:
    @patch(f"{PATCH_PATH}.cleaningUtils.remove_repeated_values_over_time_as_group")
    def test_calls_remove_repeated_values_with_expected_args(
        self,
        remove_repeated_values_over_time_as_group_mock: Mock,
    ):
        input_lf = Mock()

        returned_lf = job.deduplicate_employment_status_counts(input_lf)

        remove_repeated_values_over_time_as_group_mock.assert_called_once_with(
            input_lf,
            columns_to_clean=[
                EmpStatus.permanent_count,
                EmpStatus.temporary_count,
                EmpStatus.bank_or_pool_count,
                EmpStatus.agency_count,
                EmpStatus.other_count,
            ],
            partition_by_columns=[
                IndCQC.location_id,
                IndCQC.published_job_role_label,
            ],
            date_column=IndCQC.cqc_location_import_date,
            workplace_columns=[IndCQC.location_id, IndCQC.cqc_location_import_date],
        )
        assert (
            returned_lf == remove_repeated_values_over_time_as_group_mock.return_value
        )


class TestCreateCleanCountColumns:
    def test_renames_dedup_counts_to_clean_and_sets_filtering_rule(self):
        input_lf = pl.LazyFrame(
            {
                EmpStatus.permanent_count_dedup: [3, None],
                EmpStatus.temporary_count_dedup: [1, None],
                EmpStatus.bank_or_pool_count_dedup: [0, None],
                EmpStatus.agency_count_dedup: [2, None],
                EmpStatus.other_count_dedup: [4, None],
            },
            schema_overrides={
                column: pl.Int64 for column in job.DEDUP_TO_CLEAN_COUNT_COLUMNS
            },
        )
        expected_lf = input_lf.rename(job.DEDUP_TO_CLEAN_COUNT_COLUMNS).with_columns(
            pl.Series(
                EmpStatus.filtering_rule,
                [
                    EmploymentStatusFilteringRule.populated,
                    EmploymentStatusFilteringRule.missing_data,
                ],
            ).cast(CatColType.EmploymentStatusFilteringRuleCatType)
        )

        returned_lf = job.create_clean_count_columns(input_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_column_order=False,
        )


class TestCreateEmploymentStatusPercentageColumns:
    @patch(f"{PATCH_PATH}.cleaningUtils.percentage_share_horizontal")
    def test_calls_percentage_share_horizontal_with_clean_counts(
        self,
        percentage_share_horizontal_mock: Mock,
    ):
        input_lf = Mock()

        returned_lf = job.create_employment_status_pct_columns(input_lf)

        percentage_share_horizontal_mock.assert_called_once_with(
            input_lf,
            columns=[
                EmpStatus.permanent_count_clean,
                EmpStatus.temporary_count_clean,
                EmpStatus.bank_or_pool_count_clean,
                EmpStatus.agency_count_clean,
                EmpStatus.other_count_clean,
            ],
            output_columns=[
                EmpStatus.permanent_pct,
                EmpStatus.temporary_pct,
                EmpStatus.bank_or_pool_pct,
                EmpStatus.agency_pct,
                EmpStatus.other_pct,
            ],
        )
        assert returned_lf == percentage_share_horizontal_mock.return_value


class TestNullCountsForLowCoverage:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_counts_for_low_coverage_test_cases
        ],
    )
    def test_nulls_clean_counts_only_where_coverage_is_below_cutoff(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        returned_lf = job.null_counts_for_low_coverage(test_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestNullCountsForLowOrgRatio:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_counts_for_low_org_ratio_test_cases
        ],
    )
    def test_nulls_clean_counts_only_where_org_ratio_is_too_low(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        returned_lf = job.null_counts_for_low_org_ratio(test_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestNullCountsForHighOrgOtherShare:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_counts_for_high_org_other_share_test_cases
        ],
    )
    def test_nulls_clean_counts_only_where_org_other_share_is_too_high(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        returned_lf = job.null_counts_for_high_org_other_share(test_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestDedupThenRatioRules:
    SECOND_IMPORT_DATE = date(2024, 2, 1)

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.dedup_then_org_ratio_test_cases
        ],
    )
    def test_org_rule_on_workplace_level_dedup_output(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        returned_lf = job.null_counts_for_low_org_ratio(
            job.create_clean_count_columns(
                job.deduplicate_employment_status_counts(test_lf)
            )
        )
        returned_lf = returned_lf.filter(
            pl.col(IndCQC.cqc_location_import_date) == self.SECOND_IMPORT_DATE
        ).select(list(case.expected_data))

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestNullCountsForWorkplacesWithUnstableEmployeeShare:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_counts_for_workplaces_with_unstable_employee_share_test_cases
        ],
    )
    def test_nulls_whole_history_only_for_unstable_workplaces(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        workplace_month_lf = job.calculate_workplace_month_employee_share(test_lf)

        returned_lf = job.null_counts_for_workplaces_with_unstable_employee_share(
            test_lf, workplace_month_lf
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestNullCountsForLowEmployeeShareMonths:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_counts_for_low_employee_share_months_test_cases
        ],
    )
    def test_nulls_only_outlier_months(self, case):
        test_lf = build_input_lf(case.input_data)
        expected_lf = build_expected_lf(case.expected_data)

        returned_lf = job.null_counts_for_low_employee_share_months(
            test_lf, job.calculate_workplace_month_employee_share(test_lf)
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )

    def test_keeps_rule_of_month_already_nulled_by_earlier_rule(self):
        history_lf = job.calculate_workplace_month_employee_share(
            build_input_lf(Data.outlier_month_already_nulled_history_input)
        )
        test_lf = build_input_lf(Data.outlier_month_already_nulled_data)
        expected_lf = build_expected_lf(Data.outlier_month_already_nulled_data)

        returned_lf = job.null_counts_for_low_employee_share_months(test_lf, history_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestCalculateWorkplaceMonthEmployeeShare:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.calculate_workplace_month_employee_share_test_cases
        ],
    )
    def test_returns_share_median_and_gap_for_each_reported_month(self, case):
        input_lf = build_input_lf(case.input_data)
        expected_lf = pl.LazyFrame(
            case.expected_data,
            schema_overrides={
                EmpStatus.employees_pct: pl.Float32,
                EmpStatus.submission_count: pl.UInt32,
                EmpStatus.employees_pct_median: pl.Float32,
                EmpStatus.employees_pct_minus_median: pl.Float32,
            },
        )

        returned_lf = job.calculate_workplace_month_employee_share(input_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )
