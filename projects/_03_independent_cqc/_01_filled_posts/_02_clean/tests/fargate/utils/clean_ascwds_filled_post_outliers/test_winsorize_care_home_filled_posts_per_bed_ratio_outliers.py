from dataclasses import dataclass
from unittest.mock import Mock, patch

import polars as pl
import polars.testing as pl_testing
import pytest

from projects._03_independent_cqc._01_filled_posts._02_clean.fargate.utils.clean_ascwds_filled_post_outliers import (
    winsorize_care_home_filled_posts_per_bed_ratio_outliers as job,
)
from projects._03_independent_cqc._01_filled_posts.unittest_data.polars_ind_cqc_test_file_data import (
    WinsorizeCareHomeFilledPostsPerBedRatioOutliersData as Data,
)
from projects._03_independent_cqc._01_filled_posts.unittest_data.polars_ind_cqc_test_file_schemas import (
    WinsorizeCareHomeFilledPostsPerBedRatioOutliersSchema as Schemas,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_values.categorical_column_values import CareHome

PATCH_PATH = "projects._03_independent_cqc._01_filled_posts._02_clean.fargate.utils.clean_ascwds_filled_post_outliers.winsorize_care_home_filled_posts_per_bed_ratio_outliers"


@dataclass
class EligibilityTestCase:
    id: str
    care_home: str
    beds: int | None
    filled_posts: float | None
    expected: bool

    def as_pytest_param(self):
        return pytest.param(
            self.care_home, self.beds, self.filled_posts, self.expected, id=self.id
        )


eligibility_cases = [
    EligibilityTestCase("eligible_care_home", CareHome.care_home, 10, 5.0, True),
    EligibilityTestCase("non_care_home", CareHome.not_care_home, 10, 5.0, False),
    EligibilityTestCase("null_beds", CareHome.care_home, None, 5.0, False),
    EligibilityTestCase("zero_beds", CareHome.care_home, 0, 5.0, False),
    EligibilityTestCase("null_filled_posts", CareHome.care_home, 10, None, False),
    EligibilityTestCase("zero_filled_posts", CareHome.care_home, 10, 0.0, False),
]


class TestIsEligibleForWinsorization:
    @pytest.mark.parametrize(
        "care_home, beds, filled_posts, expected",
        [c.as_pytest_param() for c in eligibility_cases],
    )
    def test_returns_expected_flag(self, care_home, beds, filled_posts, expected):
        lf = pl.LazyFrame(
            [(care_home, beds, filled_posts)],
            Schemas.is_eligible_schema,
            orient="row",
        )

        returned = lf.select(job.is_eligible_for_winsorization()).collect().item()

        assert returned == expected


class TestWinsorizeCareHomeFilledPostsPerBedRatioOutliers:
    def test_schema_unchanged(self):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )

        returned_lf = job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(
            input_lf
        )

        assert returned_lf.collect_schema() == input_lf.collect_schema()

    def test_row_count_unchanged_when_unrelated_column_is_null(self):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )

        returned_lf = job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(
            input_lf
        )

        assert returned_lf.collect().height == len(Data.unfiltered_ind_cqc_rows)

    def test_no_duplicate_location_and_import_date_pairs(self):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )

        returned_lf = job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(
            input_lf
        )

        keys = [IndCQC.location_id, IndCQC.cqc_location_import_date]
        assert not returned_lf.collect().select(keys).is_duplicated().any()

    def test_row_with_null_care_home_is_kept_in_ineligible_rows(self):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )

        returned_lf = job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(
            input_lf
        )

        null_care_home_rows = returned_lf.filter(
            pl.col(IndCQC.care_home).is_null()
        ).collect()
        assert null_care_home_rows.height == 1

    def test_function_returns_expected_values(self):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )
        expected_lf = pl.LazyFrame(
            Data.expected_care_home_jobs_per_bed_ratio_filtered_rows,
            Schemas.ind_cqc_schema,
            orient="row",
        )

        returned_lf = job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(
            input_lf
        )

        pl_testing.assert_frame_equal(
            returned_lf.sort(IndCQC.location_id), expected_lf.sort(IndCQC.location_id)
        )

    @patch(f"{PATCH_PATH}.combine_data")
    @patch(f"{PATCH_PATH}.update_filtering_rule")
    @patch(f"{PATCH_PATH}.winsorize_outliers")
    @patch(f"{PATCH_PATH}.calculate_min_and_max_permitted_filled_posts_per_bed_ratios")
    @patch(
        f"{PATCH_PATH}.calculate_lower_and_upper_standardised_residual_percentile_cutoffs"
    )
    def test_keeps_ratio_only_when_residual_is_within_cutoffs(
        self,
        percentile_cutoffs_mock: Mock,
        min_and_max_ratios_mock: Mock,
        winsorize_outliers_mock: Mock,
        update_filtering_rule_mock: Mock,
        combine_data_mock: Mock,
    ):
        input_lf = pl.LazyFrame(
            Data.unfiltered_ind_cqc_rows, Schemas.ind_cqc_schema, orient="row"
        )
        percentile_cutoffs_mock.return_value = pl.LazyFrame(
            Data.duplicate_ratios_within_standardised_residual_cutoff_rows,
            Schemas.duplicate_ratios_within_standardised_residual_cutoff_schema,
            orient="row",
        )
        expected_lf = pl.LazyFrame(
            Data.expected_duplicate_ratios_within_standardised_residual_cutoff_rows,
            Schemas.expected_duplicate_ratios_within_standardised_residual_cutoff_schema,
            orient="row",
        )

        job.winsorize_care_home_filled_posts_per_bed_ratio_outliers(input_lf)

        returned_lf = min_and_max_ratios_mock.call_args.args[0]
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestSetValuesForWinsorization:
    def test_percentage_of_data_to_remove_as_outliers_value(self):
        assert (
            job.SetValuesForWinsorization.PERCENTAGE_OF_DATA_TO_REMOVE_AS_OUTLIERS
            == 0.05
        )

    def test_minimum_permitted_lower_ratio_cutoff_value(self):
        assert (
            job.SetValuesForWinsorization.MINIMUM_PERMITTED_LOWER_RATIO_CUTOFF == 0.75
        )

    def test_minimum_permitted_upper_ratio_cutoff_value(self):
        assert job.SetValuesForWinsorization.MINIMUM_PERMITTED_UPPER_RATIO_CUTOFF == 5.0


class TestCalculateExpectedFilledPostsBasedOnNumberOfBeds:
    def test_multiplies_number_of_beds_by_average_ratio_within_its_band(self):
        test_lf = pl.LazyFrame(
            data=Data.calculate_expected_filled_posts_rows,
            schema=Schemas.calculate_expected_filled_posts_schema,
            orient="row",
        )

        returned_lf = job.calculate_expected_filled_posts_based_on_number_of_beds(
            test_lf
        )

        expected_lf = pl.LazyFrame(
            data=Data.expected_calculate_expected_filled_posts_rows,
            schema=Schemas.expected_calculate_expected_filled_posts_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestCalculateFilledPostStandardisedResidual:
    def test_returns_residual_divided_by_sqrt_of_expected_filled_posts(self):
        test_lf = pl.LazyFrame(
            Data.calculate_standardised_residuals_rows,
            Schemas.calculate_standardised_residuals_schema,
            orient="row",
        )

        returned_lf = job.calculate_filled_post_standardised_residual(test_lf)

        expected_lf = pl.LazyFrame(
            Data.expected_calculate_standardised_residuals_rows,
            Schemas.expected_calculate_standardised_residuals_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestCalculateLowerAndUpperStandardisedResidualPercentileCutoffs:
    def test_adds_percentile_cutoffs_per_primary_service_type(self):
        test_lf = pl.LazyFrame(
            Data.standardised_residual_percentile_cutoff_rows,
            Schemas.standardised_residual_percentile_cutoff_schema,
            orient="row",
        )

        returned_lf = (
            job.calculate_lower_and_upper_standardised_residual_percentile_cutoffs(
                test_lf, 0.4
            )
        )

        expected_lf = pl.LazyFrame(
            Data.expected_standardised_residual_percentile_cutoff_with_percentiles_rows,
            Schemas.expected_standardised_residual_percentile_cutoff_with_percentiles_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    @pytest.mark.parametrize("percentage", [1.0, 1.1])
    def test_raises_error_when_percentage_is_one_or_more(self, percentage):
        test_lf = pl.LazyFrame(
            Data.standardised_residual_percentile_cutoff_rows,
            Schemas.standardised_residual_percentile_cutoff_schema,
            orient="row",
        )

        with pytest.raises(
            ValueError,
            match=r"Percentage of data to filter out must be less than 1",
        ):
            job.calculate_lower_and_upper_standardised_residual_percentile_cutoffs(
                test_lf, percentage
            )


class TestCalculateMinAndMaxPermittedFilledPostsPerBedRatios:
    def test_returns_min_and_max_ratios_per_band_with_minimum_cutoffs_applied(self):
        test_lf = pl.LazyFrame(
            Data.min_and_max_permitted_ratios_rows,
            Schemas.min_and_max_permitted_ratios_schema,
            orient="row",
        )

        returned_lf = job.calculate_min_and_max_permitted_filled_posts_per_bed_ratios(
            test_lf
        )

        expected_lf = pl.LazyFrame(
            Data.expected_min_and_max_permitted_ratios_rows,
            Schemas.expected_min_and_max_permitted_ratios_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestWinsorizeOutliers:
    def test_replaces_outlier_filled_posts_with_min_or_max_permitted_values(self):
        test_lf = pl.LazyFrame(
            Data.winsorize_outliers_rows,
            Schemas.winsorize_outliers_schema,
            orient="row",
        )

        returned_lf = job.winsorize_outliers(test_lf)

        expected_lf = pl.LazyFrame(
            Data.expected_winsorize_outliers_rows,
            Schemas.winsorize_outliers_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestCombineData:
    def test_returns_all_rows_with_ineligible_columns(self):
        winsorized_lf = pl.LazyFrame(
            Data.combine_dataframes_care_home_rows,
            Schemas.combine_dataframes_care_home_schema,
            orient="row",
        )
        ineligible_lf = pl.LazyFrame(
            Data.combine_dataframes_non_care_home_rows,
            Schemas.combine_dataframes_non_care_home_schema,
            orient="row",
        )

        returned_lf = job.combine_data(winsorized_lf, ineligible_lf)

        expected_lf = pl.LazyFrame(
            Data.expected_combined_dataframes_rows,
            Schemas.expected_combined_dataframes_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(returned_lf.sort(IndCQC.location_id), expected_lf)
