from dataclasses import dataclass

import polars as pl

import polars_utils.cleaning_utils as pUtils
from polars_utils.expressions import is_care_home
from polars_utils.filtering_utils import (
    update_filtering_rule,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_values.categorical_column_values import AscwdsFilteringRule


@dataclass
class SetValuesForWinsorization:
    """
    Set numerical values for winsorization process.

    We are identifying the top and bottom 2.5% of entries as outliers (which
    combine to 0.05/5% of data points to remove)

    Following investigation with ASCWDS data alongside Capacity Tracker tracker
    data we were able to validate that the majority of ratios between 0.75 and
    5.0 were closely matched to each other. However, outside of these ratios the
    quality of matches decreased significantly. However, for small care homes
    (lower number of beds) the ratios then to be higher than 0.75 and 5.0 so we
    are using the standardised residual percentile cutoffs if they come out
    higher than these minimum permitted ratios.

    Attributes:
        PERCENTAGE_OF_DATA_TO_REMOVE_AS_OUTLIERS (float): Sets the proportion of
            data to identify as outliers (where 0.05 represents 5%, which would
            identify the top and bottom 2.5% as outliers)
        MINIMUM_PERMITTED_LOWER_RATIO_CUTOFF (float): Sets the lowest minimum
            filled_posts_per_bed_ratio permitted
        MINIMUM_PERMITTED_UPPER_RATIO_CUTOFF (float): Sets the lowest maximum
            filled_posts_per_bed_ratio permitted
    """

    PERCENTAGE_OF_DATA_TO_REMOVE_AS_OUTLIERS: float = 0.05
    MINIMUM_PERMITTED_LOWER_RATIO_CUTOFF: float = 0.75
    MINIMUM_PERMITTED_UPPER_RATIO_CUTOFF: float = 5.0


def winsorize_care_home_filled_posts_per_bed_ratio_outliers(
    input_lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Winsorize ASCWDS filled posts for care home filled posts per bed ratio outliers.

    Bed counts are banded and each band's mean ratio gives each location's
    expected filled posts. Ratios whose standardised residual (residual divided
    by the square root of expected filled posts) is within the percentile
    cutoffs set each band's permitted min and max ratio. Filled posts with a
    ratio outside that range are replaced with the nearest permitted value.
    Ineligible rows (see `is_eligible_for_winsorization`) are unchanged.

    Eligible and ineligible rows form an exact partition of the input.

    Args:
        input_lf (pl.LazyFrame): Merged ASCWDS and CQC data.

    Returns:
        pl.LazyFrame: The input rows with outlier values winsorized.
    """
    is_eligible = is_eligible_for_winsorization()
    eligible_lf = input_lf.filter(is_eligible)
    ineligible_lf = input_lf.filter(~is_eligible)

    eligible_lf = calculate_expected_filled_posts_based_on_number_of_beds(eligible_lf)

    eligible_lf = calculate_filled_post_standardised_residual(eligible_lf)

    eligible_lf = calculate_lower_and_upper_standardised_residual_percentile_cutoffs(
        eligible_lf,
        SetValuesForWinsorization.PERCENTAGE_OF_DATA_TO_REMOVE_AS_OUTLIERS,
    )

    eligible_lf = duplicate_ratios_within_standardised_residual_cutoffs(eligible_lf)

    eligible_lf = calculate_min_and_max_permitted_filled_posts_per_bed_ratios(
        eligible_lf
    )

    winsorized_lf = winsorize_outliers(eligible_lf)

    winsorized_lf = update_filtering_rule(
        winsorized_lf,
        IndCQC.ascwds_filtering_rule,
        IndCQC.ascwds_filled_posts_dedup_clean,
        AscwdsFilteringRule.populated,
        AscwdsFilteringRule.winsorized_beds_ratio_outlier,
        uncapped_col_name=IndCQC.ascwds_filled_posts_dedup,
    )

    output_lf = combine_data(winsorized_lf, ineligible_lf)

    return output_lf


def is_eligible_for_winsorization() -> pl.Expr:
    """
    Expression for care homes with at least one bed and one filled post.

    Nulls count as ineligible, so the result is never null and its negation
    selects every other row.

    Returns:
        pl.Expr: True for eligible rows, False otherwise.
    """
    return (
        is_care_home()
        & (pl.col(IndCQC.number_of_beds) > 0)
        & (pl.col(IndCQC.ascwds_filled_posts_dedup_clean) > 0.0)
    ).fill_null(False)


def calculate_expected_filled_posts_based_on_number_of_beds(
    lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Add expected filled posts: number of beds times the mean ratio in its band.

    Args:
        lf (pl.LazyFrame): Contains number_of_beds, number_of_beds_banded and
            filled_posts_per_bed_ratio.

    Returns:
        pl.LazyFrame: The input with expected_filled_posts added.
    """
    avg_filled_posts_per_bed_ratio = (
        pl.col(IndCQC.filled_posts_per_bed_ratio)
        .mean()
        .over(IndCQC.number_of_beds_banded)
    )

    return lf.with_columns(
        (pl.col(IndCQC.number_of_beds) * avg_filled_posts_per_bed_ratio).alias(
            IndCQC.expected_filled_posts
        )
    )


def calculate_filled_post_standardised_residual(
    lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Add standardised residual: (actual - expected) / sqrt(expected) filled posts.

    Args:
        lf (pl.LazyFrame): Contains ascwds_filled_posts_dedup_clean and
            expected_filled_posts.

    Returns:
        pl.LazyFrame: The input with standardised_residual added.
    """
    lf = lf.with_columns(
        (
            (
                pl.col(IndCQC.ascwds_filled_posts_dedup_clean)
                - pl.col(IndCQC.expected_filled_posts)
            )
            / pl.col(IndCQC.expected_filled_posts).sqrt()
        ).alias(IndCQC.standardised_residual)
    )

    return lf


def calculate_lower_and_upper_standardised_residual_percentile_cutoffs(
    lf: pl.LazyFrame,
    percentage_of_data_to_filter_out: float,
) -> pl.LazyFrame:
    """
    Add lower and upper standardised residual percentiles per primary service type.

    The percentage_of_data_to_filter_out is split in half to determine the upper
    and lower percentiles at which values become boundaries.

    Args:
        lf (pl.LazyFrame): Contains standardised_residual and
            primary_service_type.
        percentage_of_data_to_filter_out (float): Proportion to flag as outliers
            (0.05 flags the top and bottom 2.5%).

    Returns:
        pl.LazyFrame: The input with lower_percentile and upper_percentile added.

    Raises:
        ValueError: If percentage_of_data_to_filter_out is 1 or more.
    """
    if percentage_of_data_to_filter_out >= 1:
        raise ValueError(
            "Percentage of data to filter out must be less than 1 (equivalent to 100%)"
        )

    lower_percentile = percentage_of_data_to_filter_out / 2
    upper_percentile = 1 - lower_percentile

    lower_expr = (
        pl.col(IndCQC.standardised_residual)
        .quantile(lower_percentile, interpolation="linear")
        .over(IndCQC.primary_service_type)
    )

    upper_expr = (
        pl.col(IndCQC.standardised_residual)
        .quantile(upper_percentile, interpolation="linear")
        .over(IndCQC.primary_service_type)
    )

    return lf.with_columns(
        [
            lower_expr.alias(IndCQC.lower_percentile),
            upper_expr.alias(IndCQC.upper_percentile),
        ]
    )


def duplicate_ratios_within_standardised_residual_cutoffs(
    lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Add the ratio where the standardised residual is within the cutoffs, else null.

    Args:
        lf (pl.LazyFrame): Contains filled_posts_per_bed_ratio,
            standardised_residual, lower_percentile and upper_percentile.

    Returns:
        pl.LazyFrame: The input with filled_posts_per_bed_ratio_within_std_resids
            added.
    """
    lf = lf.with_columns(
        pl.when(
            (pl.col(IndCQC.standardised_residual) >= pl.col(IndCQC.lower_percentile))
            & (pl.col(IndCQC.standardised_residual) <= pl.col(IndCQC.upper_percentile))
        )
        .then(pl.col(IndCQC.filled_posts_per_bed_ratio))
        .otherwise(pl.lit(None))
        .alias(IndCQC.filled_posts_per_bed_ratio_within_std_resids)
    )

    return lf


def calculate_min_and_max_permitted_filled_posts_per_bed_ratios(
    lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Add min and max permitted ratios per bed band.

    Takes the min and max of the non-outlier ratios per band. The min is raised
    to at least 0.75 and the max to at least 5.0.

    Args:
        lf (pl.LazyFrame): Contains filled_posts_per_bed_ratio_within_std_resids
            and number_of_beds_banded.

    Returns:
        pl.LazyFrame: The input with min_filled_posts_per_bed_ratio and
            max_filled_posts_per_bed_ratio added.
    """
    min_expr = (
        pl.col(IndCQC.filled_posts_per_bed_ratio_within_std_resids)
        .min()
        .over(IndCQC.number_of_beds_banded)
    )

    max_expr = (
        pl.col(IndCQC.filled_posts_per_bed_ratio_within_std_resids)
        .max()
        .over(IndCQC.number_of_beds_banded)
    )

    min_with_cutoff = (
        pl.when(
            min_expr < SetValuesForWinsorization.MINIMUM_PERMITTED_LOWER_RATIO_CUTOFF
        )
        .then(SetValuesForWinsorization.MINIMUM_PERMITTED_LOWER_RATIO_CUTOFF)
        .otherwise(min_expr)
    )

    max_with_cutoff = (
        pl.when(
            max_expr < SetValuesForWinsorization.MINIMUM_PERMITTED_UPPER_RATIO_CUTOFF
        )
        .then(SetValuesForWinsorization.MINIMUM_PERMITTED_UPPER_RATIO_CUTOFF)
        .otherwise(max_expr)
    )

    return lf.with_columns(
        [
            min_with_cutoff.alias(IndCQC.min_filled_posts_per_bed_ratio),
            max_with_cutoff.alias(IndCQC.max_filled_posts_per_bed_ratio),
        ]
    )


def winsorize_outliers(
    lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Replace filled posts for ratios outside the permitted range with the nearest
    permitted value (permitted ratio times number_of_beds), then recalculate
    filled_posts_per_bed_ratio.

    Args:
        lf (pl.LazyFrame): Contains filled_posts_per_bed_ratio, its min and max
            permitted values, number_of_beds and ascwds_filled_posts_dedup_clean.

    Returns:
        pl.LazyFrame: The input with outliers winsorized.
    """
    ratio_below_min_condition = pl.col(IndCQC.filled_posts_per_bed_ratio) < pl.col(
        IndCQC.min_filled_posts_per_bed_ratio
    )
    min_permitted_filled_posts = pl.col(IndCQC.min_filled_posts_per_bed_ratio) * pl.col(
        IndCQC.number_of_beds
    )

    ratio_above_max_condition = pl.col(IndCQC.filled_posts_per_bed_ratio) > pl.col(
        IndCQC.max_filled_posts_per_bed_ratio
    )
    max_permitted_filled_posts = pl.col(IndCQC.max_filled_posts_per_bed_ratio) * pl.col(
        IndCQC.number_of_beds
    )

    winsorized_lf = lf.with_columns(
        pl.when(ratio_below_min_condition)
        .then(min_permitted_filled_posts)
        .when(ratio_above_max_condition)
        .then(max_permitted_filled_posts)
        .otherwise(pl.col(IndCQC.ascwds_filled_posts_dedup_clean))
        .alias(IndCQC.ascwds_filled_posts_dedup_clean)
    )

    winsorized_lf = pUtils.calculate_filled_posts_per_bed_ratio(
        winsorized_lf,
        IndCQC.ascwds_filled_posts_dedup_clean,
        IndCQC.filled_posts_per_bed_ratio,
    )

    return winsorized_lf


def combine_data(
    winsorized_lf: pl.LazyFrame, ineligible_lf: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Concatenate winsorized rows with the ineligible rows.

    Winsorized rows are cut back to the columns of `ineligible_lf`, the
    original input columns.

    Args:
        winsorized_lf (pl.LazyFrame): Winsorized eligible rows.
        ineligible_lf (pl.LazyFrame): Rows excluded from winsorization.

    Returns:
        pl.LazyFrame: All rows, with the input columns.
    """
    winsorized_lf = winsorized_lf.select(ineligible_lf.collect_schema().names())

    return pl.concat([ineligible_lf, winsorized_lf])
