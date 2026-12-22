import sys
from datetime import date, datetime
from functools import partial

import pointblank as pb
import polars as pl

from polars_utils import utils
from polars_utils.column_types import CategoricalColumnTypes
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns, PartitionKeys
from utils.column_values.ascwds_labelled_vocab import MainJobRoleLabels
from utils.column_values.categorical_column_values import (
    JobGroupLabels,
    JobRoleFilteringRule,
)
from utils.column_values.categorical_columns_by_dataset import (
    EstimatedIndCQCFilledPostsByJobRoleCategoricalValues as CatValues,
)

INDEX_VALIDATION_COLS_TO_IMPORT = [
    IndCqcColumns.id_per_locationid_import_date,
    IndCqcColumns.id_per_locationid_import_date_job_role,
    IndCqcColumns.location_id,
    IndCqcColumns.cqc_location_import_date,
    IndCqcColumns.main_job_role_clean_labelled,
]

OTHER_VALIDATION_COLS_TO_IMPORT = [
    IndCqcColumns.id_per_locationid_import_date_job_role,
    IndCqcColumns.location_id,
    IndCqcColumns.cqc_location_import_date,
    IndCqcColumns.estimate_filled_posts,
    IndCqcColumns.primary_service_type,
    IndCqcColumns.id_per_locationid_import_date,
    IndCqcColumns.main_job_role_clean_labelled,
    IndCqcColumns.ascwds_job_role_counts,
    IndCqcColumns.job_role_filtering_rule,
    IndCqcColumns.ascwds_job_role_ratios,
    IndCqcColumns.imputed_ascwds_job_role_ratios,
    IndCqcColumns.imputed_ascwds_job_role_counts,
    IndCqcColumns.estimate_filled_posts_size_group,
    IndCqcColumns.ascwds_job_role_rolling_ratio,
    IndCqcColumns.ascwds_job_role_ratios_merged,
    IndCqcColumns.ascwds_job_role_ratios_merged_source,
    IndCqcColumns.estimate_filled_posts_by_job_role_unadjusted,
    IndCqcColumns.estimate_filled_posts_by_job_role_pre_reallocation,
    IndCqcColumns.estimate_filled_posts_by_job_role,
    IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles,
    IndCqcColumns.main_job_group_labelled,
    PartitionKeys.year,
]

EXPECTED_SCHEMA = pb.Schema(
    columns={
        IndCqcColumns.id_per_locationid_import_date_job_role: "UInt32",
        IndCqcColumns.location_id: str(CategoricalColumnTypes.LocationCatType),
        IndCqcColumns.cqc_location_import_date: "Date",
        IndCqcColumns.estimate_filled_posts: "Float32",
        IndCqcColumns.primary_service_type: str(
            CategoricalColumnTypes.PrimaryServiceEnumType
        ),
        IndCqcColumns.id_per_locationid_import_date: "UInt32",
        IndCqcColumns.main_job_role_clean_labelled: str(
            CategoricalColumnTypes.JobRoleCatType
        ),
        IndCqcColumns.ascwds_job_role_counts: "Int16",
        IndCqcColumns.job_role_filtering_rule: str(
            CategoricalColumnTypes.JobRoleFilteringRuleCatType
        ),
        IndCqcColumns.ascwds_job_role_ratios: "Float32",
        IndCqcColumns.imputed_ascwds_job_role_ratios: "Float32",
        IndCqcColumns.imputed_ascwds_job_role_counts: "Float32",
        IndCqcColumns.estimate_filled_posts_size_group: "String",
        IndCqcColumns.ascwds_job_role_rolling_ratio: "Float32",
        IndCqcColumns.ascwds_job_role_ratios_merged: "Float32",
        IndCqcColumns.ascwds_job_role_ratios_merged_source: str(
            CategoricalColumnTypes.AscwdsJobRoleRatiosMergedSourceEnumType
        ),
        IndCqcColumns.estimate_filled_posts_by_job_role_unadjusted: "Float32",
        IndCqcColumns.estimate_filled_posts_by_job_role_pre_reallocation: "Float32",
        IndCqcColumns.estimate_filled_posts_by_job_role: "Float32",
        IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles: "Float32",
        IndCqcColumns.main_job_group_labelled: str(
            CategoricalColumnTypes.JobGroupCatType
        ),
        PartitionKeys.year: "Int64",
    }
)

CQC_EARLIEST_IMPORT_DATE = date(2013, 3, 1)

req_pcts = {
    JobGroupLabels.direct_care: (0.71, 0.81),
    JobGroupLabels.managers: (0.03, 0.1),
    JobGroupLabels.regulated_professions: (0.02, 0.06),
    JobGroupLabels.other: (0.07, 0.21),
}


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    """Validates a dataset according to a set of provided rules and produces a
        summary report as well as failure outputs.

    Args:
        bucket_name (str): the bucket (name only) in which to source the dataset
            and output the report to (shoud correspond to workspace / feature
            branch name)
        source_path (str): the source dataset path to be validated
        compare_path (str): the path to the comparison dataset
        reports_path (str): the output path to write reports to
    """
    index_validation(bucket_name, source_path, reports_path)
    other_validation(bucket_name, source_path, compare_path, reports_path)


def index_validation(bucket_name: str, source_path: str, reports_path: str) -> None:
    """Validates the uniqueness and consistency of the dataset's index columns.

    The source is scanned lazily, so no step loads the whole table, at the cost of a scan
    per step.

    Args:
        bucket_name (str): the bucket containing the dataset
        source_path (str): the path to the dataset to validate
        reports_path (str): the output path to write reports to
    """
    source_lf = utils.scan_parquet(
        source=f"s3://{bucket_name}/{source_path}",
        selected_columns=INDEX_VALIDATION_COLS_TO_IMPORT,
    )

    validation = (
        pb.Validate(
            data=source_lf,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .rows_distinct(
            columns_subset=IndCqcColumns.id_per_locationid_import_date_job_role,
            brief="id_per_locationid_import_date_job_role should be unique",
        )
        .rows_distinct(
            columns_subset=[
                IndCqcColumns.location_id,
                IndCqcColumns.cqc_location_import_date,
                IndCqcColumns.main_job_role_clean_labelled,
            ],
            brief="Primary key (location_id, cqc_location_import_date, main_job_role_clean_labelled) should be unique",
        )
        .col_vals_expr(
            expr=(
                pl.col(IndCqcColumns.id_per_locationid_import_date)
                .n_unique()
                .over(
                    [
                        IndCqcColumns.location_id,
                        IndCqcColumns.cqc_location_import_date,
                    ]
                )
                == 1
            ),
            brief="id_per_locationid_import_date should be unique per locationid and cqc_location_import_date combination",
        )
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, f"{reports_path}index_validation/")


def other_validation(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    """Validates the schema, values and consistency of the estimates dataset.

    The source is scanned lazily, so no step loads the whole table, at the cost of a scan
    per step. `specially` steps use `pre=` to aggregate lazily, so pointblank only
    collects a one-row frame.

    Args:
        bucket_name (str): the bucket containing the datasets
        source_path (str): the path to the dataset to validate
        compare_path (str): the path to the dataset whose row count the source must match
        reports_path (str): the output path to write reports to
    """
    source_lf = utils.scan_parquet(
        source=f"s3://{bucket_name}/{source_path}",
        selected_columns=OTHER_VALIDATION_COLS_TO_IMPORT,
    )

    expected_row_count = (
        utils.scan_parquet(source=f"s3://{bucket_name}/{compare_path}")
        .select(pl.len())
        .collect()
        .item()
    )

    validation = (
        pb.Validate(
            data=source_lf,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        # dataset schema
        .col_schema_match(
            schema=EXPECTED_SCHEMA, brief="Dataset should match the expected schema"
        )
        # dataset size
        .row_count_match(
            expected_row_count,
            brief=f"Expects {expected_row_count} rows",
        )
        # complete columns
        .col_vals_not_null(
            columns=[
                IndCqcColumns.location_id,
                IndCqcColumns.id_per_locationid_import_date_job_role,
                IndCqcColumns.cqc_location_import_date,
                IndCqcColumns.estimate_filled_posts,
                IndCqcColumns.primary_service_type,
                IndCqcColumns.id_per_locationid_import_date,
                IndCqcColumns.main_job_role_clean_labelled,
                IndCqcColumns.job_role_filtering_rule,
                IndCqcColumns.ascwds_job_role_rolling_ratio,
                IndCqcColumns.ascwds_job_role_ratios_merged,
                IndCqcColumns.ascwds_job_role_ratios_merged_source,
                IndCqcColumns.estimate_filled_posts_by_job_role_unadjusted,
                IndCqcColumns.estimate_filled_posts_by_job_role_pre_reallocation,
                IndCqcColumns.estimate_filled_posts_by_job_role,
                IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles,
                PartitionKeys.year,
            ],
            brief="Key columns should contain no null values",
        )
        # categorical
        .col_vals_in_set(
            IndCqcColumns.ascwds_job_role_ratios_merged_source,
            CatValues.ascwds_job_role_ratios_merged_source_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.primary_service_type,
            CatValues.primary_service_type_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.main_job_role_clean_labelled,
            CatValues.main_job_role_labels_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.main_job_group_labelled,
            CatValues.main_job_group_labels_column_values.categorical_values,
        )
        # distinct values
        .specially(
            partial(
                unique_count_equals,
                CatValues.ascwds_job_role_ratios_merged_source_column_values.count_of_categorical_values,
            ),
            pre=lambda source_lf: n_unique_lf(
                source_lf, IndCqcColumns.ascwds_job_role_ratios_merged_source
            ),
            brief=f"{IndCqcColumns.ascwds_job_role_ratios_merged_source} should have exactly {CatValues.ascwds_job_role_ratios_merged_source_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            partial(
                unique_count_equals,
                CatValues.primary_service_type_column_values.count_of_categorical_values,
            ),
            pre=lambda source_lf: n_unique_lf(
                source_lf, IndCqcColumns.primary_service_type
            ),
            brief=f"{IndCqcColumns.primary_service_type} should have exactly {CatValues.primary_service_type_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            partial(
                unique_count_equals,
                CatValues.main_job_role_labels_column_values.count_of_categorical_values,
            ),
            pre=lambda source_lf: n_unique_lf(
                source_lf, IndCqcColumns.main_job_role_clean_labelled
            ),
            brief=f"{IndCqcColumns.main_job_role_clean_labelled} should have exactly {CatValues.main_job_role_labels_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            partial(
                unique_count_equals,
                CatValues.main_job_group_labels_column_values.count_of_categorical_values,
            ),
            pre=lambda source_lf: n_unique_lf(
                source_lf, IndCqcColumns.main_job_group_labelled
            ),
            brief=f"{IndCqcColumns.main_job_group_labelled} should have exactly {CatValues.main_job_group_labels_column_values.count_of_categorical_values} distinct values",
        )
        # numerical
        # Summed job-role posts > 0 is implied by this plus the tolerance check below.
        .col_vals_gt(
            columns=IndCqcColumns.estimate_filled_posts,
            value=0,
            brief="estimate_filled_posts should be > 0",
        )
        .col_vals_ge(
            columns=[
                IndCqcColumns.ascwds_job_role_counts,
                IndCqcColumns.imputed_ascwds_job_role_counts,
                IndCqcColumns.ascwds_job_role_ratios_merged,
            ],
            value=0,
            na_pass=True,
            brief="ascwds_job_role_counts should be >= 0 where present",
        )
        .col_vals_ge(
            columns=[
                IndCqcColumns.estimate_filled_posts_by_job_role_unadjusted,
                IndCqcColumns.estimate_filled_posts_by_job_role_pre_reallocation,
                IndCqcColumns.estimate_filled_posts_by_job_role,
            ],
            value=0,
            brief="ascwds_job_role_counts should be >= 0 where present",
        )
        .col_vals_between(
            columns=[
                IndCqcColumns.ascwds_job_role_ratios,
                IndCqcColumns.imputed_ascwds_job_role_ratios,
                IndCqcColumns.ascwds_job_role_rolling_ratio,
            ],
            left=0,
            right=1,
            na_pass=True,
            brief="Ratios should be between 0 and 1 where present",
        )
        .col_vals_expr(
            difference_within_drift_tolerance_expr(),
            brief=(
                "Difference between estimate_filled_posts and the summed "
                "estimate_filled_posts_by_job_role, rounded to 2dp, should be "
                "between 0 and 1 where present"
            ),
        )
        # Date plausibility
        .col_vals_ge(
            columns=IndCqcColumns.cqc_location_import_date,
            value=CQC_EARLIEST_IMPORT_DATE,
            brief=f"cqc_location_import_date should not be before {CQC_EARLIEST_IMPORT_DATE.strftime('%d/%m/%Y')}",
        )
        .col_vals_between(
            columns=PartitionKeys.year,
            pre=vl.make_convert_col_to_integers_preprocessor(PartitionKeys.year),
            left=2013,
            right=int(datetime.now().year),
            brief="Year should be between 2013 and current year",
        )
        # logical checks
        .col_vals_expr(
            expr=(
                (
                    (
                        (
                            pl.col(IndCqcColumns.job_role_filtering_rule)
                            != pl.lit(JobRoleFilteringRule.populated)
                        )
                        & (pl.col(IndCqcColumns.ascwds_job_role_counts).is_null())
                    )
                    | (
                        (
                            pl.col(IndCqcColumns.job_role_filtering_rule)
                            == pl.lit(JobRoleFilteringRule.populated)
                        )
                        & (pl.col(IndCqcColumns.ascwds_job_role_counts).is_not_null())
                    )
                )
            ),
            brief="ascwds_job_role_counts must be null where job_role_filtering_rule is not populated",
        )
        .specially(
            has_fewer_nulls,
            pre=lambda source_lf: null_counts_lf(
                source_lf,
                IndCqcColumns.imputed_ascwds_job_role_counts,
                IndCqcColumns.ascwds_job_role_counts,
            ),
            brief="imputed_ascwds_job_role_counts should have fewer null values than ascwds_job_role_counts",
        )
        .specially(
            has_fewer_nulls,
            pre=lambda source_lf: null_counts_lf(
                source_lf,
                IndCqcColumns.imputed_ascwds_job_role_ratios,
                IndCqcColumns.ascwds_job_role_ratios,
            ),
            brief="imputed_ascwds_job_role_ratios should have fewer null values than ascwds_job_role_ratios",
        )
        .col_vals_expr(
            expr=(
                (
                    pl.col(IndCqcColumns.ascwds_job_role_counts).is_not_null()
                    & pl.col(IndCqcColumns.ascwds_job_role_ratios).is_not_null()
                )
                | (
                    pl.col(IndCqcColumns.ascwds_job_role_counts).is_null()
                    & pl.col(IndCqcColumns.ascwds_job_role_ratios).is_null()
                )
            ),
            brief="ascwds_job_role_counts and ascwds_job_role_ratios must be populated or not populated on the same rows",
        )
        .col_vals_expr(
            expr=(
                (
                    pl.col(IndCqcColumns.imputed_ascwds_job_role_counts).is_not_null()
                    & pl.col(IndCqcColumns.imputed_ascwds_job_role_ratios).is_not_null()
                )
                | (
                    pl.col(IndCqcColumns.imputed_ascwds_job_role_counts).is_null()
                    & pl.col(IndCqcColumns.imputed_ascwds_job_role_ratios).is_null()
                )
            ),
            brief="imputed_ascwds_job_role_counts and imputed_ascwds_job_role_ratios must be populated or not populated on the same rows",
        )
        .col_vals_expr(
            ascwds_job_role_ratios_merged_matches_coalesce_source(),
            brief=(
                "Where ascwds_job_role_ratios is not null, ascwds_job_role_ratios_merged should "
                "equal it. Otherwise, where imputed_ascwds_job_role_ratios is not null, "
                "ascwds_job_role_ratios_merged should equal it. Otherwise, "
                "ascwds_job_role_ratios_merged should equal ascwds_job_role_rolling_ratio."
            ),
        )
        # estimates between (inclusive)
        .col_vals_expr(
            estimates_percentage_expressions(
                JobGroupLabels.direct_care,
                req_pcts[JobGroupLabels.direct_care],
            ),
            brief="Check percentage of filled posts for direct care",
        )
        .col_vals_expr(
            estimates_percentage_expressions(
                JobGroupLabels.managers, req_pcts[JobGroupLabels.managers]
            ),
            brief="Check percentage of filled posts for managers",
        )
        .col_vals_expr(
            estimates_percentage_expressions(
                JobGroupLabels.regulated_professions,
                req_pcts[JobGroupLabels.regulated_professions],
            ),
            brief="Check percentage of filled posts for regulated professions",
        )
        .col_vals_expr(
            estimates_percentage_expressions(
                JobGroupLabels.other, req_pcts[JobGroupLabels.other]
            ),
            brief="Check percentage of filled posts for other",
        )
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, f"{reports_path}other_validation/")


def n_unique_lf(source_lf: pl.LazyFrame, column: str) -> pl.LazyFrame:
    """Counts the distinct values (including null) in a column.

    Lazy, so only `column` is read from the source.

    Args:
        source_lf (pl.LazyFrame): the lazy source dataset
        column (str): the column to count distinct values in

    Returns:
        pl.LazyFrame: a single-value frame holding the distinct count
    """
    return source_lf.select(pl.col(column).n_unique())


def unique_count_equals(expected: int, distinct_count_df: pl.DataFrame) -> bool:
    """Checks a distinct count matches the expected value.

    `expected` comes first so `partial` binds it positionally, leaving pointblank's
    `specially` a single-parameter callable.

    Args:
        expected (int): the expected distinct count
        distinct_count_df (pl.DataFrame): single-value frame from `n_unique_lf`

    Returns:
        bool: True if the distinct count equals `expected`
    """
    return distinct_count_df.item() == expected


def null_counts_lf(
    source_lf: pl.LazyFrame, fewer_nulls_column: str, more_nulls_column: str
) -> pl.LazyFrame:
    """Counts the nulls in two columns.

    Lazy, so only the two columns are read from the source.

    Args:
        source_lf (pl.LazyFrame): the lazy source dataset
        fewer_nulls_column (str): the column expected to have fewer nulls
        more_nulls_column (str): the column expected to have more nulls

    Returns:
        pl.LazyFrame: a single-row frame with `fewer_nulls` and `more_nulls` counts
    """
    return source_lf.select(
        pl.col(fewer_nulls_column).null_count().alias("fewer_nulls"),
        pl.col(more_nulls_column).null_count().alias("more_nulls"),
    )


def has_fewer_nulls(null_counts_df: pl.DataFrame) -> bool:
    """Checks the first column has strictly fewer nulls than the second.

    Args:
        null_counts_df (pl.DataFrame): single-row frame from `null_counts_lf`

    Returns:
        bool: True if `fewer_nulls` is less than `more_nulls`
    """
    return null_counts_df["fewer_nulls"].item() < null_counts_df["more_nulls"].item()


def difference_within_drift_tolerance_expr() -> pl.Expr:
    """
    Constructs an expression checking that
        difference_between_estimate_filled_posts_and_summed_job_roles, rounded to
        2dp, falls between 0 and 1 inclusive.

    Rounding to 2dp absorbs float32 accumulation drift on both sides: a small
        negative drift below zero, and a small overshoot above the flat 1
        allowance for the registered manager adjustment.

    Returns:
        pl.Expr: the expression for validating the difference is within tolerance
    """
    difference_col = pl.col(
        IndCqcColumns.difference_between_estimate_filled_posts_and_summed_job_roles
    )

    return difference_col.is_null() | difference_col.round(2).is_between(0, 1)


def ascwds_job_role_ratios_merged_matches_coalesce_source() -> pl.Expr:
    """
    Constructs an expression checking that ascwds_job_role_ratios_merged equals whichever of
        the three coalesced source columns took priority for that row, matching the coalesce
        order used to build it (see polars_utils.utils.coalesce_with_source_labels).

    Returns:
        pl.Expr: the expression for validating the merged ratio against its priority source column
    """
    merged_col = pl.col(IndCqcColumns.ascwds_job_role_ratios_merged)
    ratios_col = pl.col(IndCqcColumns.ascwds_job_role_ratios)
    imputed_col = pl.col(IndCqcColumns.imputed_ascwds_job_role_ratios)

    return (
        (ratios_col.is_not_null() & (merged_col == ratios_col))
        | (
            ratios_col.is_null()
            & imputed_col.is_not_null()
            & (merged_col == imputed_col)
        )
        | (
            ratios_col.is_null()
            & imputed_col.is_null()
            & (merged_col == pl.col(IndCqcColumns.ascwds_job_role_rolling_ratio))
        )
    )


def estimates_percentage_expressions(name: str, pcts: tuple[float]) -> pl.Expr:
    """
    Constructs an expression to calculate the percentage of filled posts for a given job
        group per import date across all locations and check if it falls within the specified range.

    Args:
        name (str): the name of the job group to calculate the percentage for
        pcts (tuple[float]): the lower and upper bounds for the acceptable percentage range

    Returns:
        pl.Expr: the expression for validating the percentage

    Raises:
        ValueError: if pcts is not a list of two numbers
    """
    job_role_estimate_col = pl.col(IndCqcColumns.estimate_filled_posts_by_job_role)
    if len(pcts) != 2 or not all(isinstance(pct, (int, float)) for pct in pcts):
        raise ValueError(
            "pcts must be a tuple of two values: (lower_bound, upper_bound)"
        )

    expr = (
        pl.when(pl.col(IndCqcColumns.main_job_group_labelled) == name)
        .then(job_role_estimate_col)
        .otherwise(0)
        .sum()
        / job_role_estimate_col.sum()
    )
    return ((expr >= pcts[0]) & (expr <= pcts[1])).over(
        pl.col(IndCqcColumns.cqc_location_import_date)
    )


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--compare_path", "The filepath of the comparison dataset"),
        ("--reports_path", "The filepath to output reports"),
    )
    print(f"Starting validation for {args.source_path}")

    main(args.bucket_name, args.source_path, args.compare_path, args.reports_path)
    print(f"Validation of {args.source_path} complete")
