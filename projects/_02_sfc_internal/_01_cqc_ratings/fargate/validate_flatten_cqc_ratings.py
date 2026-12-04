import sys

import pointblank as pb
import polars as pl

from polars_utils import utils
from polars_utils.expressions import str_length_cols
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from projects._02_sfc_internal._01_cqc_ratings.fargate.utils.utils import (
    KNOWN_RATINGS,
    RATING_COLUMNS,
)
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_names.validation_table_columns import Validation
from utils.column_values.categorical_column_values import CQCRatingsValues

KEY_QUESTION_VALUE_COLUMNS = [
    CQCRatings.safe_rating_value,
    CQCRatings.well_led_rating_value,
    CQCRatings.caring_rating_value,
    CQCRatings.responsive_rating_value,
    CQCRatings.effective_rating_value,
]


def main(
    bucket_name: str,
    data_requests_source_path: str,
    data_requests_reports_path: str,
    benchmarks_source_path: str,
    benchmarks_reports_path: str,
) -> None:
    """
    Validates the data requests ratings dataset, then the benchmark ratings dataset.

    Each report is written before the next dataset is read. A failed validation
    raises, so the benchmark dataset is only validated if the data requests dataset
    passes.

    Args:
        bucket_name (str): Bucket (name only) holding the datasets and reports.
        data_requests_source_path (str): Path of the data requests ratings dataset.
        data_requests_reports_path (str): Path to write the data requests reports to.
        benchmarks_source_path (str): Path of the benchmark ratings dataset.
        benchmarks_reports_path (str): Path to write the benchmark reports to.
    """
    validate_data_requests_ratings(
        bucket_name, data_requests_source_path, data_requests_reports_path
    )
    validate_benchmark_ratings(
        bucket_name, benchmarks_source_path, benchmarks_reports_path
    )


def validate_data_requests_ratings(
    bucket_name: str, source_path: str, reports_path: str
) -> None:
    """
    Validates the data requests ratings dataset and writes the reports.

    All columns are read because row distinctness is checked across every column.

    Args:
        bucket_name (str): Bucket (name only) holding the dataset and reports.
        source_path (str): Path of the dataset to validate.
        reports_path (str): Path to write the reports to.
    """
    ratings_df = utils.read_parquet(f"s3://{bucket_name}/{source_path}").with_columns(
        str_length_cols([CQCRatings.location_id_hash])
    )

    validation = (
        pb.Validate(
            data=ratings_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .col_vals_not_null(
            [
                CQCL.location_id,
                CQCRatings.location_id_hash,
                CQCRatings.latest_rating_flag,
                *KEY_QUESTION_VALUE_COLUMNS,
                CQCRatings.total_rating_value,
            ]
        )
        .rows_distinct()
        .col_vals_between(Validation.location_id_hash_length, 20, 20)
        .col_vals_in_set(RATING_COLUMNS, [*KNOWN_RATINGS.values(), None])
        .col_vals_between(KEY_QUESTION_VALUE_COLUMNS, 0, 4)
        .col_vals_between(CQCRatings.total_rating_value, 0, 20)
        .col_vals_in_set(CQCRatings.latest_rating_flag, [0, 1])
        .col_vals_eq(
            Validation.latest_rating_flag_count,
            1,
            pre=count_latest_rating_flags_per_location,
            brief="Each location needs exactly one row with latest_rating_flag of 1",
        )
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, reports_path)


def validate_benchmark_ratings(
    bucket_name: str, source_path: str, reports_path: str
) -> None:
    """
    Validates the benchmark ratings dataset and writes the reports.

    Args:
        bucket_name (str): Bucket (name only) holding the dataset and reports.
        source_path (str): Path of the dataset to validate.
        reports_path (str): Path to write the reports to.
    """
    benchmarks_df = utils.read_parquet(
        f"s3://{bucket_name}/{source_path}",
        selected_columns=[
            CQCRatings.benchmarks_location_id,
            CQCRatings.benchmarks_establishment_id,
            CQCRatings.benchmarks_overall_rating,
            CQCRatings.good_or_outstanding_flag,
        ],
    )

    validation = (
        pb.Validate(
            data=benchmarks_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .col_vals_not_null(
            [
                CQCRatings.benchmarks_location_id,
                CQCRatings.benchmarks_establishment_id,
                CQCRatings.benchmarks_overall_rating,
                CQCRatings.good_or_outstanding_flag,
            ]
        )
        .rows_distinct()
        .col_vals_in_set(
            CQCRatings.benchmarks_overall_rating, list(KNOWN_RATINGS.values())
        )
        .col_vals_in_set(CQCRatings.good_or_outstanding_flag, [0, 1])
        .col_vals_in_set(
            CQCRatings.benchmarks_overall_rating,
            [CQCRatingsValues.outstanding, CQCRatingsValues.good],
            pre=filter_to_good_or_outstanding_flagged,
            brief="overall_rating needs to be Outstanding or Good when the good or outstanding flag is 1",
        )
        .col_vals_not_in_set(
            CQCRatings.benchmarks_overall_rating,
            [CQCRatingsValues.outstanding, CQCRatingsValues.good],
            pre=filter_to_good_or_outstanding_unflagged,
            brief="overall_rating needs to not be Outstanding or Good when the good or outstanding flag is 0",
        )
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, reports_path)


def filter_to_good_or_outstanding_flagged(df: pl.DataFrame) -> pl.DataFrame:
    """
    Keeps the rows flagged as good or outstanding.

    Args:
        df (pl.DataFrame): Benchmark ratings with the good or outstanding flag.

    Returns:
        pl.DataFrame: The rows where the flag is 1.
    """
    return df.filter(pl.col(CQCRatings.good_or_outstanding_flag) == 1)


def filter_to_good_or_outstanding_unflagged(df: pl.DataFrame) -> pl.DataFrame:
    """
    Keeps the rows not flagged as good or outstanding.

    Args:
        df (pl.DataFrame): Benchmark ratings with the good or outstanding flag.

    Returns:
        pl.DataFrame: The rows where the flag is 0.
    """
    return df.filter(pl.col(CQCRatings.good_or_outstanding_flag) == 0)


def count_latest_rating_flags_per_location(df: pl.DataFrame) -> pl.DataFrame:
    """
    Counts the rows flagged as the latest rating for each location.

    Args:
        df (pl.DataFrame): Ratings with the location ID and latest rating flag.

    Returns:
        pl.DataFrame: One row per location with its count of rows flagged 1.
    """
    return df.group_by(CQCL.location_id).agg(
        pl.col(CQCRatings.latest_rating_flag)
        .sum()
        .alias(Validation.latest_rating_flag_count)
    )


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source datasets and validation reports"),
        (
            "--data_requests_source_path",
            "The filepath of the data requests ratings dataset to validate",
        ),
        (
            "--data_requests_reports_path",
            "The filepath to output the data requests reports",
        ),
        (
            "--benchmarks_source_path",
            "The filepath of the benchmark ratings dataset to validate",
        ),
        (
            "--benchmarks_reports_path",
            "The filepath to output the benchmark reports",
        ),
    )
    print(f"Starting validation for {args.data_requests_source_path}")

    main(
        args.bucket_name,
        args.data_requests_source_path,
        args.data_requests_reports_path,
        args.benchmarks_source_path,
        args.benchmarks_reports_path,
    )
    print("Validation of ratings datasets complete")
