import sys
from datetime import date

import pointblank as pb
import polars as pl

from polars_utils import utils
from polars_utils.expressions import str_length_cols
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AscWdsColumns,
)
from utils.column_names.coverage_columns import CoverageColumns
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys
from utils.column_names.reconciliation_columns import ReconciliationColumns
from utils.column_names.validation_table_columns import Validation
from utils.column_values.categorical_columns_by_dataset import (
    LocationsApiCleanedCategoricalValues as CatValues,
)


def main(
    bucket_name: str,
    source_path: str,
    reports_path: str,
    compare_path: str,
    monthly_source_path: str,
    monthly_reports_path: str,
) -> None:
    """Validates the merged coverage dataset, then the monthly coverage dataset.

    `vl.write_reports` raises if a validation fails, so the monthly dataset is only
    validated once the merged dataset passes.

    Args:
        bucket_name (str): the bucket (name only) in which to source the datasets and output the reports to
            - shoud correspond to workspace / feature branch name
        source_path (str): the merged coverage dataset path to be validated
        reports_path (str): the output path to write the merged coverage reports to
        compare_path (str): path to a dataset to compare against for expected size
        monthly_source_path (str): the monthly coverage dataset path to be validated
        monthly_reports_path (str): the output path to write the monthly coverage reports to
    """
    merged_validation = validate_merged_coverage_data(
        bucket_name, source_path, compare_path
    )
    vl.write_reports(merged_validation, bucket_name, reports_path)
    del merged_validation  # frees the wide merged frame before loading monthly

    monthly_validation = validate_monthly_coverage_data(
        bucket_name, monthly_source_path, source_path
    )
    vl.write_reports(monthly_validation, bucket_name, monthly_reports_path)


def validate_merged_coverage_data(
    bucket_name: str, source_path: str, compare_path: str
) -> pb.Validate:
    """Validates the merged coverage dataset.

    Args:
        bucket_name (str): the bucket (name only) containing the datasets
        source_path (str): the merged coverage dataset path
        compare_path (str): path to a dataset to compare against for expected size

    Returns:
        pb.Validate: the interrogated validation
    """
    source_df = utils.read_parquet(
        f"s3://{bucket_name}/{source_path}", exclude_complex_types=True
    ).with_columns(
        str_length_cols([IndCqcColumns.location_id, IndCqcColumns.provider_id]),
    )
    compare_df = utils.read_parquet(f"s3://{bucket_name}/{compare_path}")
    expected_row_count = calculate_expected_size_of_merged_coverage_dataset(compare_df)

    validation = (
        pb.Validate(
            data=source_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .row_count_match(
            expected_row_count,
            brief=f"Merged coverage file has {source_df.height} rows but expecting {expected_row_count} rows",
        )
        .rows_distinct(
            [
                IndCqcColumns.location_id,
                IndCqcColumns.cqc_location_import_date,
            ],
        )
    )
    return add_coverage_column_checks(
        validation, dormancy_contains_nulls=True
    ).interrogate()


def validate_monthly_coverage_data(
    bucket_name: str, source_path: str, merged_source_path: str
) -> pb.Validate:
    """Validates the monthly (single import date) coverage dataset.

    Args:
        bucket_name (str): the bucket (name only) containing the datasets
        source_path (str): the monthly coverage dataset path
        merged_source_path (str): the merged coverage dataset path, used to get the
            expected row count

    Returns:
        pb.Validate: the interrogated validation
    """
    source_df = utils.read_parquet(
        f"s3://{bucket_name}/{source_path}", exclude_complex_types=True
    ).with_columns(
        str_length_cols([IndCqcColumns.location_id, IndCqcColumns.provider_id]),
    )
    import_date = source_df[IndCqcColumns.cqc_location_import_date].max()
    expected_row_count = count_rows_on_import_date(
        f"s3://{bucket_name}/{merged_source_path}", import_date
    )

    validation = (
        pb.Validate(
            data=source_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .specially(
            vl.is_unique_count_equal(IndCqcColumns.cqc_location_import_date, 1),
            brief=f"{IndCqcColumns.cqc_location_import_date} needs exactly one distinct value",
        )
        .row_count_match(
            expected_row_count,
            brief=f"Monthly coverage file has {source_df.height} rows but merged coverage has {expected_row_count} rows on {import_date}",
        )
        .rows_distinct([IndCqcColumns.location_id])
    )
    return add_coverage_column_checks(
        validation, dormancy_contains_nulls=False
    ).interrogate()


def add_coverage_column_checks(
    validation: pb.Validate, dormancy_contains_nulls: bool
) -> pb.Validate:
    """Adds the column checks shared by the merged and monthly coverage datasets.

    Args:
        validation (pb.Validate): validation to add the checks to
        dormancy_contains_nulls (bool): whether the dormancy column is expected to
            contain nulls as well as the categorical values

    Returns:
        pb.Validate: the validation with the column checks added
    """
    dormancy_values = CatValues.dormancy_column_values.categorical_values
    if dormancy_contains_nulls:
        dormancy_values = [*dormancy_values, None]

    return (
        validation
        # complete columns
        .col_vals_not_null(
            [
                IndCqcColumns.location_id,
                IndCqcColumns.name,
                IndCqcColumns.cqc_location_import_date,
                IndCqcColumns.care_home,
                IndCqcColumns.provider_id,
                IndCqcColumns.cqc_sector,
                IndCqcColumns.imputed_registration_date,
                IndCqcColumns.primary_service_type,
                IndCqcColumns.current_ons_import_date,
                IndCqcColumns.postcode,
                IndCqcColumns.current_cssr,
                IndCqcColumns.current_region,
                IndCqcColumns.current_rural_urban_indicator_2011,
                CoverageColumns.in_ascwds,
                CoverageColumns.la_monthly_coverage,
                CoverageColumns.locations_monthly_change,
                CoverageColumns.new_registrations_monthly,
                CoverageColumns.new_registrations_ytd,
            ]
        )
        # incomplete column exists
        .col_exists(
            [
                AscWdsColumns.ascwds_workplace_import_date,
                AscWdsColumns.master_update_date,
                AscWdsColumns.nmds_id,
                IndCqcColumns.dormancy,
                CQCRatingsColumns.overall_rating,
                IndCqcColumns.provider_name,
                ReconciliationColumns.parents_or_singles_and_subs,
                CoverageColumns.coverage_monthly_change,
                AscWdsColumns.last_logged_in_date,
            ]
        )
        # greater than or equal to
        .col_vals_ge(CoverageColumns.new_registrations_monthly, 0)
        .col_vals_ge(CoverageColumns.new_registrations_ytd, 0)
        # between (inclusive)
        .col_vals_between(Validation.location_id_length, 3, 14)
        .col_vals_between(Validation.provider_id_length, 3, 14)
        .col_vals_between(CoverageColumns.in_ascwds, 0, 1)
        .col_vals_between(CoverageColumns.la_monthly_coverage, 0, 1)
        .col_vals_between(CoverageColumns.coverage_monthly_change, -1, 1, na_pass=True)
        # categorical
        .col_vals_in_set(
            IndCqcColumns.care_home,
            CatValues.care_home_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.current_cssr,
            CatValues.current_cssr_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.current_region,
            CatValues.current_region_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.current_rural_urban_indicator_2011,
            CatValues.current_rui_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.cqc_sector,
            CatValues.sector_column_values.categorical_values,
        )
        .col_vals_in_set(
            IndCqcColumns.dormancy,
            dormancy_values,
        )
        .col_vals_in_set(
            IndCqcColumns.primary_service_type,
            CatValues.primary_service_type_column_values.categorical_values,
        )
        # distinct values
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.care_home,
                CatValues.care_home_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.care_home} needs to be one of {CatValues.care_home_column_values.categorical_values}",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.current_cssr,
                CatValues.current_cssr_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.current_cssr} needs to be one of {CatValues.current_cssr_column_values.categorical_values}",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.current_region,
                CatValues.current_region_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.current_region} needs to be one of {CatValues.current_region_column_values.categorical_values}",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.current_rural_urban_indicator_2011,
                CatValues.current_rui_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.current_rural_urban_indicator_2011} needs to be one of {CatValues.current_rui_column_values.categorical_values}",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.cqc_sector,
                CatValues.sector_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.cqc_sector} needs to be one of {CatValues.sector_column_values.categorical_values}",
        )
        .specially(
            vl.is_unique_count_equal(IndCqcColumns.dormancy, len(dormancy_values)),
            brief=f"{IndCqcColumns.dormancy} needs to be one of {dormancy_values}",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.primary_service_type,
                CatValues.primary_service_type_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.primary_service_type} needs to be one of {CatValues.primary_service_type_column_values.categorical_values}",
        )
    )


def count_rows_on_import_date(source: str, import_date: date) -> int:
    """Counts the rows in a dataset with a given import date.

    Kept lazy with only the import date column read, as the merged dataset is very
    wide and large.

    Args:
        source (str): full s3 path of the dataset
        import_date (date): the import date to count rows for

    Returns:
        int: number of rows with that import date
    """
    return (
        utils.scan_parquet(
            source, selected_columns=[IndCqcColumns.cqc_location_import_date]
        )
        .filter(pl.col(IndCqcColumns.cqc_location_import_date) == import_date)
        .select(pl.len())
        .collect(engine="streaming")
        .item()
    )


# Note: this earliest-day-per-month logic duplicates the concept generalised into
# polars_utils.filtering_utils.earliest_file_per_month_filter_expr (ticket 1822). Could be
# unified if this function is changed to operate on a single date column instead of
# separate year/month/day columns.
def calculate_expected_size_of_merged_coverage_dataset(
    df: pl.DataFrame,
) -> int:
    """
    Get unique rows based on import_date, name, postcode and care_home columns and then calls the reduce function to get
    monthly dataset count.

    Args:
        df (pl.DataFrame): Input dataframe

    Returns:
        int: Expected sze of the DataFrame
    """
    df = df.unique(
        subset=[
            IndCqcColumns.cqc_location_import_date,
            IndCqcColumns.name,
            IndCqcColumns.postcode,
            IndCqcColumns.care_home,
        ]
    )
    earliest_day_in_month = "first_day_in_month"

    df = (
        df.with_columns(
            pl.col(Keys.day)
            .sort_by(Keys.day)
            .first()
            .over([Keys.year, Keys.month])
            .alias(earliest_day_in_month)
        )
        .filter(pl.col(earliest_day_in_month) == pl.col(Keys.day))
        .drop(earliest_day_in_month)
    )
    expected_size = df.height
    return expected_size


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source datasets and validation reports"),
        ("--source_path", "The filepath of the merged dataset to validate"),
        ("--reports_path", "The filepath to output merged dataset reports"),
        (
            "--compare_path",
            "The filepath to a dataset to compare against for expected size",
        ),
        ("--monthly_source_path", "The filepath of the monthly dataset to validate"),
        ("--monthly_reports_path", "The filepath to output monthly dataset reports"),
    )
    print(f"Starting validation for {args.source_path} and {args.monthly_source_path}")

    main(
        args.bucket_name,
        args.source_path,
        args.reports_path,
        args.compare_path,
        args.monthly_source_path,
        args.monthly_reports_path,
    )
    print(f"Validation of {args.source_path} and {args.monthly_source_path} complete")
