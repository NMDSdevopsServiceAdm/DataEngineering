import sys

import pointblank as pb

from polars_utils import utils
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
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

COMPARE_COLS_TO_IMPORT = [
    IndCqcColumns.location_id,
]


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    """Validates the merged dataset and writes a summary report and failure outputs.

    The merge left-joins prepared workplace data onto the employment status
    estimates, so the output has exactly as many rows as the estimates and
    carries their descriptive columns.

    Args:
        bucket_name (str): the bucket (name only) in which to source the dataset
            and output the report to (should correspond to workspace / feature
            branch name)
        source_path (str): the source dataset path to be validated
        compare_path (str): the path to the dataset to compare against
        reports_path (str): the output path to write reports to
    """
    source_df = utils.read_parquet(source=f"s3://{bucket_name}/{source_path}")
    compare_df = utils.read_parquet(
        source=f"s3://{bucket_name}/{compare_path}",
        selected_columns=COMPARE_COLS_TO_IMPORT,
    )
    expected_row_count = compare_df.height

    validation = (
        pb.Validate(
            data=source_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        # dataset size
        .row_count_match(
            expected_row_count,
            brief=f"Expects {expected_row_count} rows",
        )
        # provider_id, carried from the employment status estimates
        .col_vals_not_null(
            IndCqcColumns.provider_id,
            brief="provider_id has no nulls",
        )
        # numeric - submitted employee counts
        .col_vals_ge(
            SLVCols.ascwds_workplace_employees,
            0,
            na_pass=True,
            brief="ascwds_workplace_employees is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_worker_employees,
            0,
            na_pass=True,
            brief="ascwds_worker_employees is greater than or equal to 0",
        )
        # categorical - confirms published_job_role_label, one of this merge's
        # join keys, retained valid values through the join
        .col_vals_in_set(
            IndCqcColumns.published_job_role_label,
            SLVPrepareCategoricalValues.published_job_role_labels_column_values.categorical_values,
        )
        # categorical - descriptive columns carried from the employment status
        # estimates; col_vals_in_set has no na_pass, so it also enforces completeness
        .col_vals_in_set(
            IndCqcColumns.primary_service_type,
            CatValues.primary_service_type_column_values.categorical_values,
            brief="primary_service_type is one of the expected values",
        )
        .col_vals_in_set(
            IndCqcColumns.current_region,
            CatValues.current_region_column_values.categorical_values,
            brief="current_region is one of the expected ONS regions",
        )
        .col_vals_in_set(
            IndCqcColumns.current_cssr,
            CatValues.current_cssr_column_values.categorical_values,
            brief="current_cssr is one of the expected local authorities",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.published_job_role_label,
                SLVPrepareCategoricalValues.published_job_role_labels_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.published_job_role_label} should have exactly "
            f"{SLVPrepareCategoricalValues.published_job_role_labels_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.primary_service_type,
                CatValues.primary_service_type_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.primary_service_type} should have exactly "
            f"{CatValues.primary_service_type_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.current_region,
                CatValues.current_region_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.current_region} should have exactly "
            f"{CatValues.current_region_column_values.count_of_categorical_values} distinct values",
        )
        .specially(
            vl.is_unique_count_equal(
                IndCqcColumns.current_cssr,
                CatValues.current_cssr_column_values.count_of_categorical_values,
            ),
            brief=f"{IndCqcColumns.current_cssr} should have exactly "
            f"{CatValues.current_cssr_column_values.count_of_categorical_values} distinct values",
        )
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, reports_path)


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--compare_path", "The filepath of the dataset to compare against"),
        ("--reports_path", "The filepath to output reports"),
    )
    print(f"Starting validation for {args.source_path}")

    main(args.bucket_name, args.source_path, args.compare_path, args.reports_path)
    print(f"Validation of {args.source_path} complete")
