import sys

import pointblank as pb

from polars_utils import utils
from polars_utils.validation import actions as vl
from polars_utils.validation.actions import add_list_column_validation_check_flags
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedColumns as CQCLClean,
)
from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedNewValidationColumns as CQCLVal,
)
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys
from utils.column_values.categorical_column_values import NumericTrueFalse

compare_columns_to_import = [
    Keys.import_date,
    CQCLClean.location_id,
]


def main(
    bucket_name: str, source_path: str, reports_path: str, compare_path: str
) -> None:
    """Validates the flattened delta locations and writes the report and failure outputs.

    Only the validated columns are read. `relationships_types` is a list column,
    so it is checked via flag columns rather than directly.

    Args:
        bucket_name (str): the bucket (name only) holding the datasets and reports.
        source_path (str): the dataset path to validate.
        reports_path (str): the output path to write reports to.
        compare_path (str): the dataset path to compare against for expected row count.
    """
    source_df = utils.read_parquet(
        f"s3://{bucket_name}/{source_path}",
        selected_columns=[
            CQCLClean.location_id,
            Keys.import_date,
            CQCLClean.relationships_types,
        ],
    )
    source_df = add_list_column_validation_check_flags(
        source_df, [CQCLClean.relationships_types]
    )

    compare_df = utils.read_parquet(
        f"s3://{bucket_name}/{compare_path}",
        selected_columns=compare_columns_to_import,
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
            brief=f"Flattened file has {source_df.height} rows but expecting {expected_row_count} rows",
        )
        # complete columns
        .col_vals_not_null([CQCLClean.location_id, Keys.import_date])
        .col_vals_in_set(
            CQCLVal.relationships_types_is_not_null, [NumericTrueFalse.true]
        )
        # index columns
        .rows_distinct([CQCLClean.location_id, Keys.import_date])
        .interrogate()
    )
    vl.write_reports(validation, bucket_name, reports_path)


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--reports_path", "The filepath to output reports"),
        (
            "--compare_path",
            "The filepath to a dataset to compare against for expected size",
        ),
    )
    print(f"Starting validation for {args.source_path}")

    main(args.bucket_name, args.source_path, args.reports_path, args.compare_path)
    print(f"Validation of {args.source_path} complete")
