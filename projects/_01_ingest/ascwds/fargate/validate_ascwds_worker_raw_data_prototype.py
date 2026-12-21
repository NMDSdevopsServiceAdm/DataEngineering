"""THROWAWAY (ticket 2593): validate_ascwds_worker_raw_data.py with RunDiagnostics.

Measures memory per stage (read, each pointblank step, report) to find the OOM
cause. Writes reports to a distinct path. Delete before merging to main.
"""

import sys

import pointblank as pb

from polars_utils import utils
from polars_utils.run_diagnostics import RunDiagnostics
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.raw_data_files.ascwds_worker_columns import (
    AscwdsWorkerColumns as AWK,
)
from utils.column_values.ascwds_labelled_vocab import NOT_KNOWN_JOB_ROLE
from utils.column_values.categorical_columns_by_dataset import (
    ASCWDSWorkerRawCategoricalValues as CatValues,
)


def main(bucket_name: str, source_path: str, reports_path: str) -> None:
    diagnostics = RunDiagnostics(
        "validate_worker_raw_prototype",
        f"{bucket_name}",
        sample_interval_seconds=1,
    ).start()
    print(f"Run diagnostics: s3://{diagnostics.bucket}/{diagnostics.prefix}")
    try:
        validated_columns = [
            AWK.establishment_id,
            AWK.worker_id,
            AWK.main_job_role_id,
            AWK.import_date,
        ]
        source = f"s3://{bucket_name}/{source_path}"
        diagnostics.checkpoint(
            "before_read",
            utils.scan_parquet(source, selected_columns=validated_columns),
        )
        source_df = utils.read_parquet(source, selected_columns=validated_columns)
        print(f"Read {source_df.shape}, {source_df.estimated_size('mb'):.0f}MB")
        diagnostics.checkpoint("after_read")

        known_values = CatValues.main_job_role_id_column_values.categorical_values
        count_of_known_values = (
            CatValues.main_job_role_id_column_values.count_of_categorical_values
        )

        validation = pb.Validate(
            data=source_df,
            label=f"Validation of {source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        validation = validation.col_vals_not_null(columns=validated_columns)
        diagnostics.checkpoint("after_define_not_null")
        validation = validation.col_vals_in_set(
            AWK.main_job_role_id, [*known_values, NOT_KNOWN_JOB_ROLE]
        )
        diagnostics.checkpoint("after_define_in_set")
        validation = validation.specially(
            vl.is_unique_count_equal(AWK.main_job_role_id, count_of_known_values + 1)
        )
        diagnostics.checkpoint("after_define_specially")

        validation = validation.interrogate()
        diagnostics.checkpoint("after_interrogate")

        try:
            vl.write_reports(validation, bucket_name, reports_path)
        except AssertionError as error:
            print(f"Validation failed (expected for a diagnostic run): {error}")
        diagnostics.checkpoint("after_write_reports")
    finally:
        diagnostics.stop()


if __name__ == "__main__":
    print(f"Prototype called with parameters: {sys.argv}")
    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--reports_path", "The filepath to output reports"),
    )
    main(args.bucket_name, args.source_path, args.reports_path)
