"""THROWAWAY (ticket 2593): worker raw validation, one pointblank step per run.

The VALIDATION_STEP env var picks which single step to interrogate, so each
step's memory use is measured in its own task. Delete before merging to main.
"""

import os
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


def main(bucket_name: str, source_path: str) -> None:
    step = os.environ["VALIDATION_STEP"]
    diagnostics = RunDiagnostics(
        f"validate_worker_raw_prototype_{step}",
        bucket_name,
        sample_interval_seconds=1,
    ).start()
    print(f"Run diagnostics ({step}): s3://{diagnostics.bucket}/{diagnostics.prefix}")
    try:
        validated_columns = [
            AWK.establishment_id,
            AWK.worker_id,
            AWK.main_job_role_id,
            AWK.import_date,
        ]
        source_df = utils.read_parquet(
            f"s3://{bucket_name}/{source_path}", selected_columns=validated_columns
        )
        diagnostics.checkpoint("after_read")

        known_values = CatValues.main_job_role_id_column_values.categorical_values
        count_of_known_values = (
            CatValues.main_job_role_id_column_values.count_of_categorical_values
        )

        validation = pb.Validate(
            data=source_df,
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        if step == "not_null":
            validation = validation.col_vals_not_null(columns=validated_columns)
        elif step == "in_set":
            validation = validation.col_vals_in_set(
                AWK.main_job_role_id, [*known_values, NOT_KNOWN_JOB_ROLE]
            )
        elif step == "n_unique":
            validation = validation.specially(
                vl.is_unique_count_equal(
                    AWK.main_job_role_id, count_of_known_values + 1
                )
            )
        else:
            raise ValueError(f"Unknown VALIDATION_STEP: {step}")

        diagnostics.checkpoint(f"before_interrogate_{step}")
        validation = validation.interrogate()
        diagnostics.checkpoint(f"after_interrogate_{step}")
    finally:
        diagnostics.stop()


if __name__ == "__main__":
    print(f"Prototype called with parameters: {sys.argv}")
    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset"),
        ("--source_path", "The filepath of the dataset to validate"),
    )
    main(args.bucket_name, args.source_path)
