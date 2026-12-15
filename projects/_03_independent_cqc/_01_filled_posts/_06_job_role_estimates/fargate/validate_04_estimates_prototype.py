"""THROWAWAY: memory diagnostics for validate_04_estimates.py. Delete after ticket 2570.

Reads each validation's columns on their own, then runs each validation, with a
memory checkpoint and flushed print between steps, so an OOM kill shows which
step was running.
"""

import copy
import gc
import os
import sys

import pointblank as pb
import polars as pl
import validate_04_estimates as v

from polars_utils import utils
from polars_utils.run_diagnostics import RunDiagnostics


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    variant = os.environ.get("VARIANT", "default")
    diagnostics = RunDiagnostics(
        f"validate_04_estimates_prototype_{variant}",
        bucket_name,
        sample_interval_seconds=0.5,
    ).start()
    print(
        f"Run diagnostics: s3://{diagnostics.bucket}/{diagnostics.prefix}", flush=True
    )
    print(f"polars {pl.__version__}, pointblank {pb.__version__}", flush=True)
    diagnostics.checkpoint(
        f"versions_polars_{pl.__version__}_pointblank_{pb.__version__}"
    )
    source = f"s3://{bucket_name}/{source_path}"
    compare = f"s3://{bucket_name}/{compare_path}"
    try:
        for stage, path, columns in [
            ("index_cols", source, v.INDEX_VALIDATION_COLS_TO_IMPORT),
            ("other_cols", source, v.OTHER_VALIDATION_COLS_TO_IMPORT),
            ("compare_cols", compare, v.IND_CQC_IMPUTE_COLS_TO_IMPORT),
        ]:
            diagnostics.checkpoint(f"before_read_{stage}")
            print(f"Reading {stage}", flush=True)
            df = utils.read_parquet(source=path, selected_columns=columns)
            print(f"Read {stage}: {df.height} rows", flush=True)
            diagnostics.checkpoint(f"after_read_{stage}")
            del df
            gc.collect()
            diagnostics.checkpoint(f"after_free_{stage}")

        diagnostics.checkpoint("before_index_validation")
        v.index_validation(bucket_name, source_path, reports_path)
        diagnostics.checkpoint("after_index_validation")
        gc.collect()

        diagnostics.checkpoint("before_other_validation")
        if os.environ.get("PER_STEP") == "1":
            original_interrogate = pb.Validate.interrogate

            def interrogate_each_step(self, *args, **kwargs):
                for number, step in enumerate(list(self.validation_info), start=1):
                    single_step = copy.copy(self)
                    single_step.validation_info = [copy.copy(step)]
                    label = f"step_{number:02d}_{step.assertion_type}"
                    print(f"{label}: {step.brief}", flush=True)
                    diagnostics.checkpoint(f"before_{label}")
                    original_interrogate(single_step, *args, **kwargs)
                    diagnostics.checkpoint(f"after_{label}")
                    gc.collect()
                return self

            pb.Validate.interrogate = interrogate_each_step
            v.vl.write_reports = lambda *args, **kwargs: None
        v.other_validation(bucket_name, source_path, compare_path, reports_path)
        diagnostics.checkpoint("after_other_validation")
    finally:
        diagnostics.stop()


if __name__ == "__main__":
    print(f"Prototype called with parameters: {sys.argv}", flush=True)
    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--compare_path", "The filepath of the comparison dataset"),
        ("--reports_path", "The filepath to output reports"),
    )
    main(args.bucket_name, args.source_path, args.compare_path, args.reports_path)
    print("Prototype complete", flush=True)
