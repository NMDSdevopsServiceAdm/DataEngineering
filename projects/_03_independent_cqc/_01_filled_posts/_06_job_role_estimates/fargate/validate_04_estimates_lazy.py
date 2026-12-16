"""THROWAWAY: runs validate_04_estimates.py with a lazy source under RunDiagnostics.

Delete after ticket 2570.

MODE=lazy: source scanned lazily, plain interrogate().
MODE=lazy_no_tbl: as lazy, with interrogate(collect_tbl_checked=False).
The comparison dataset is only used for its row count, so one column is read.
"""

import os
import sys

import pointblank as pb
import polars as pl
import validate_04_estimates as v

from polars_utils import utils
from polars_utils.run_diagnostics import RunDiagnostics

READ_PARQUET = utils.read_parquet
SCAN_PARQUET = utils.scan_parquet


def read_source_lazily_and_compare_height_only(
    source: str, selected_columns: list[str] | None = None, **kwargs
):
    """Returns a LazyFrame for the source and a one-column frame for the comparison."""
    if selected_columns is v.IND_CQC_IMPUTE_COLS_TO_IMPORT:
        return READ_PARQUET(source=source, selected_columns=selected_columns[:1])
    return SCAN_PARQUET(source=source, selected_columns=selected_columns)


def install_lazy_reads(mode: str) -> None:
    """Patches the validations to read lazily and interrogate as the mode says."""
    v.utils.read_parquet = read_source_lazily_and_compare_height_only
    if mode == "lazy_no_tbl":
        v.interrogate_stepwise = lambda validation: validation.interrogate(
            collect_tbl_checked=False
        )
    else:
        v.interrogate_stepwise = lambda validation: validation.interrogate()


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    mode = os.environ.get("MODE", "lazy")
    diagnostics = RunDiagnostics(
        f"validate_04_estimates_{mode}", bucket_name, sample_interval_seconds=0.5
    ).start()
    print(
        f"Run diagnostics: s3://{diagnostics.bucket}/{diagnostics.prefix}", flush=True
    )
    diagnostics.checkpoint(
        f"versions_polars_{pl.__version__}_pointblank_{pb.__version__}"
    )
    install_lazy_reads(mode)
    try:
        diagnostics.checkpoint("before_index_validation")
        v.index_validation(bucket_name, source_path, reports_path)
        diagnostics.checkpoint("after_index_validation")
        diagnostics.checkpoint("before_other_validation")
        v.other_validation(bucket_name, source_path, compare_path, reports_path)
        diagnostics.checkpoint("after_other_validation")
    finally:
        diagnostics.stop()


if __name__ == "__main__":
    print(f"Lazy validation called with parameters: {sys.argv}", flush=True)
    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--compare_path", "The filepath of the comparison dataset"),
        ("--reports_path", "The filepath to output reports"),
    )
    main(args.bucket_name, args.source_path, args.compare_path, args.reports_path)
    print("Lazy validation complete", flush=True)
