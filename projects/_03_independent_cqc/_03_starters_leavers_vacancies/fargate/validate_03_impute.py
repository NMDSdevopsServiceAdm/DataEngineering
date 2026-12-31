import sys

import pointblank as pb
import polars as pl

from polars_utils import utils
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.impute_utils import (
    MAX_VACANCY_ESTIMATE,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)

COMPARE_COLS_TO_IMPORT = [
    IndCqcColumns.location_id,
]

ROLLING_AVG_COLUMNS = [
    SLVCols.ascwds_starter_rate_rolling_avg,
    SLVCols.ascwds_turnover_rate_rolling_avg,
    SLVCols.ascwds_vacancy_rate_rolling_avg,
]

# (submitted rate, imputed rate)
IMPUTED_RATE_COLUMN_PAIRS = [
    (SLVCols.ascwds_starter_rate, SLVCols.ascwds_starter_rate_imputed),
    (SLVCols.ascwds_turnover_rate, SLVCols.ascwds_turnover_rate_imputed),
    (SLVCols.ascwds_vacancy_rate, SLVCols.ascwds_vacancy_rate_imputed),
]


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    """Validates a dataset according to a set of provided rules and produces a
        summary report as well as failure outputs.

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
    )

    for rolling_avg in ROLLING_AVG_COLUMNS:
        validation = validation.col_vals_not_null(
            rolling_avg, brief=f"{rolling_avg} is populated on every row"
        )
        if rolling_avg == SLVCols.ascwds_vacancy_rate_rolling_avg:
            validation = validation.col_vals_between(
                rolling_avg, 0, 1, brief=f"{rolling_avg} is between 0 and 1"
            )
        else:
            validation = validation.col_vals_ge(
                rolling_avg,
                0,
                brief=f"{rolling_avg} is greater than or equal to 0",
            )

    for rate, imputed_rate in IMPUTED_RATE_COLUMN_PAIRS:
        validation = validation.col_vals_ge(
            imputed_rate,
            0,
            na_pass=True,
            brief=f"{imputed_rate} is null or greater than or equal to 0",
        ).col_vals_expr(
            expr=pl.col(rate).is_null() | pl.col(imputed_rate).eq_missing(pl.col(rate)),
            brief=f"{imputed_rate} equals {rate} where {rate} is populated",
        )
        if rate == SLVCols.ascwds_vacancy_rate:
            validation = validation.col_vals_expr(
                expr=pl.col(rate).is_not_null()
                | pl.col(imputed_rate).is_null()
                | (pl.col(imputed_rate) <= MAX_VACANCY_ESTIMATE),
                brief=f"{imputed_rate} is null or no more than {MAX_VACANCY_ESTIMATE} where {rate} is null",
            )

    validation = validation.interrogate()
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
