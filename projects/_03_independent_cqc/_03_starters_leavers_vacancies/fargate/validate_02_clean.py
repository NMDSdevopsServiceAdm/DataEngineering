import sys

import pointblank as pb
import polars as pl

from polars_utils import utils
from projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.clean_utils import (
    MIN_ROLE_EMPLOYEES,
    MIN_WORKPLACE_EMPLOYEES,
    RATE_COLUMN_PAIRS,
)
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.categorical_column_values import (
    LeaversFilteringRule,
    StartersFilteringRule,
    VacanciesFilteringRule,
)
from utils.column_values.categorical_columns_by_dataset import (
    SLVCleanCategoricalValues as CatValues,
)

SLV_METRICS = [
    (
        SLVCols.ascwds_starters,
        SLVCols.ascwds_starters_clean,
        SLVCols.ascwds_starters_filtering_rule,
        StartersFilteringRule,
    ),
    (
        SLVCols.ascwds_leavers,
        SLVCols.ascwds_leavers_clean,
        SLVCols.ascwds_leavers_filtering_rule,
        LeaversFilteringRule,
    ),
    (
        SLVCols.ascwds_vacancies,
        SLVCols.ascwds_vacancies_clean,
        SLVCols.ascwds_vacancies_filtering_rule,
        VacanciesFilteringRule,
    ),
]

COMPARE_COLS_TO_IMPORT = [
    IndCqcColumns.location_id,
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
        .col_vals_ge(
            EmpStatus.estimated_employees,
            0,
            na_pass=True,
            brief="estimated_employees is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_starters_clean,
            0,
            na_pass=True,
            brief="ascwds_starters_clean is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_leavers_clean,
            0,
            na_pass=True,
            brief="ascwds_leavers_clean is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_vacancies_clean,
            0,
            na_pass=True,
            brief="ascwds_vacancies_clean is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_turnover_rate,
            0,
            na_pass=True,
            brief="ascwds_turnover_rate is greater than or equal to 0",
        )
        .col_vals_ge(
            SLVCols.ascwds_starter_rate,
            0,
            na_pass=True,
            brief="ascwds_starter_rate is greater than or equal to 0",
        )
        .col_vals_between(
            SLVCols.ascwds_vacancy_rate,
            0,
            1,
            na_pass=True,
            brief="ascwds_vacancy_rate is between 0 and 1",
        )
        .col_vals_in_set(
            SLVCols.ascwds_starters_filtering_rule,
            CatValues.starters_filtering_rule_column_values.categorical_values,
            brief="ascwds_starters_filtering_rule is a known reason",
        )
        .col_vals_in_set(
            SLVCols.ascwds_leavers_filtering_rule,
            CatValues.leavers_filtering_rule_column_values.categorical_values,
            brief="ascwds_leavers_filtering_rule is a known reason",
        )
        .col_vals_in_set(
            SLVCols.ascwds_vacancies_filtering_rule,
            CatValues.vacancies_filtering_rule_column_values.categorical_values,
            brief="ascwds_vacancies_filtering_rule is a known reason",
        )
    )

    for raw, cleaned, rule, rule_class in SLV_METRICS:
        validation = validation.col_vals_expr(
            expr=pl.col(cleaned)
            .is_not_null()
            .eq(pl.col(rule).eq_missing(pl.lit(rule_class.populated))),
            brief=f"{cleaned} is populated exactly when {rule} is populated",
        ).col_vals_expr(
            expr=pl.col(cleaned).is_null() | pl.col(cleaned).eq_missing(pl.col(raw)),
            brief=f"{cleaned} equals {raw} where populated",
        )

    # Built independently of the clean job. Null employees means the minimum is
    # not met, so null is treated as False.
    workplace_employees = (
        pl.col(EmpStatus.estimated_employees)
        .sum()
        .over(
            IndCqcColumns.location_id,
            IndCqcColumns.establishment_id,
            IndCqcColumns.cqc_location_import_date,
        )
    )
    meets_minimum = (
        (workplace_employees >= MIN_WORKPLACE_EMPLOYEES)
        & (pl.col(EmpStatus.estimated_employees) >= MIN_ROLE_EMPLOYEES)
    ).fill_null(False)
    for rate, rate_copy in RATE_COLUMN_PAIRS:
        validation = (
            validation.col_vals_expr(
                expr=pl.col(rate_copy).is_null()
                | pl.col(rate_copy).eq_missing(pl.col(rate)),
                brief=f"{rate_copy} is null or equals {rate}",
            )
            .col_vals_expr(
                expr=meets_minimum | pl.col(rate_copy).is_null(),
                brief=f"{rate_copy} is null where a minimum employees is not met",
            )
            .col_vals_expr(
                expr=pl.col(rate_copy).is_not_null()
                | pl.col(rate).is_null()
                | ~meets_minimum,
                brief=f"{rate_copy} is populated where {rate} is and minimums are met",
            )
        )
        if rate == SLVCols.ascwds_vacancy_rate:
            validation = validation.col_vals_between(
                rate_copy, 0, 1, na_pass=True, brief=f"{rate_copy} is between 0 and 1"
            )
        else:
            validation = validation.col_vals_ge(
                rate_copy,
                0,
                na_pass=True,
                brief=f"{rate_copy} is greater than or equal to 0",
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
