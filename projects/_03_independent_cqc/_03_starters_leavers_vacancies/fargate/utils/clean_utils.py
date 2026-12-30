import polars as pl

from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)

MIN_WORKPLACE_EMPLOYEES = 10
MIN_ROLE_EMPLOYEES = 1

# (rate, rate copy used for the rolling average)
RATE_COLUMN_PAIRS = [
    (SLVCols.ascwds_starter_rate, SLVCols.ascwds_starter_rate_for_rolling_avg),
    (SLVCols.ascwds_turnover_rate, SLVCols.ascwds_turnover_rate_for_rolling_avg),
    (SLVCols.ascwds_vacancy_rate, SLVCols.ascwds_vacancy_rate_for_rolling_avg),
]


def add_rate_columns_for_rolling_avg(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds a copy of each rate, null where the employees base is too small.

    A copy is null unless the workplace total (summed across job roles) is at
    least MIN_WORKPLACE_EMPLOYEES and the row is at least MIN_ROLE_EMPLOYEES, or
    when the row's employees is null. Existing columns are unchanged. The
    check is held in a temporary column so the workplace window sum (`.over()`)
    runs once, not once per rate; it falls back to the in-memory engine but
    avoids the memory cost of a join.

    Args:
        lf (pl.LazyFrame): dataset containing estimated employees and the rates

    Returns:
        pl.LazyFrame: dataset with the rate columns for the rolling average added
    """
    employees = pl.col(EmpStatus.estimated_employees)
    workplace_employees = employees.sum().over(
        IndCQC.location_id, IndCQC.establishment_id, IndCQC.cqc_location_import_date
    )

    lf = lf.with_columns(
        (
            (workplace_employees >= MIN_WORKPLACE_EMPLOYEES)
            & (employees >= MIN_ROLE_EMPLOYEES)
        ).alias(SLVCols.meets_minimum_employees)
    )
    return lf.with_columns(
        pl.when(pl.col(SLVCols.meets_minimum_employees))
        .then(pl.col(rate))
        .otherwise(None)
        .alias(rate_copy)
        for rate, rate_copy in RATE_COLUMN_PAIRS
    ).drop(SLVCols.meets_minimum_employees)


def create_slv_rate_columns(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds turnover, starter, and vacancy rate columns.

    Rates are fractions (not percentages) of estimated employees, which can be
    fractional. Turnover and starter rate have no upper bound, as leavers/starters
    can exceed employees for a small team; vacancy rate is bounded to [0, 1].

    All rates are null when estimated employees is null. Turnover and starter rate
    are also null when employees is 0 (undefined). Vacancy rate is still computed
    for vacancies with 0 employees (100% vacant), and is null only when both are 0.

    Args:
        lf (pl.LazyFrame): dataset containing estimated employees and cleaned
            starters, leavers and vacancies

    Returns:
        pl.LazyFrame: dataset with turnover_rate, starter_rate and vacancy_rate added
    """
    employees_plus_vacancies = pl.col(EmpStatus.estimated_employees) + pl.col(
        SLVCols.ascwds_vacancies_clean
    )

    return lf.with_columns(
        pl.when(pl.col(EmpStatus.estimated_employees) == 0)
        .then(None)
        .otherwise(
            pl.col(SLVCols.ascwds_leavers_clean) / pl.col(EmpStatus.estimated_employees)
        )
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_turnover_rate),
        pl.when(pl.col(EmpStatus.estimated_employees) == 0)
        .then(None)
        .otherwise(
            pl.col(SLVCols.ascwds_starters_clean)
            / pl.col(EmpStatus.estimated_employees)
        )
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_starter_rate),
        pl.when(employees_plus_vacancies == 0)
        .then(None)
        .otherwise(pl.col(SLVCols.ascwds_vacancies_clean) / employees_plus_vacancies)
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_vacancy_rate),
    )
