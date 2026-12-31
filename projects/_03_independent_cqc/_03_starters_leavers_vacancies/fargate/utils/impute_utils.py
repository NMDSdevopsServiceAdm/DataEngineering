import polars as pl

from projects._03_independent_cqc.utils.imputation.imputation import model_imputation
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import (
    SLVImputeTempColumns as TempCols,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.ascwds_labelled_vocab import PublishedJobRoleLabels as Roles
from utils.column_values.categorical_column_values import JobGroupLabels as Groups

TOTAL_COLUMNS = [
    TempCols.starter_total,
    TempCols.starter_employees_total,
    TempCols.turnover_total,
    TempCols.turnover_employees_total,
    TempCols.vacancy_total,
    TempCols.vacancy_employees_total,
]


def create_job_role_group_lookup(label_dtype: pl.DataType) -> pl.LazyFrame:
    """
    Creates a lookup from each published job role label to its job role group.

    The label takes the dataset's dtype (e.g. Categorical), as joins need matching keys.

    Args:
        label_dtype (pl.DataType): the dtype of the dataset's published job role label

    Returns:
        pl.LazyFrame: one row per published job role label, with its temporary job
            role group
    """
    job_role_groups = {
        Roles.senior_care_worker: Groups.direct_care,
        Roles.care_worker: Groups.direct_care,
        Roles.community_support_and_outreach: Groups.direct_care,
        Roles.support_worker: Groups.direct_care,
        Roles.other_direct_care: Groups.direct_care,
        Roles.senior_management: Groups.managers,
        Roles.registered_manager: Groups.managers,
        Roles.deputy_manager: Groups.managers,
        Roles.other_managers: Groups.managers,
        Roles.social_worker: Groups.regulated_professions,
        Roles.occupational_therapist: Groups.regulated_professions,
        Roles.registered_nurse: Groups.regulated_professions,
        Roles.allied_health_professional: Groups.regulated_professions,
        Roles.other_regulated_professions: Groups.regulated_professions,
        Roles.other: Groups.other,
    }
    return pl.LazyFrame(
        {
            IndCQC.published_job_role_label: pl.Series(
                list(job_role_groups), dtype=label_dtype
            ),
            TempCols.job_role_group: list(job_role_groups.values()),
        }
    )


def total_rolling_avg_inputs(
    lf: pl.LazyFrame, group_columns: list[str]
) -> pl.LazyFrame:
    """
    Totals each measure's rate numerator and employees per group and import date.

    Only rows where a measure's `_for_rolling_avg` rate is populated count towards it,
    so each measure has its own employees total. Vacancy's numerator is the vacancies
    themselves. Totals are Float64 to limit accumulated error. Groups are built from
    every row, so each row's group and date is present in the result.

    Args:
        lf (pl.LazyFrame): dataset containing the rates for the rolling average
        group_columns (list[str]): the columns to group by, excluding import date

    Returns:
        pl.LazyFrame: one row per group and import date with the `TOTAL_COLUMNS`
    """
    employees = pl.col(EmpStatus.estimated_employees).cast(pl.Float64)
    starter_rows = pl.col(SLVCols.ascwds_starter_rate_for_rolling_avg).is_not_null()
    turnover_rows = pl.col(SLVCols.ascwds_turnover_rate_for_rolling_avg).is_not_null()
    vacancy_rows = pl.col(SLVCols.ascwds_vacancy_rate_for_rolling_avg).is_not_null()

    # polars_streaming: group_by-agg pre-aggregation lets the big data stream; the
    # result is small, so the later sort, rolling and joins are cheap
    return lf.group_by(group_columns + [IndCQC.cqc_location_import_date]).agg(
        (
            pl.col(SLVCols.ascwds_starter_rate_for_rolling_avg).cast(pl.Float64)
            * employees
        )
        .filter(starter_rows)
        .sum()
        .alias(TempCols.starter_total),
        employees.filter(starter_rows).sum().alias(TempCols.starter_employees_total),
        (
            pl.col(SLVCols.ascwds_turnover_rate_for_rolling_avg).cast(pl.Float64)
            * employees
        )
        .filter(turnover_rows)
        .sum()
        .alias(TempCols.turnover_total),
        employees.filter(turnover_rows).sum().alias(TempCols.turnover_employees_total),
        pl.col(SLVCols.ascwds_vacancies_clean)
        .cast(pl.Float64)
        .filter(vacancy_rows)
        .sum()
        .alias(TempCols.vacancy_total),
        employees.filter(vacancy_rows).sum().alias(TempCols.vacancy_employees_total),
    )


def calculate_rolling_group_rates(
    totals_lf: pl.LazyFrame, group_columns: list[str]
) -> pl.LazyFrame:
    """
    Calculates pooled 12 month rolling rates per group and import date.

    Totals are summed to the group, then over the current import date and the 11
    months before it. A rate is null when its employees total is below 1. Rates are
    clipped to remove Float64 rounding error, then stored as Float32.

    Args:
        totals_lf (pl.LazyFrame): totals per group and import date, which may be finer
            than `group_columns`
        group_columns (list[str]): the columns to group by, excluding import date

    Returns:
        pl.LazyFrame: one row per group and import date with the 3 rolling average
            columns
    """
    import_date = IndCQC.cqc_location_import_date

    rolled_lf = (
        totals_lf.group_by(group_columns + [import_date])
        .agg(pl.col(TOTAL_COLUMNS).sum())
        .sort(group_columns + [import_date])
        .rolling(index_column=import_date, group_by=group_columns, period="12mo")
        .agg(pl.col(TOTAL_COLUMNS).sum())
    )

    return rolled_lf.select(
        *group_columns,
        import_date,
        pl.when(pl.col(TempCols.starter_employees_total) >= 1)
        .then(pl.col(TempCols.starter_total) / pl.col(TempCols.starter_employees_total))
        .clip(lower_bound=0)
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_starter_rate_rolling_avg),
        pl.when(pl.col(TempCols.turnover_employees_total) >= 1)
        .then(
            pl.col(TempCols.turnover_total) / pl.col(TempCols.turnover_employees_total)
        )
        .clip(lower_bound=0)
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_turnover_rate_rolling_avg),
        pl.when(pl.col(TempCols.vacancy_employees_total) >= 1)
        .then(
            pl.col(TempCols.vacancy_total)
            / (
                pl.col(TempCols.vacancy_employees_total)
                + pl.col(TempCols.vacancy_total)
            )
        )
        .clip(0, 1)
        .cast(pl.Float32)
        .alias(SLVCols.ascwds_vacancy_rate_rolling_avg),
    )


def add_rolling_avg_rates(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds pooled 12 month rolling starter, turnover and vacancy rates.

    Rates are pooled across workplaces (a ratio of sums, not a mean of rates), using
    only rows where the measure's `_for_rolling_avg` rate is populated. Rows left out
    of an average still receive their group's. Each row takes, per measure, the rate
    of the first of these groups that has one:
        1. job role, primary service type and region
        2. job role and primary service type
        3. job role
        4. job role group and primary service type
        5. job role group
    Levels 4 and 5 cover months before a job role existed.

    The full data is totalled once, at level 1; coarser levels are summed from that
    small table. Each level is joined back and coalesced straight away, so only 3
    temporary columns are held at a time.

    Args:
        lf (pl.LazyFrame): dataset containing the rates for the rolling average,
            estimated employees and cleaned vacancies

    Returns:
        pl.LazyFrame: dataset with the 3 rolling average rate columns added
    """
    import_date = IndCQC.cqc_location_import_date
    label = IndCQC.published_job_role_label
    service = IndCQC.primary_service_type
    region = IndCQC.current_region
    group = TempCols.job_role_group
    rolling_columns = [
        SLVCols.ascwds_starter_rate_rolling_avg,
        SLVCols.ascwds_turnover_rate_rolling_avg,
        SLVCols.ascwds_vacancy_rate_rolling_avg,
    ]
    level_columns = [col + TempCols.level_suffix for col in rolling_columns]
    levels = [
        [label, service, region],
        [label, service],
        [label],
        [group, service],
        [group],
    ]

    job_role_group_lf = create_job_role_group_lookup(lf.collect_schema()[label])
    totals_lf = total_rolling_avg_inputs(lf, [label, service, region]).join(
        job_role_group_lf, on=label, how="left"
    )

    lf = lf.with_columns(
        pl.lit(None, dtype=pl.Float32).alias(col) for col in rolling_columns
    )
    for group_columns in levels:
        level_rates_lf = calculate_rolling_group_rates(totals_lf, group_columns)
        join_columns = group_columns
        if group in group_columns:
            # expands each group to its job roles, so the big data needs no group column
            level_rates_lf = level_rates_lf.join(
                job_role_group_lf, on=group, how="left"
            ).drop(group)
            join_columns = [label if col == group else col for col in group_columns]
        level_rates_lf = level_rates_lf.rename(
            dict(zip(rolling_columns, level_columns))
        )

        lf = lf.join(level_rates_lf, on=join_columns + [import_date], how="left")
        lf = lf.with_columns(
            pl.coalesce(col, level_col).alias(col)
            for col, level_col in zip(rolling_columns, level_columns)
        ).drop(level_columns)

    return lf


def add_imputed_rates(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds short-term imputed starter, turnover and vacancy rates.

    Each rate is filled per location, establishment and job role from the workplace's
    own known rates (`_for_rolling_avg` populated), moved by the change in the
    measure's rolling average (R):
        - between two known rates no more than 5 years apart: the last known rate
          plus the change in R since then, plus the remaining difference to the next
          known rate spread in proportion to time elapsed
        - up to 2 years after the last or before the first known rate: that known
          rate plus the change in R
        - otherwise null

    A submitted rate is kept as it is. Estimates are floored at 0, and vacancy
    estimates are capped at 0.9 as they are unbounded as the rate nears 1. R is not
    used as a fallback, so the columns hold only the workplace's own history.

    Measures are filled one at a time, so only one measure's temporary columns exist
    at once. The window functions fall back to the in-memory engine.

    Args:
        lf (pl.LazyFrame): dataset containing each measure's submitted rate,
            `_for_rolling_avg` rate and `_rolling_avg` rate

    Returns:
        pl.LazyFrame: dataset with the 3 imputed rate columns added
    """
    max_vacancy_estimate = 0.9
    # (submitted rate, known rate, rolling average, imputed rate, max estimate)
    measures = [
        (
            SLVCols.ascwds_starter_rate,
            SLVCols.ascwds_starter_rate_for_rolling_avg,
            SLVCols.ascwds_starter_rate_rolling_avg,
            SLVCols.ascwds_starter_rate_imputed,
            None,
        ),
        (
            SLVCols.ascwds_turnover_rate,
            SLVCols.ascwds_turnover_rate_for_rolling_avg,
            SLVCols.ascwds_turnover_rate_rolling_avg,
            SLVCols.ascwds_turnover_rate_imputed,
            None,
        ),
        (
            SLVCols.ascwds_vacancy_rate,
            SLVCols.ascwds_vacancy_rate_for_rolling_avg,
            SLVCols.ascwds_vacancy_rate_rolling_avg,
            SLVCols.ascwds_vacancy_rate_imputed,
            max_vacancy_estimate,
        ),
    ]
    workplace_job_role = [
        IndCQC.location_id,
        IndCQC.establishment_id,
        IndCQC.published_job_role_label,
    ]

    for rate, known_rate, rolling_avg, imputed_rate, max_estimate in measures:
        lf = model_imputation(
            lf,
            known_rate,
            rolling_avg,
            TempCols.imputed_estimate,
            care_home=None,
            extrapolation_method="nominal",
            group_columns=workplace_job_role,
            max_extrapolation_period="2y",
            max_interpolation_period="5y",
        )
        lf = lf.with_columns(
            pl.coalesce(
                rate,
                pl.col(TempCols.imputed_estimate).clip(0, max_estimate),
            )
            .cast(pl.Float32)
            .alias(imputed_rate)
        ).drop(TempCols.imputed_estimate)

    return lf
