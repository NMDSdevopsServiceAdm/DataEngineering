import operator
from functools import reduce

import polars as pl

import projects._03_independent_cqc.utils.cleaning_utils as cleaningUtils
from polars_utils import filtering_utils
from polars_utils.column_types import CategoricalColumnTypes as CatColType
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_values.categorical_column_values import (
    EmploymentStatusFilteringRule,
    Services,
)

DEDUP_TO_CLEAN_COUNT_COLUMNS: dict[str, str] = {
    EmpStatus.permanent_count_dedup: EmpStatus.permanent_count_clean,
    EmpStatus.temporary_count_dedup: EmpStatus.temporary_count_clean,
    EmpStatus.bank_or_pool_count_dedup: EmpStatus.bank_or_pool_count_clean,
    EmpStatus.agency_count_dedup: EmpStatus.agency_count_clean,
    EmpStatus.other_count_dedup: EmpStatus.other_count_clean,
}
RAW_COUNT_COLUMNS = [
    EmpStatus.permanent_count,
    EmpStatus.temporary_count,
    EmpStatus.bank_or_pool_count,
    EmpStatus.agency_count,
    EmpStatus.other_count,
]
CLEAN_COUNT_COLUMNS = list(DEDUP_TO_CLEAN_COUNT_COLUMNS.values())
RAW_COUNTS_TOTAL_EXPR = reduce(operator.add, map(pl.col, RAW_COUNT_COLUMNS))
ORG_MONTH_COLUMNS = [IndCQC.organisation_id, IndCQC.ascwds_workplace_import_date]
WORKPLACE_MONTH_COLUMNS = [IndCQC.location_id, IndCQC.ascwds_workplace_import_date]
MINIMUM_STAFF = 10  # per org-month and per workplace-month
MINIMUM_REPORTED_MONTHS = 4


def deduplicate_employment_status_counts(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls the 5 employment status count columns where a workplace's counts are stale.

    Staleness is judged at workplace level (location_id + import date), not per
    job role. Each role's counts are compared with its own prior row, and all
    roles' rows for a workplace/date are kept if any role changed (a true repeat
    = no role changed).

    Args:
        lf (pl.LazyFrame): dataset containing the merged employment status count
            columns.

    Returns:
        pl.LazyFrame: dataset with 5 "<count>_dedup" columns added.
    """
    return cleaningUtils.remove_repeated_values_over_time_as_group(
        lf,
        columns_to_clean=[
            EmpStatus.permanent_count,
            EmpStatus.temporary_count,
            EmpStatus.bank_or_pool_count,
            EmpStatus.agency_count,
            EmpStatus.other_count,
        ],
        partition_by_columns=[IndCQC.location_id, IndCQC.published_job_role_label],
        date_column=IndCQC.cqc_location_import_date,
        workplace_columns=[IndCQC.location_id, IndCQC.cqc_location_import_date],
    )


def create_clean_count_columns(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Renames the _dedup counts to _clean and starts ascwds_emp_stat_filtering_rule.

    The rule is 'populated' where the counts are present and 'missing_data'
    where they're null, meaning the workplace hasn't submitted new data (ASC-WDS
    repeats its last submission, which dedup nulls). The 5 counts are null
    together, so permanent_count_clean stands in for all of them.

    Args:
        lf (pl.LazyFrame): dataset with the 5 "<count>_dedup" columns.

    Returns:
        pl.LazyFrame: lf with the 5 counts renamed "<count>_clean" and
            ascwds_emp_stat_filtering_rule added.
    """
    lf = lf.rename(DEDUP_TO_CLEAN_COUNT_COLUMNS)
    return filtering_utils.add_filtering_rule_column(
        lf,
        EmpStatus.filtering_rule,
        EmpStatus.permanent_count_clean,
        EmploymentStatusFilteringRule.populated,
        EmploymentStatusFilteringRule.missing_data,
        categorical_type=CatColType.EmploymentStatusFilteringRuleCatType,
    )


def create_employment_status_pct_columns(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds a percentage-share column per employment status from the _clean counts.

    Percentages are null wherever the _clean counts are null, so no separate
    _clean variant is needed.

    Args:
        lf (pl.LazyFrame): dataset with the 5 "<count>_clean" columns.

    Returns:
        pl.LazyFrame: dataset with 5 "ascwds_emp_stat_<status>_pct" columns added.
    """
    return cleaningUtils.percentage_share_horizontal(
        lf,
        columns=[
            EmpStatus.permanent_count_clean,
            EmpStatus.temporary_count_clean,
            EmpStatus.bank_or_pool_count_clean,
            EmpStatus.agency_count_clean,
            EmpStatus.other_count_clean,
        ],
        output_columns=[
            EmpStatus.permanent_pct,
            EmpStatus.temporary_pct,
            EmpStatus.bank_or_pool_pct,
            EmpStatus.agency_pct,
            EmpStatus.other_pct,
        ],
    )


def null_emp_status_counts_and_update_rule(
    lf: pl.LazyFrame, flagged: pl.Expr, rule: str
) -> pl.LazyFrame:
    """
    Nulls the _clean counts where `flagged` and sets
    ascwds_emp_stat_filtering_rule to `rule` where still 'populated'.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts and
            ascwds_emp_stat_filtering_rule.
        flagged (pl.Expr): Boolean expression, true for rows to null.
        rule (str): EmploymentStatusFilteringRule value to record.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated.
    """
    lf = cleaningUtils.null_columns_where(lf, flagged, CLEAN_COUNT_COLUMNS)
    return filtering_utils.update_filtering_rule(
        lf,
        EmpStatus.filtering_rule,
        EmpStatus.permanent_count_clean,
        EmploymentStatusFilteringRule.populated,
        rule,
        categorical_type=CatColType.EmploymentStatusFilteringRuleCatType,
    )


def null_counts_for_low_coverage(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls the _clean counts of a workplace-month whose employment status records
    are under 30% of its estimated filled posts, and updates
    ascwds_emp_stat_filtering_rule where still 'populated'.

    Records are the five _clean counts and posts are estimate_filled_posts_by_job_role,
    each summed across all job roles per location and CQC import date, including
    roles with no records. Posts are not summed per ASC-WDS month, as one month
    can span several CQC import dates. Rows already 'missing_data' keep that rule.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts,
            estimate_filled_posts_by_job_role and ascwds_emp_stat_filtering_rule.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged workplace-months.
    """
    minimum_coverage = 0.30
    minimum_posts = 1

    return null_emp_status_counts_and_update_rule(
        lf,
        cleaningUtils.low_coverage_flag(
            pl.sum_horizontal(CLEAN_COUNT_COLUMNS),
            pl.col(IndCQC.estimate_filled_posts_by_job_role),
            [IndCQC.location_id, IndCQC.cqc_location_import_date],
            minimum_coverage,
            minimum_posts,
        ),
        EmploymentStatusFilteringRule.low_coverage,
    )


def null_counts_for_low_org_ratio(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls an org's _clean counts where its staff total is 10 or more and
    permanent+temporary is 5% or less of it, and updates
    ascwds_emp_stat_filtering_rule where still 'populated'.

    Uses raw counts, not _clean: dedup nulls unchanged workplaces, which would
    drop them from the org total. (location_id, published_job_role_label,
    ascwds_workplace_import_date) is a unique key, so raw counts can't
    double-count.

    Args:
        lf (pl.LazyFrame): dataset with the raw and _clean counts and
            ascwds_emp_stat_filtering_rule.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged orgs.
    """
    minimum_org_ratio = 0.05

    org_staff, org_ratio = cleaningUtils.group_total_and_ratio_exprs(
        pl.col(EmpStatus.permanent_count) + pl.col(EmpStatus.temporary_count),
        RAW_COUNTS_TOTAL_EXPR,
        ORG_MONTH_COLUMNS,
    )
    return null_emp_status_counts_and_update_rule(
        lf,
        (org_staff >= MINIMUM_STAFF) & (org_ratio <= minimum_org_ratio),
        EmploymentStatusFilteringRule.org_level_low_permanent_temporary_ratio,
    )


def null_counts_for_high_org_other_share(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls the _clean counts of an org's non-Shared-Lives workplaces where "other"
    is 50% or more of their staff and the org has 10 or more, and updates
    ascwds_emp_stat_filtering_rule where still 'populated'.

    "Other" is often used for staff who should be recorded as permanent or
    temporary (e.g. zero-hours workers), which makes the employee share far too
    low. Shared Lives services legitimately use many self-employed workers
    recorded as "other", so those workplaces are left out of the org total and
    never nulled. An org made up only of Shared Lives is never flagged, and a
    mixed org is judged on its other workplaces only. Workplaces with no
    services_offered are not treated as Shared Lives.

    Uses raw counts, not _clean: dedup nulls unchanged workplaces, which would
    drop them from the org total.

    Args:
        lf (pl.LazyFrame): dataset with the raw and _clean counts,
            services_offered and ascwds_emp_stat_filtering_rule.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged orgs.
    """
    other_share_cutoff = 0.5

    is_shared_lives = (
        pl.col(IndCQC.services_offered)
        .list.contains(Services.shared_lives)
        .fill_null(False)
    )
    org_staff, other_share = cleaningUtils.group_total_and_ratio_exprs(
        pl.when(~is_shared_lives).then(pl.col(EmpStatus.other_count)),
        pl.when(~is_shared_lives).then(RAW_COUNTS_TOTAL_EXPR),
        ORG_MONTH_COLUMNS,
    )
    return null_emp_status_counts_and_update_rule(
        lf,
        (org_staff >= MINIMUM_STAFF)
        & (other_share >= other_share_cutoff)
        & ~is_shared_lives,
        EmploymentStatusFilteringRule.org_level_high_other_share,
    )


def null_counts_for_workplaces_with_unstable_employee_share(
    lf: pl.LazyFrame, workplace_month_lf: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Nulls all _clean counts for workplaces with unstable employee share, and
    updates ascwds_emp_stat_filtering_rule where still 'populated'.

    A workplace is flagged with a minimum number of reported months, where a
    minimum share of them are well below the workplace's median employees
    share. Months count
    once per workplace, not per job role row. Flagged workplaces are found on the
    one-row-per-workplace-month frame and joined back.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts and
            ascwds_emp_stat_filtering_rule.
        workplace_month_lf (pl.LazyFrame): calculate_workplace_month_employee_share
            output for lf.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged workplaces.
    """
    minimum_low_month_share = 0.4
    maximum_gap = -0.4
    unstable = "is_unstable"
    low_month_share = "low_month_share"

    unstable_workplaces_lf = (
        workplace_month_lf.group_by(IndCQC.location_id)
        .agg(
            pl.col(EmpStatus.submission_count).first(),
            (pl.col(EmpStatus.employees_pct_minus_median).round(2) <= maximum_gap)
            .mean()
            .alias(low_month_share),
        )
        .filter(
            (pl.col(EmpStatus.submission_count) >= MINIMUM_REPORTED_MONTHS)
            & (pl.col(low_month_share) >= minimum_low_month_share)
        )
        .select(IndCQC.location_id, pl.lit(True).alias(unstable))
    )

    lf = lf.join(unstable_workplaces_lf, on=IndCQC.location_id, how="left")
    lf = null_emp_status_counts_and_update_rule(
        lf,
        pl.col(unstable),
        EmploymentStatusFilteringRule.workplace_level_unstable_employee_share,
    )
    return lf.drop(unstable)


def null_counts_for_low_employee_share_months(
    lf: pl.LazyFrame, workplace_month_lf: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Nulls the _clean counts of a workplace-month with 10 or more staff whose
    employees share is 50 or more percentage points below its workplace's
    median, and updates ascwds_emp_stat_filtering_rule where still 'populated'.

    Only workplaces with 4 or more reported months are considered. Staff and
    share are per workplace-month, not per job role row. Flagged months are
    found on the one-row-per-workplace-month frame and joined back.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts and
            ascwds_emp_stat_filtering_rule.
        workplace_month_lf (pl.LazyFrame): calculate_workplace_month_employee_share
            output for lf.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged workplace-months.
    """
    maximum_gap = -0.5
    outlier = "is_outlier"

    outlier_months_lf = workplace_month_lf.filter(
        (pl.col(EmpStatus.submission_count) >= MINIMUM_REPORTED_MONTHS)
        & (pl.col(EmpStatus.staff_total_clean) >= MINIMUM_STAFF)
        & (pl.col(EmpStatus.employees_pct_minus_median).round(2) <= maximum_gap)
    ).select(*WORKPLACE_MONTH_COLUMNS, pl.lit(True).alias(outlier))

    lf = lf.join(outlier_months_lf, on=WORKPLACE_MONTH_COLUMNS, how="left")
    lf = null_emp_status_counts_and_update_rule(
        lf,
        pl.col(outlier),
        EmploymentStatusFilteringRule.workplace_month_level_outlier_employee_share,
    )
    return lf.drop(outlier)


def calculate_workplace_month_employee_share(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Calculates each reported workplace-month's staff count, employees share, and
    its workplace's submission count, median share and the share minus that
    median.

    Staff is all five _clean counts and share is (permanent + temporary) / staff,
    summed across job roles, so the median takes one value per month. Months with
    null or all-zero _clean counts aren't reported and are left out.

    Aggregates to one row per workplace-month before the `.over()` calls, so
    they run on a small frame.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts, one row per
            workplace-month and job role.

    Returns:
        pl.LazyFrame: one row per reported workplace-month with
            ascwds_emp_stat_staff_total_clean, _employees_pct, _submission_count,
            _employees_pct_median and _employees_pct_minus_median (negative
            below the median).
    """
    employees = "employees"

    employees_pct_lf = (
        lf.filter(pl.col(EmpStatus.permanent_count_clean).is_not_null())
        .group_by(WORKPLACE_MONTH_COLUMNS)
        .agg(
            (
                pl.col(EmpStatus.permanent_count_clean)
                + pl.col(EmpStatus.temporary_count_clean)
            )
            .sum()
            .alias(employees),
            pl.sum_horizontal(CLEAN_COUNT_COLUMNS)
            .sum()
            .alias(EmpStatus.staff_total_clean),
        )
        .filter(pl.col(EmpStatus.staff_total_clean) > 0)
        .select(
            *WORKPLACE_MONTH_COLUMNS,
            EmpStatus.staff_total_clean,
            (
                pl.col(employees).cast(pl.Float32)
                / pl.col(EmpStatus.staff_total_clean).cast(pl.Float32)
            ).alias(EmpStatus.employees_pct),
        )
        .with_columns(
            pl.col(EmpStatus.employees_pct)
            .count()
            .over(IndCQC.location_id)
            .alias(EmpStatus.submission_count),
            pl.col(EmpStatus.employees_pct)
            .median()
            .over(IndCQC.location_id)
            .alias(EmpStatus.employees_pct_median),
        )
        .with_columns(
            (
                pl.col(EmpStatus.employees_pct) - pl.col(EmpStatus.employees_pct_median)
            ).alias(EmpStatus.employees_pct_minus_median)
        )
    )

    return employees_pct_lf
