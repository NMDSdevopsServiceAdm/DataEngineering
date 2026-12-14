import polars as pl

import projects._03_independent_cqc.utils.cleaning_utils as cleaningUtils
from polars_utils import filtering_utils
from polars_utils.column_types import CategoricalColumnTypes as CatColType
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_values.categorical_column_values import EmploymentStatusFilteringRule

LOCATION_PERMANENT_TEMPORARY_RATIO_THRESHOLD = 0.01
ORG_PERMANENT_TEMPORARY_RATIO_THRESHOLD = 0.05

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


def null_counts_for_low_org_ratio(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls an org's _clean counts where permanent+temporary is 5% or less of its
    staff, and updates ascwds_emp_stat_filtering_rule where still 'populated'.

    The ratio uses raw counts, not _clean: dedup nulls every row of a workplace
    whose counts are unchanged, so a small stable location would drop out of the
    org total. (location_id, published_job_role_label,
    ascwds_workplace_import_date) is a unique key, so raw counts can't
    double-count.

    Args:
        lf (pl.LazyFrame): dataset with the raw and _clean counts and
            ascwds_emp_stat_filtering_rule.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged orgs.
    """
    lf = cleaningUtils.null_columns_where_group_share_too_low(
        lf,
        partition_by_columns=[
            IndCQC.organisation_id,
            IndCQC.ascwds_workplace_import_date,
        ],
        total_columns=RAW_COUNT_COLUMNS,
        share_columns=[EmpStatus.permanent_count, EmpStatus.temporary_count],
        columns_to_null=CLEAN_COUNT_COLUMNS,
        maximum_share=ORG_PERMANENT_TEMPORARY_RATIO_THRESHOLD,
    )
    return filtering_utils.update_filtering_rule(
        lf,
        EmpStatus.filtering_rule,
        EmpStatus.permanent_count_clean,
        EmploymentStatusFilteringRule.populated,
        EmploymentStatusFilteringRule.org_level_low_permanent_temporary_ratio,
        categorical_type=CatColType.EmploymentStatusFilteringRuleCatType,
    )


def null_counts_for_low_location_ratio(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Nulls a location's _clean counts where permanent+temporary is 1% or less of
    its staff, and updates ascwds_emp_stat_filtering_rule where still
    'populated', so an org-level reason stands if both rules fail.

    The ratio uses the _clean counts, so rows already nulled by the org rule
    drop out of the group.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts and
            ascwds_emp_stat_filtering_rule.

    Returns:
        pl.LazyFrame: lf with the _clean counts nulled and the rule updated for
            flagged locations.
    """
    lf = cleaningUtils.null_columns_where_group_share_too_low(
        lf,
        partition_by_columns=[
            IndCQC.location_id,
            IndCQC.ascwds_workplace_import_date,
        ],
        total_columns=CLEAN_COUNT_COLUMNS,
        share_columns=[
            EmpStatus.permanent_count_clean,
            EmpStatus.temporary_count_clean,
        ],
        columns_to_null=CLEAN_COUNT_COLUMNS,
        maximum_share=LOCATION_PERMANENT_TEMPORARY_RATIO_THRESHOLD,
    )
    return filtering_utils.update_filtering_rule(
        lf,
        EmpStatus.filtering_rule,
        EmpStatus.permanent_count_clean,
        EmploymentStatusFilteringRule.populated,
        EmploymentStatusFilteringRule.location_level_low_permanent_temporary_ratio,
        categorical_type=CatColType.EmploymentStatusFilteringRuleCatType,
    )


def add_workplace_median_employee_share(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds each workplace's monthly employees share, reported-month count, median
    share and the gap between the two.

    Employees share is (permanent + temporary) / all five _clean counts, summed
    across job roles per workplace-month, so the median takes one value per
    month however many roles it has. Months with null _clean counts aren't
    reported: they're left out of the count and median and get null in all four
    new columns. Nothing is nulled and the filtering rule is unchanged.

    The shares are built on a small frame with one row per reported
    workplace-month and left-joined back, rather than windowed over the wide
    role-level frame.

    Args:
        lf (pl.LazyFrame): dataset with the _clean counts, one row per
            workplace-month and job role.

    Returns:
        pl.LazyFrame: lf with ascwds_emp_stat_employees_pct (Float32),
            _reported_months (UInt32), _median (Float32) and _minus_median
            (Float32, negative below the median) added.
    """
    workplace_month_keys = [IndCQC.location_id, IndCQC.ascwds_workplace_import_date]
    permanent_and_temporary = pl.col(EmpStatus.permanent_count_clean) + pl.col(
        EmpStatus.temporary_count_clean
    )

    employees_pct_lf = (
        lf.filter(pl.col(EmpStatus.permanent_count_clean).is_not_null())
        .group_by(workplace_month_keys)
        .agg(
            permanent_and_temporary.sum().alias("employees"),
            pl.sum_horizontal(CLEAN_COUNT_COLUMNS).sum().alias("total"),
        )
        .select(
            *workplace_month_keys,
            (
                pl.col("employees").cast(pl.Float32) / pl.col("total").cast(pl.Float32)
            ).alias(EmpStatus.employees_pct),
        )
        .with_columns(
            pl.col(EmpStatus.employees_pct)
            .count()
            .over(IndCQC.location_id)
            .alias(EmpStatus.employees_pct_reported_months),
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

    return lf.join(employees_pct_lf, on=workplace_month_keys, how="left")
