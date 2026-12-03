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
    Nulls an org's _clean counts where its employment status mix is implausible,
    and updates ascwds_emp_stat_filtering_rule where still 'populated'.

    Only orgs with 100 or more staff are checked. An org is nulled where its
    share of all staff is 45% or more temporary, 33% or more bank or pool, 20% or
    more agency or 22% or more other, or 8% or less permanent.

    Shares use raw counts, not _clean: dedup nulls every row of a workplace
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
    maximum_org_shares = {
        EmpStatus.temporary_count: 0.45,
        EmpStatus.bank_or_pool_count: 0.33,
        EmpStatus.agency_count: 0.20,
        EmpStatus.other_count: 0.22,
    }
    minimum_org_permanent_share = 0.08

    org_share_kwargs = dict(
        partition_by_columns=[
            IndCQC.organisation_id,
            IndCQC.ascwds_workplace_import_date,
        ],
        total_columns=RAW_COUNT_COLUMNS,
        columns_to_null=CLEAN_COUNT_COLUMNS,
        minimum_group_total=100,
    )
    for count_column, maximum_share in maximum_org_shares.items():
        lf = cleaningUtils.null_columns_where_group_share_out_of_range(
            lf,
            share_columns=[count_column],
            threshold=maximum_share,
            null_when="above",
            **org_share_kwargs,
        )
    lf = cleaningUtils.null_columns_where_group_share_out_of_range(
        lf,
        share_columns=[EmpStatus.permanent_count],
        threshold=minimum_org_permanent_share,
        null_when="below",
        **org_share_kwargs,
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
    Nulls a location's _clean counts where permanent+temporary is 1% or less
    of its staff, and updates ascwds_emp_stat_filtering_rule where still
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
    lf = cleaningUtils.null_columns_where_group_share_out_of_range(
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
        threshold=LOCATION_PERMANENT_TEMPORARY_RATIO_THRESHOLD,
        null_when="below",
    )
    return filtering_utils.update_filtering_rule(
        lf,
        EmpStatus.filtering_rule,
        EmpStatus.permanent_count_clean,
        EmploymentStatusFilteringRule.populated,
        EmploymentStatusFilteringRule.location_level_low_permanent_temporary_ratio,
        categorical_type=CatColType.EmploymentStatusFilteringRuleCatType,
    )
