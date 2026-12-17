import polars as pl

from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerCareHomeCleanColumns as CTCHClean,
)
from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerCareHomeColumns as CTCH,
)


def agency_and_non_agency_values_differ_filter() -> pl.Expr:
    """
    Filter expression for care home rows where agency and non-agency staff counts differ.

    Rows where all three job-role pairs match exactly are excluded elsewhere, as the
    likelihood of these numbers exactly matching is low and suggests poor data quality.
    Shared between the clean job (to filter rows) and the validate job (to compute the
    expected post-clean row count), so the two can't drift apart.

    Returns:
        pl.Expr: A boolean expression, True for rows to keep.
    """
    return (
        (pl.col(CTCH.nurses_employed) != pl.col(CTCH.agency_nurses_employed))
        | (
            pl.col(CTCH.care_workers_employed)
            != pl.col(CTCH.agency_care_workers_employed)
        )
        | (
            pl.col(CTCH.non_care_workers_employed)
            != pl.col(CTCH.agency_non_care_workers_employed)
        )
    )


def add_total_employed_columns(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Add columns totalling agency staff, non-agency staff, and combined staff employed.

    Args:
        lf (pl.LazyFrame): A LazyFrame with capacity tracker care home data.

    Returns:
        pl.LazyFrame: The input LazyFrame with three additional total columns.
    """
    lf = lf.with_columns(
        (
            pl.col(CTCH.nurses_employed)
            + pl.col(CTCH.care_workers_employed)
            + pl.col(CTCH.non_care_workers_employed)
        ).alias(CTCHClean.non_agency_total_employed),
        (
            pl.col(CTCH.agency_nurses_employed)
            + pl.col(CTCH.agency_care_workers_employed)
            + pl.col(CTCH.agency_non_care_workers_employed)
        ).alias(CTCHClean.agency_total_employed),
    )
    lf = lf.with_columns(
        (
            pl.col(CTCHClean.agency_total_employed)
            + pl.col(CTCHClean.non_agency_total_employed)
        ).alias(CTCHClean.ct_care_home_total_employed)
    )
    return lf
