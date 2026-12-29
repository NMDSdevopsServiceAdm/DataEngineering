import polars as pl

from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)


def add_worker_employees(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Adds the raw permanent plus temporary worker record counts.

    The total is null where both counts are null (no worker records), not 0.

    Args:
        lf (pl.LazyFrame): LazyFrame with the raw permanent and temporary
            employment status count columns.

    Returns:
        pl.LazyFrame: Input LazyFrame with an `ascwds_worker_employees` column added.
    """
    counts = [EmpStatus.permanent_count, EmpStatus.temporary_count]
    return lf.with_columns(
        pl.when(pl.all_horizontal(pl.col(counts).is_null()))
        .then(pl.lit(None))
        .otherwise(pl.sum_horizontal(counts))
        .alias(SLVCols.ascwds_worker_employees)
    )
