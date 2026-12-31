from typing import List, Optional

import polars as pl

from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCqc
from utils.column_names.ind_cqc_pipeline_columns import InterpolationColumns

TEMP = InterpolationColumns()  # Temporary column names used during interpolation


def model_interpolation(
    lf: pl.LazyFrame,
    column_with_null_values: str,
    method: str,
    new_column_name: Optional[str] = IndCqc.interpolation_model,
    max_days_between_submissions: Optional[int] = None,
    group_columns: Optional[List[str]] = None,
    max_interpolation_period: Optional[str] = None,
) -> pl.LazyFrame:
    """
    Perform interpolation on a column with null values and adds as a new column
    called 'interpolation_model'.

    This function can produce two styles of interpolation:
        - straight line interpolation
        - trend line interpolation (as part of imputation model), where it uses
            the extrapolation_forwards values as a trend line to guide
            interpolated predictions.

    Args:
        lf (pl.LazyFrame): The input LazyFrame containing the data.
        column_with_null_values (str): The name of the column that contains null
            values to be interpolated.
        method (str): The choice of method. Must be either 'straight' or 'trend'
        new_column_name (Optional[str]): The name of the new column. Default is
            'interpolation_model'
        max_days_between_submissions (Optional[int]): Maximum allowed days between
            submissions to apply interpolation. If None, interpolation is
            applied to all rows.
        group_columns (Optional[List[str]]): Columns to partition the
            per-group calculations by. Defaults to `[location_id]` alone
            when None. A caller should widen this when a location's own
            attributes can change over time (e.g. `care_home` status), so
            that periods with different attribute values don't get mixed
            into the same interpolation group.
        max_interpolation_period (Optional[str]): The widest gap between known
            values to interpolate across, as a Polars offset string (e.g. "5y"),
            inclusive. Wider gaps are null. Defaults to None (no limit).

    Returns:
        pl.LazyFrame: The LazyFrame with the interpolated values in the
            'interpolation_model' column.

    Raises:
        ValueError: If chosen method does not match 'straight' or 'trend'.
    """
    group_columns = group_columns or [IndCqc.location_id]

    lf = calculate_proportion_of_days_between_submissions(
        lf, column_with_null_values, group_columns, max_interpolation_period
    )

    if method == "trend":
        lf = calculate_residuals(
            lf,
            column_with_null_values,
            IndCqc.extrapolation_forwards,
            group_columns,
        )
        lf = calculate_interpolated_values(
            lf, IndCqc.extrapolation_forwards, new_column_name
        )

    elif method == "straight":
        lf = lf.with_columns(
            (
                pl.when(pl.col(column_with_null_values).is_not_null())
                .then(pl.col(column_with_null_values))
                .otherwise(None)
                .shift(1)
                .forward_fill()
                .over(group_columns, order_by=IndCqc.cqc_location_import_date)
            ).alias(IndCqc.previous_non_null_value)
        )

        lf = calculate_residuals(
            lf,
            column_with_null_values,
            IndCqc.previous_non_null_value,
            group_columns,
        )
        lf = calculate_interpolated_values(
            lf,
            IndCqc.previous_non_null_value,
            new_column_name,
            max_days_between_submissions,
        )
        lf = lf.drop(IndCqc.previous_non_null_value)

    else:
        raise ValueError("Error: method must be either 'straight' or 'trend'")

    lf = lf.drop(
        IndCqc.days_between_submissions,
        IndCqc.proportion_of_days_between_submissions,
        IndCqc.residual,
    )

    return lf


def calculate_residuals(
    lf: pl.LazyFrame,
    first_column: str,
    second_column: str,
    group_columns: Optional[List[str]] = None,
) -> pl.LazyFrame:
    """
    Calculate the residual between two non-null values (first_column minus
    second_column).

    This function computes the residual between two non-null values in the
    specified columns, then backward fills the residual into rows where
    either of the specified columns are null.


    Args:
        lf (pl.LazyFrame): The input LazyFrame containing the data.
        first_column (str): The name of the first column that contains values.
        second_column (str): The name of the second column that contains values.
        group_columns (Optional[List[str]]): Columns to partition the
            calculation by. Defaults to `[location_id]` alone when None.

    Returns:
        pl.LazyFrame: The LazyFrame with the calculated residuals in a new
            column.
    """
    group_columns = group_columns or [IndCqc.location_id]

    residual_expr = pl.when(
        pl.col(first_column).is_not_null() & pl.col(second_column).is_not_null()
    ).then(pl.col(first_column) - pl.col(second_column))

    lf = lf.with_columns(
        residual_expr.backward_fill()
        .over(group_columns, order_by=IndCqc.cqc_location_import_date)
        .alias(IndCqc.residual)
    )
    return lf


def calculate_proportion_of_days_between_submissions(
    lf: pl.LazyFrame,
    column_with_null_values: str,
    group_columns: Optional[List[str]] = None,
    max_interpolation_period: Optional[str] = None,
) -> pl.LazyFrame:
    """
    Calculates the proportion of days between consecutive non-null values
    based on cqc_location_import_date.

    Args:
        lf (pl.LazyFrame): The input LazyFrame containing the data.
        column_with_null_values (str): The name of the column that contains
            null values.
        group_columns (Optional[List[str]]): Columns to partition the
            calculation by. Defaults to `[location_id]` alone when None.
        max_interpolation_period (Optional[str]): The widest gap between non-null
            values to calculate for, as a Polars offset string (e.g. "5y"),
            inclusive. Rows in wider gaps are null. Defaults to None (no limit).

    Returns:
        pl.LazyFrame: The LazyFrame with the new columns
            (days_between_submissions and proportion_of_days_between_submissions)
            added.
    """
    group_columns = group_columns or [IndCqc.location_id]

    val_not_null_date = pl.when(pl.col(column_with_null_values).is_not_null()).then(
        pl.col(IndCqc.cqc_location_import_date)
    )

    lf = lf.with_columns(
        val_not_null_date.forward_fill()
        .over(group_columns, order_by=IndCqc.cqc_location_import_date)
        .alias(TEMP.previous_submission_date),
        val_not_null_date.backward_fill()
        .over(group_columns, order_by=IndCqc.cqc_location_import_date)
        .alias(TEMP.next_submission_date),
    )

    previous_submission_date = pl.col(TEMP.previous_submission_date)
    next_submission_date = pl.col(TEMP.next_submission_date)

    condition = pl.col(IndCqc.cqc_location_import_date).is_between(
        previous_submission_date, next_submission_date, "none"
    )
    if max_interpolation_period is not None:
        condition &= next_submission_date <= previous_submission_date.dt.offset_by(
            max_interpolation_period
        )
    days_between_values = (
        next_submission_date - previous_submission_date
    ).dt.total_days()

    return lf.with_columns(
        pl.when(condition)
        .then(days_between_values)
        .alias(IndCqc.days_between_submissions),
        pl.when(condition)
        .then(
            (
                pl.col(IndCqc.cqc_location_import_date) - previous_submission_date
            ).dt.total_days()
            / days_between_values
        )
        .alias(IndCqc.proportion_of_days_between_submissions),
    ).drop(TEMP.previous_submission_date, TEMP.next_submission_date)


def calculate_interpolated_values(
    lf: pl.LazyFrame,
    column_to_interpolate_from: str,
    new_column_name: str,
    max_days_between_submissions: Optional[int] = None,
) -> pl.LazyFrame:
    """
    Calculate interpolated values for a new column in a LazyFrame, optionally
    constrained by a max time between submissions.

    This function takes a LazyFrame and interpolates values from an existing
    column to create a new column. The interpolation is based on the residual
    and the proportion of time between submissions.

    Args:
        lf (pl.LazyFrame): The input LazyFrame containing the data.
        column_to_interpolate_from (str): The name of the column from which to
            interpolate values.
        new_column_name (str): The name of the new column to be created with
            interpolated values.
        max_days_between_submissions (Optional[int]): Maximum allowed days between
            submissions to apply interpolation. If None, interpolation is applied
            to all rows.

    Returns:
        pl.LazyFrame: A new LazyFrame with the interpolated values added as a
            new column.
    """
    if max_days_between_submissions is not None:
        condition_is_true = pl.col(IndCqc.days_between_submissions) <= pl.lit(
            max_days_between_submissions
        )
    else:
        condition_is_true = pl.lit(True)

    interpolated_value = (
        pl.col(column_to_interpolate_from)
        + (
            pl.col(IndCqc.residual)
            * pl.col(IndCqc.proportion_of_days_between_submissions)
        )
    ).cast(pl.Float32)

    lf = lf.with_columns(
        pl.when(condition_is_true).then(interpolated_value).alias(new_column_name)
    )
    return lf
