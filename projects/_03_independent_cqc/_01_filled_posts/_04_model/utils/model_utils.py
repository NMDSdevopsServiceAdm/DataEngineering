from typing import Optional

import numpy as np
import polars as pl
from sklearn.linear_model import Lasso, LassoCV, LinearRegression
from sklearn.metrics import r2_score, root_mean_squared_error
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from projects._03_independent_cqc._01_filled_posts._04_model.utils.value_labels import (
    ModelTypes,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC


class ResidualLasso:
    """
    A rolling average plus a Lasso correction fitted to the gap between the target and it.

    The rolling average must be the last column of X; the other columns are the correction's
    features. Prediction is the rolling average plus the correction, in the target's own
    units (posts per bed for care homes, filled posts otherwise).

    The Lasso penalty is chosen by cross-validation. Folds are grouped by location so a
    location is never in both the fitting and validation rows.

    Args:
        n_alphas (int): number of penalties tried
        max_iter (int): maximum iterations per fit
        inner_folds (int): number of grouped cross-validation folds
    """

    def __init__(self, n_alphas: int, max_iter: int, inner_folds: int):
        self.n_alphas = n_alphas
        self.max_iter = max_iter
        self.inner_folds = inner_folds

    def fit(self, X: np.ndarray, y: np.ndarray, groups: np.ndarray) -> "ResidualLasso":
        """Fit the correction to y minus the rolling average. `groups` are location codes."""
        splits = list(GroupKFold(n_splits=self.inner_folds).split(X, y, groups))
        lasso = LassoCV(alphas=self.n_alphas, max_iter=self.max_iter, cv=splits)
        self.correction_ = Pipeline(
            [("scaler", StandardScaler()), (ModelTypes.lasso, lasso)]
        ).fit(X[:, :-1], y - X[:, -1])
        return self

    def predict(self, X: np.ndarray) -> np.ndarray:
        """Rolling average plus the fitted correction."""
        return X[:, -1] + self.correction_.predict(X[:, :-1])


def build_model(
    model_type: str, model_params: dict | None = None
) -> LinearRegression | Pipeline | ResidualLasso:
    """
    Returns a model based on model_type.

    Feature scaling is applied to lasso regression models using a scikit-learn Pipeline to
    ensure that all features contribute equally to the regularisation process.

    Args:
        model_type (str): The type of model to build. Supported types are "linear_regression", "lasso" and "residual_lasso".
        model_params (dict | None): Optional. A dictionary of parameters to pass to the model constructor.

    Returns:
        LinearRegression | Pipeline | ResidualLasso: The constructed model.

    Raises:
        ValueError: If an unsupported model_type is provided.
    """
    if model_params is None:
        model_params = {}

    if model_type == ModelTypes.linear_regression:
        return LinearRegression(**model_params)

    elif model_type == ModelTypes.lasso:
        return Pipeline(
            [("scaler", StandardScaler()), (ModelTypes.lasso, Lasso(**model_params))]
        )

    elif model_type == ModelTypes.residual_lasso:
        return ResidualLasso(**model_params)

    else:
        raise ValueError(f"Unknown model type: {model_type}")


def calculate_metrics(
    y_known: np.ndarray,
    y_predicted: np.ndarray,
    model_name: str,
    number_of_beds: Optional[np.ndarray] = None,
) -> dict:
    """
    Calculate R2, RMSE, and proportion within 10 and 25 metrics for model evaluation.

    Care home proportions are calculated based on the absolute difference between the
    predicted and known values multiplied by the number of beds, as the model produces
    a beds to filled posts ratio. For other models, the proportions are calculated based
    on the absolute difference between predicted and known values directly.

    Args:
        y_known (np.ndarray): Known target values.
        y_predicted (np.ndarray): Predicted target values from the model.
        model_name (str): The name of the model being trained.
        number_of_beds (Optional[np.ndarray]): Number of beds at each datapoint.

    Returns:
        dict: A dictionary containing metrics where the key is the metric name
        and the value is the computed value of that metric.
    """
    r2_metric = float(r2_score(y_known, y_predicted))
    rmse_metric = float(root_mean_squared_error(y_known, y_predicted))

    if model_name == IndCQC.care_home_model:
        abs_diff = np.absolute(
            (y_known * number_of_beds) - (y_predicted * number_of_beds)
        )
    else:
        abs_diff = np.absolute(y_known - y_predicted)
    rows_in_abs_diff = abs_diff.shape[0]
    proportion_within_ten_metric = float(
        np.count_nonzero(abs_diff <= 10) / rows_in_abs_diff
    )
    proportion_within_twenty_five_metric = float(
        np.count_nonzero(abs_diff <= 25) / rows_in_abs_diff
    )

    return {
        IndCQC.r2: r2_metric,
        IndCQC.rmse: rmse_metric,
        IndCQC.proportion_of_model_predictions_within_ten: proportion_within_ten_metric,
        IndCQC.proportion_of_model_predictions_within_twenty_five: proportion_within_twenty_five_metric,
    }


def add_predictions_into_df(
    df: pl.DataFrame,
    predictions: np.ndarray,
    model_version: str,
    run_number: int,
) -> pl.DataFrame:
    """
    Add model predictions and model identifier to a Polars DataFrame.

    Args:
        df (pl.DataFrame): Input Polars DataFrame.
        predictions (np.ndarray): Array of prediction values (must match df row count).
        model_version (str): Model version string.
        run_number (int): Model run number.

    Returns:
        pl.DataFrame: DataFrame containing predictions column and predictions run ID column.

    Raises:
        ValueError: If the length of predictions does not match the number of rows in df.
    """
    if len(predictions) != df.height:
        raise ValueError(
            f"Predictions length ({len(predictions)}) does not match DataFrame row count ({df.height})"
        )

    run_id_value = f"v{model_version}_r{run_number}"

    return df.with_columns(
        pl.Series(IndCQC.prediction, predictions, dtype=pl.Float32),
        pl.lit(run_id_value).alias(IndCQC.prediction_run_id),
    )
