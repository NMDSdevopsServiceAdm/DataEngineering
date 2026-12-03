import numpy as np
import polars as pl
import pytest

from projects._03_independent_cqc._01_filled_posts._04_model.utils import (
    cross_validation_utils as cv,
)
from projects._03_independent_cqc._01_filled_posts._04_model.utils import (
    metrics_utils,
    model_utils,
)
from projects._03_independent_cqc._01_filled_posts._04_model.utils.model_utils import (
    ResidualLasso,
)
from projects._03_independent_cqc._01_filled_posts._04_model.utils.value_labels import (
    ModelTypes,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import ModelRegistryKeys as MRKeys

FEATURES = [IndCQC.activity_count_capped, IndCQC.posts_rolling_average_model]
SPEC = {
    MRKeys.model_type: ModelTypes.residual_lasso,
    MRKeys.model_params: {"n_alphas": 5, "max_iter": 10_000, "inner_folds": 3},
    MRKeys.dependent: IndCQC.imputed_filled_post_model,
    MRKeys.features: FEATURES,
}
LOCATIONS = np.repeat([f"loc{i}" for i in range(6)], 10)


def train_df(effect_of_feature: float, offset: float) -> pl.DataFrame:
    """Target is the rolling average plus an offset plus the feature times an effect."""
    rng = np.random.default_rng(0)
    feature = rng.normal(size=LOCATIONS.size)
    rolling = rng.uniform(10, 50, size=LOCATIONS.size)
    return pl.DataFrame(
        {
            IndCQC.location_id: LOCATIONS,
            IndCQC.activity_count_capped: feature,
            IndCQC.posts_rolling_average_model: rolling,
            IndCQC.imputed_filled_post_model: rolling
            + offset
            + effect_of_feature * feature,
        }
    )


def fit(df: pl.DataFrame) -> ResidualLasso:
    return cv.fit_model(df, SPEC)


def predict(model: ResidualLasso, df: pl.DataFrame) -> np.ndarray:
    return model.predict(df.select(FEATURES).to_numpy())


class TestBuildModel:
    def test_builds_residual_lasso_with_params(self):
        model = model_utils.build_model(
            ModelTypes.residual_lasso, SPEC[MRKeys.model_params]
        )

        assert isinstance(model, ResidualLasso)
        assert model.inner_folds == 3


class TestResidualLasso:
    def test_predicts_the_rolling_average_when_target_equals_it(self):
        df = train_df(effect_of_feature=0.0, offset=0.0)

        returned = predict(fit(df), df)

        assert returned == pytest.approx(
            df[IndCQC.posts_rolling_average_model], abs=0.1
        )

    def test_adds_a_constant_gap_to_the_rolling_average(self):
        df = train_df(effect_of_feature=0.0, offset=5.0)

        returned = predict(fit(df), df)

        assert returned == pytest.approx(
            df[IndCQC.posts_rolling_average_model] + 5.0, abs=0.1
        )

    def test_adds_an_effect_of_a_feature_to_the_rolling_average(self):
        df = train_df(effect_of_feature=4.0, offset=0.0)

        returned = predict(fit(df), df)

        assert returned == pytest.approx(df[IndCQC.imputed_filled_post_model], abs=0.5)

    def test_uses_the_rolling_average_of_the_rows_it_predicts(self):
        df = train_df(effect_of_feature=0.0, offset=0.0)
        model = fit(df)
        shifted_df = df.with_columns(pl.col(IndCQC.posts_rolling_average_model) + 100)

        returned = predict(model, shifted_df)

        assert returned == pytest.approx(
            df[IndCQC.posts_rolling_average_model] + 100, abs=0.1
        )


class TestDescribeFit:
    def test_reports_a_coefficient_for_each_feature_but_the_rolling_average(self):
        model = fit(train_df(effect_of_feature=4.0, offset=0.0))

        returned_df, coefficients = metrics_utils.describe_fit("m", model, FEATURES)

        assert list(coefficients) == [IndCQC.activity_count_capped]
        assert returned_df.height > 0
