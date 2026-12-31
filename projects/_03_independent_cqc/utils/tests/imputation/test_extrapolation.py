from datetime import date

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc.utils.imputation.extrapolation as job
from projects._03_independent_cqc.unittest_data.polars_independent_cqc_test_data import (
    ModelExtrapolation as Data,
)
from projects._03_independent_cqc.unittest_data.polars_independent_cqc_test_schema import (
    ModelExtrapolation as Schemas,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    ExtrapolationColumns as ExtrapCol,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC


class TestExtrapolationWhenNominal:
    @pytest.mark.parametrize(
        "extrapolation_when_nominal_data",
        [case.as_pytest_param() for case in Data.extrapolation_when_nominal_test_cases],
    )
    def test_returned_extrapolation_values_match_expected_when_nominal(
        self, extrapolation_when_nominal_data
    ):
        expected_nominal_lf = pl.LazyFrame(
            extrapolation_when_nominal_data,
            Schemas.model_extrapolation_schema,
            orient="row",
        )
        input_lf = expected_nominal_lf.drop(
            IndCQC.extrapolation_forwards, IndCQC.extrapolation_model
        )
        returned_nominal_lf = job.model_extrapolation(
            input_lf,
            column_with_null_values=IndCQC.ascwds_pir_merged,
            model_to_extrapolate_from=IndCQC.posts_rolling_average_model,
            extrapolation_method="nominal",
        )

        pl_testing.assert_frame_equal(
            returned_nominal_lf,
            expected_nominal_lf,
            abs_tol=0.00001,
            check_row_order=False,
        )


class TestExtrapolationWhenRatio:
    @pytest.mark.parametrize(
        "extrapolation_when_ratio_data",
        [case.as_pytest_param() for case in Data.extrapolation_when_ratio_test_cases],
    )
    def test_returned_extrapolation_values_match_expected_when_ratio(
        self, extrapolation_when_ratio_data
    ):
        expected_ratio_lf = pl.LazyFrame(
            extrapolation_when_ratio_data,
            Schemas.model_extrapolation_schema,
            orient="row",
        )
        input_lf = expected_ratio_lf.drop(
            IndCQC.extrapolation_forwards, IndCQC.extrapolation_model
        )
        returned_ratio_lf = job.model_extrapolation(
            input_lf,
            column_with_null_values=IndCQC.ascwds_pir_merged,
            model_to_extrapolate_from=IndCQC.posts_rolling_average_model,
            extrapolation_method="ratio",
        )

        pl_testing.assert_frame_equal(
            returned_ratio_lf,
            expected_ratio_lf,
            abs_tol=0.00001,
            check_row_order=False,
        )


class TestExtrapolationWhenInvalidMethod:
    def test_error_raised_for_invalid_extrapolation_method(self):
        input_lf = pl.LazyFrame(
            Data.expected_extrapolation_when_error_rows,
            Schemas.model_extrapolation_schema,
            orient="row",
        ).drop(IndCQC.extrapolation_forwards, IndCQC.extrapolation_model)

        expected_error_message = "Error: method must be either 'ratio' or 'nominal'."

        with pytest.raises(ValueError, match=expected_error_message):
            job.model_extrapolation(
                input_lf,
                column_with_null_values=IndCQC.ascwds_pir_merged,
                model_to_extrapolate_from=IndCQC.posts_rolling_average_model,
                extrapolation_method="other",  # Invalid method
            )


class TestBuildExtrapolationAggregates:
    def test_returns_correct_aggregates_per_location(self):
        expected_lf = pl.LazyFrame(
            Data.expected_extrapolation_aggregates_rows,
            Schemas.expected_extrapolation_aggregates_schema,
            orient="row",
        )
        input_lf = expected_lf.drop(
            [
                ExtrapCol.first_submission_time,
                ExtrapCol.final_submission_time,
                ExtrapCol.first_value,
                ExtrapCol.first_model,
            ]
        )

        returned_lf = job.build_extrapolation_aggregates(
            input_lf, IndCQC.ascwds_pir_merged, IndCQC.posts_rolling_average_model
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestGetPreviousValue:
    @pytest.mark.parametrize(
        "get_previous_value_data",
        [case.as_pytest_param() for case in Data.get_previous_value_test_cases],
    )
    def test_returned_previous_values_match_expected(self, get_previous_value_data):
        expected_lf = pl.LazyFrame(
            get_previous_value_data,
            Schemas.get_previous_value_schema,
            orient="row",
        )
        input_lf = expected_lf.drop(ExtrapCol.previous_value)
        returned_lf = input_lf.with_columns(
            job.get_previous_value(IndCQC.ascwds_pir_merged).alias(
                ExtrapCol.previous_value
            )
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestModelExtrapolationGroupColumns:
    row_id = "row_id"
    group_col = "group_col"

    input_lf = pl.LazyFrame(
        {
            row_id: [1, 2, 3, 4],
            IndCQC.location_id: ["1-001"] * 4,
            IndCQC.cqc_location_import_date: [
                date(2023, 1, 1),
                date(2023, 2, 1),
                date(2023, 3, 1),
                date(2023, 4, 1),
            ],
            group_col: ["A", "A", "B", "B"],
            IndCQC.ascwds_pir_merged: [10.0, None, None, None],
            IndCQC.posts_rolling_average_model: [1.0, 1.0, 1.0, 1.0],
        }
    )

    def test_default_group_columns_extrapolates_over_locationid_only(
        self,
    ):
        returned_lf = job.model_extrapolation(
            self.input_lf,
            column_with_null_values=IndCQC.ascwds_pir_merged,
            model_to_extrapolate_from=IndCQC.posts_rolling_average_model,
            extrapolation_method="nominal",
        )

        expected_lf = pl.LazyFrame(
            {
                self.row_id: [1, 2, 3, 4],
                IndCQC.extrapolation_model: [None, 10.0, 10.0, 10.0],
            }
        )

        pl_testing.assert_frame_equal(
            returned_lf.select(self.row_id, IndCQC.extrapolation_model),
            expected_lf,
        )

    def test_group_columns_parameter_extrapolates_over_given_groups(
        self,
    ):
        returned_lf = job.model_extrapolation(
            self.input_lf,
            column_with_null_values=IndCQC.ascwds_pir_merged,
            model_to_extrapolate_from=IndCQC.posts_rolling_average_model,
            extrapolation_method="nominal",
            group_columns=[IndCQC.location_id, self.group_col],
        )

        expected_lf = pl.LazyFrame(
            {
                self.row_id: [1, 2, 3, 4],
                IndCQC.extrapolation_model: [None, 10.0, None, None],
            }
        )

        pl_testing.assert_frame_equal(
            returned_lf.select(self.row_id, IndCQC.extrapolation_model),
            expected_lf,
        )


class TestExtrapolationCalculationExpressions:
    MODEL = "model"
    OUTPUT = "output"

    def test_forward_ratio(self):
        lf = pl.LazyFrame(
            {
                ExtrapCol.previous_value: [10.0],
                ExtrapCol.previous_model: [20.0],
                self.MODEL: [40.0],
            }
        )

        expr = job.ExtrapolationCalculationExpressions(self.MODEL)

        result = lf.select(expr.forward_ratio.alias(self.OUTPUT)).collect()

        assert result[self.OUTPUT][0] == 20.0  # (10 * 40) / 20

    def test_backward_ratio(self):
        lf = pl.LazyFrame(
            {
                ExtrapCol.first_value: [10.0],
                ExtrapCol.first_model: [20.0],
                self.MODEL: [10.0],
            }
        )

        expr = job.ExtrapolationCalculationExpressions(self.MODEL)

        result = lf.select(expr.backward_ratio.alias(self.OUTPUT)).collect()

        assert result[self.OUTPUT][0] == 5.0  # (10 * 10) / 20

    def test_forward_nominal(self):
        lf = pl.LazyFrame(
            {
                ExtrapCol.previous_value: [10.0],
                ExtrapCol.previous_model: [20.0],
                self.MODEL: [30.0],
            }
        )

        expr = job.ExtrapolationCalculationExpressions(self.MODEL)

        result = lf.select(expr.forward_nominal.alias(self.OUTPUT)).collect()

        assert result[self.OUTPUT][0] == 20.0  # 10 + 30 - 20

    def test_backward_nominal(self):
        lf = pl.LazyFrame(
            {
                ExtrapCol.first_value: [10.0],
                ExtrapCol.first_model: [20.0],
                self.MODEL: [5.0],
            }
        )

        expr = job.ExtrapolationCalculationExpressions(self.MODEL)

        result = lf.select(expr.backward_nominal.alias(self.OUTPUT)).collect()

        assert result[self.OUTPUT][0] == -5.0  # 10 - 20 - 5


class TestExtrapolationWithMaxPeriod:
    @pytest.mark.parametrize(
        "months_from_known, expected_filled",
        [
            pytest.param(24, True, id="forwards_exactly_on_limit"),
            pytest.param(25, False, id="forwards_just_over_limit"),
            pytest.param(-24, True, id="backwards_exactly_on_limit"),
            pytest.param(-25, False, id="backwards_just_over_limit"),
        ],
    )
    def test_limits_extrapolation_model_to_period_either_side_of_known_value(
        self, months_from_known, expected_filled
    ):
        known_date = date(2022, 1, 1)
        row_date = date(2022 + months_from_known // 12, 1 + months_from_known % 12, 1)
        input_lf = pl.LazyFrame(
            {
                IndCQC.location_id: ["1-001", "1-001"],
                IndCQC.cqc_location_import_date: [known_date, row_date],
                IndCQC.ascwds_pir_merged: [1.0, None],
                IndCQC.posts_rolling_average_model: [1.0, 1.0],
            },
            schema_overrides={IndCQC.ascwds_pir_merged: pl.Float64},
        )

        returned_df = job.model_extrapolation(
            input_lf,
            IndCQC.ascwds_pir_merged,
            IndCQC.posts_rolling_average_model,
            "nominal",
            max_extrapolation_period="2y",
        ).collect()

        filled = returned_df.filter(pl.col(IndCQC.ascwds_pir_merged).is_null())
        assert filled[IndCQC.extrapolation_model].is_not_null().all() == expected_filled

    def test_keeps_extrapolation_forwards_unlimited(self):
        input_lf = pl.LazyFrame(
            {
                IndCQC.location_id: ["1-001", "1-001"],
                IndCQC.cqc_location_import_date: [date(2020, 1, 1), date(2030, 1, 1)],
                IndCQC.ascwds_pir_merged: [1.0, None],
                IndCQC.posts_rolling_average_model: [1.0, 1.0],
            }
        )

        returned_df = job.model_extrapolation(
            input_lf,
            IndCQC.ascwds_pir_merged,
            IndCQC.posts_rolling_average_model,
            "nominal",
            max_extrapolation_period="2y",
        ).collect()

        assert returned_df[IndCQC.extrapolation_forwards].to_list() == [None, 1.0]
        assert returned_df[IndCQC.extrapolation_model].to_list() == [None, None]
