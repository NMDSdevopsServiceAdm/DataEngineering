import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc.utils.cleaning_utils as job
from projects._03_independent_cqc.unittest_data.polars_independent_cqc_test_data import (
    TestCleaningUtilsData as Data,
)


class TestRemoveRepeatedValuesOverTimeAsGroup:
    @pytest.mark.parametrize(
        "case",
        [
            c.as_pytest_param()
            for c in Data.remove_repeated_values_over_time_as_group_test_cases
        ],
    )
    def test_returns_expected_dedup_values(self, case):
        schema_overrides = {column: pl.Int64 for column in case.columns_to_clean}
        input_lf = pl.LazyFrame(case.input_data, schema_overrides=schema_overrides)
        expected_schema_overrides = {
            **schema_overrides,
            **{f"{column}_dedup": pl.Int64 for column in case.columns_to_clean},
        }
        expected_lf = pl.LazyFrame(
            case.expected_data, schema_overrides=expected_schema_overrides
        )

        returned_lf = job.remove_repeated_values_over_time_as_group(
            input_lf,
            columns_to_clean=case.columns_to_clean,
            partition_by_columns=case.partition_by_columns,
            date_column=case.date_column,
            workplace_columns=case.workplace_columns,
            independent=case.independent,
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestPercentageShareHorizontal:
    @pytest.mark.parametrize(
        "case",
        [c.as_pytest_param() for c in Data.percentage_share_horizontal_test_cases],
    )
    def test_returns_expected_percentage_values(self, case):
        schema_overrides = {column: pl.Int64 for column in case.columns}
        input_lf = pl.LazyFrame(case.input_data, schema_overrides=schema_overrides)
        expected_schema_overrides = {
            **schema_overrides,
            **{column: pl.Float32 for column in case.output_columns},
        }
        expected_lf = pl.LazyFrame(
            {**case.input_data, **case.expected_data},
            schema_overrides=expected_schema_overrides,
        )

        returned_lf = job.percentage_share_horizontal(
            input_lf,
            columns=case.columns,
            output_columns=case.output_columns,
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestNullColumnsWhereGroupShareTooLow:
    @pytest.mark.parametrize(
        "case",
        [
            c.as_pytest_param()
            for c in Data.null_columns_where_group_share_too_low_test_cases
        ],
    )
    def test_nulls_columns_only_for_groups_with_low_share(self, case):
        schema_overrides = {
            **{column: pl.Int64 for column in ["a", "b", "c"]},
            **{column: pl.String for column in ["grp", "period"]},
        }
        input_lf = pl.LazyFrame(case.input_data, schema_overrides=schema_overrides)
        expected_lf = pl.LazyFrame(
            case.expected_data, schema_overrides=schema_overrides
        )

        returned_lf = job.null_columns_where_group_share_too_low(
            input_lf,
            partition_by_columns=case.partition_by_columns,
            total_columns=["a", "b", "c"],
            share_columns=["a", "b"],
            columns_to_null=["a", "b", "c"],
            maximum_share=0.05,
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )

    @pytest.mark.parametrize(
        "other_count, expect_nulled",
        [
            pytest.param(9, False, id="keeps_group_with_total_below_minimum"),
            pytest.param(10, True, id="nulls_group_with_total_at_minimum"),
        ],
    )
    def test_only_nulls_groups_with_total_at_or_above_minimum_total(
        self, other_count, expect_nulled
    ):
        input_lf = pl.LazyFrame({"grp": ["g"], "a": [0], "c": [other_count]})
        expected_c = None if expect_nulled else other_count

        returned_lf = job.null_columns_where_group_share_too_low(
            input_lf,
            partition_by_columns=["grp"],
            total_columns=["a", "c"],
            share_columns=["a"],
            columns_to_null=["c"],
            maximum_share=0.05,
            minimum_total=10,
        )

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame({"grp": ["g"], "a": [0], "c": [expected_c]}),
            check_dtypes=False,
        )

    def test_raises_when_share_columns_are_not_a_subset_of_total_columns(self):
        input_lf = pl.LazyFrame({"grp": ["g"], "a": [1], "b": [1]})

        with pytest.raises(ValueError, match="subset"):
            job.null_columns_where_group_share_too_low(
                input_lf,
                partition_by_columns=["grp"],
                total_columns=["a"],
                share_columns=["a", "b"],
                columns_to_null=["a"],
                maximum_share=0.05,
            )
