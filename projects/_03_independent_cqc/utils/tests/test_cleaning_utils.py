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


class TestGroupTotalAndRatioExprs:
    def build_lf(self, data: dict) -> pl.LazyFrame:
        total, share = job.group_total_and_ratio_exprs(
            pl.col("a"), pl.col("a") + pl.col("c"), ["grp"]
        )
        return pl.LazyFrame(data).select(
            "grp", share.alias("share"), total.alias("total")
        )

    def test_sums_across_all_rows_in_the_group(self):
        returned_lf = self.build_lf({"grp": ["g", "g"], "a": [1, 3], "c": [4, 2]})

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame({"grp": ["g", "g"], "share": [0.4, 0.4], "total": [10, 10]}),
            check_dtypes=False,
        )

    def test_groups_by_every_partition_column(self):
        total, share = job.group_total_and_ratio_exprs(
            pl.col("a"), pl.col("a") + pl.col("c"), ["grp", "period"]
        )
        input_lf = pl.LazyFrame(
            {"grp": ["g", "g"], "period": ["p1", "p2"], "a": [1, 3], "c": [3, 1]}
        )

        returned_lf = input_lf.select(share.alias("share"), total.alias("total"))

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame({"share": [0.25, 0.75], "total": [4, 4]}),
            check_dtypes=False,
        )

    def test_null_row_drops_out_of_group_sums(self):
        returned_lf = self.build_lf({"grp": ["g", "g"], "a": [1, None], "c": [3, None]})

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame({"grp": ["g", "g"], "share": [0.25, 0.25], "total": [4, 4]}),
            check_dtypes=False,
        )

    def test_does_not_pool_null_partition_keys_into_one_group(self):
        returned_lf = self.build_lf(
            {"grp": [None, None], "a": [1, 1], "c": [1, 1]}
        ).with_columns(pl.col("grp").cast(pl.String))

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame(
                {"grp": [None, None], "share": [None, None], "total": [None, None]},
                schema_overrides={
                    "grp": pl.String,
                    "share": pl.Float64,
                    "total": pl.Int64,
                },
            ),
        )


class TestNullColumnsWhere:
    def test_nulls_columns_only_where_flag_is_true(self):
        input_lf = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "keep": [5, 6]})

        returned_lf = job.null_columns_where(input_lf, pl.col("x") == 1, ["x", "y"])

        pl_testing.assert_frame_equal(
            returned_lf,
            pl.LazyFrame({"x": [None, 2], "y": [None, 4], "keep": [5, 6]}),
        )

    def test_null_flag_counts_as_false(self):
        input_lf = pl.LazyFrame(
            {"x": [1], "flag": [None]}, schema_overrides={"flag": pl.Boolean}
        )

        returned_lf = job.null_columns_where(input_lf, pl.col("flag"), ["x"])

        pl_testing.assert_frame_equal(returned_lf, input_lf)
