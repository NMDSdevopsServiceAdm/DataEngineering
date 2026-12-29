import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.clean_utils as job
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestCleanUtilsData as Data,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)

INPUT_SCHEMA_OVERRIDES = {
    EmpStatus.estimated_employees: pl.Float64,
    SLVCols.ascwds_starters_clean: pl.Int16,
    SLVCols.ascwds_leavers_clean: pl.Int16,
    SLVCols.ascwds_vacancies_clean: pl.Int16,
}

EXPECTED_SCHEMA_OVERRIDES = {
    **INPUT_SCHEMA_OVERRIDES,
    SLVCols.ascwds_turnover_rate: pl.Float32,
    SLVCols.ascwds_starter_rate: pl.Float32,
    SLVCols.ascwds_vacancy_rate: pl.Float32,
}


class TestCreateSlvRateColumns:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.create_slv_rate_columns_test_cases
        ],
    )
    def test_returns_expected_rate_values(self, case):
        test_lf = pl.LazyFrame(case.input_data, schema_overrides=INPUT_SCHEMA_OVERRIDES)
        expected_lf = pl.LazyFrame(
            case.expected_data, schema_overrides=EXPECTED_SCHEMA_OVERRIDES
        )

        returned_lf = job.create_slv_rate_columns(test_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )


class TestAddRateColumnsForRollingAvg:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.add_rate_columns_for_rolling_avg_test_cases
        ],
    )
    def test_returns_rate_copies_null_below_minimums(self, case):
        schema = {
            EmpStatus.estimated_employees: pl.Float64,
            SLVCols.ascwds_starter_rate: pl.Float32,
            SLVCols.ascwds_turnover_rate: pl.Float32,
            SLVCols.ascwds_vacancy_rate: pl.Float32,
        }
        test_lf = pl.LazyFrame(case.input_data, schema_overrides=schema)
        expected_lf = test_lf.with_columns(
            pl.Series(
                SLVCols.ascwds_starter_rate_for_rolling_avg,
                case.expected_starter,
                dtype=pl.Float32,
            ),
            pl.Series(
                SLVCols.ascwds_turnover_rate_for_rolling_avg,
                case.expected_turnover,
                dtype=pl.Float32,
            ),
            pl.Series(
                SLVCols.ascwds_vacancy_rate_for_rolling_avg,
                case.expected_vacancy,
                dtype=pl.Float32,
            ),
        )

        returned_lf = job.add_rate_columns_for_rolling_avg(test_lf)

        pl_testing.assert_frame_equal(
            returned_lf, expected_lf, check_row_order=False, check_column_order=False
        )
