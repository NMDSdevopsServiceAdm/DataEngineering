from datetime import date

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.impute_utils as job
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestImputeUtilsData as Data,
)
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestImputeUtilsTotalsData as TotalsData,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import (
    SLVImputeTempColumns as TempCols,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)

ROLLING_AVG_COLUMNS = [
    SLVCols.ascwds_starter_rate_rolling_avg,
    SLVCols.ascwds_turnover_rate_rolling_avg,
    SLVCols.ascwds_vacancy_rate_rolling_avg,
]

EXPECTED_SCHEMA = {
    IndCQC.published_job_role_label: pl.String,
    IndCQC.primary_service_type: pl.String,
    IndCQC.current_region: pl.String,
    IndCQC.cqc_location_import_date: pl.Date,
    EmpStatus.estimated_employees: pl.Float64,
    SLVCols.ascwds_vacancies_clean: pl.Int16,
    SLVCols.ascwds_starter_rate_for_rolling_avg: pl.Float32,
    SLVCols.ascwds_turnover_rate_for_rolling_avg: pl.Float32,
    SLVCols.ascwds_vacancy_rate_for_rolling_avg: pl.Float32,
    SLVCols.ascwds_starter_rate_rolling_avg: pl.Float32,
    SLVCols.ascwds_turnover_rate_rolling_avg: pl.Float32,
    SLVCols.ascwds_vacancy_rate_rolling_avg: pl.Float32,
}


EXPECTED_SCHEMA_INPUT = {key: dtype for key, dtype in list(EXPECTED_SCHEMA.items())[:9]}


class TestCreateJobRoleGroupLookup:
    def test_maps_every_published_job_role_to_one_group(self):
        returned_df = job.create_job_role_group_lookup(pl.String).collect()

        assert returned_df.height == 15
        assert returned_df[IndCQC.published_job_role_label].n_unique() == 15
        assert returned_df[TempCols.job_role_group].n_unique() == 4


class TestTotalRollingAvgInputs:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in TotalsData.total_rolling_avg_inputs_test_cases
        ],
    )
    def test_returns_expected_totals(self, case):
        group_columns = [
            IndCQC.published_job_role_label,
            IndCQC.primary_service_type,
            IndCQC.current_region,
        ]
        input_lf = pl.LazyFrame(
            case.input_rows, schema=EXPECTED_SCHEMA_INPUT, orient="row"
        )
        total_columns = [
            TempCols.starter_total,
            TempCols.starter_employees_total,
            TempCols.turnover_total,
            TempCols.turnover_employees_total,
            TempCols.vacancy_total,
            TempCols.vacancy_employees_total,
        ]

        returned_df = job.total_rolling_avg_inputs(input_lf, group_columns).collect()

        assert returned_df.height == 1
        assert returned_df.select(total_columns).row(0) == pytest.approx(
            case.expected_totals
        )


class TestCalculateRollingGroupRates:
    def test_sums_finer_groups_before_rolling(self):
        label = IndCQC.published_job_role_label
        import_date = IndCQC.cqc_location_import_date
        totals_lf = pl.LazyFrame(
            {
                label: ["Care worker", "Care worker"],
                IndCQC.primary_service_type: ["A", "B"],
                import_date: [date(2025, 1, 1), date(2025, 1, 1)],
                TempCols.starter_total: [5.0, 5.0],
                TempCols.starter_employees_total: [10.0, 30.0],
                TempCols.turnover_total: [0.0, 0.0],
                TempCols.turnover_employees_total: [0.0, 0.0],
                TempCols.vacancy_total: [0.0, 0.0],
                TempCols.vacancy_employees_total: [0.0, 0.0],
            }
        )

        returned_df = job.calculate_rolling_group_rates(totals_lf, [label]).collect()

        assert returned_df.height == 1
        assert returned_df[SLVCols.ascwds_starter_rate_rolling_avg][0] == 0.25
        assert returned_df[SLVCols.ascwds_turnover_rate_rolling_avg][0] is None
        assert returned_df[SLVCols.ascwds_vacancy_rate_rolling_avg][0] is None

    def test_returns_float32_rates(self):
        label = IndCQC.published_job_role_label
        totals_lf = pl.LazyFrame(
            {
                label: ["Care worker"],
                IndCQC.cqc_location_import_date: [date(2025, 1, 1)],
                TempCols.starter_total: [5.0],
                TempCols.starter_employees_total: [10.0],
                TempCols.turnover_total: [5.0],
                TempCols.turnover_employees_total: [10.0],
                TempCols.vacancy_total: [5.0],
                TempCols.vacancy_employees_total: [10.0],
            }
        )

        returned_lf = job.calculate_rolling_group_rates(totals_lf, [label])

        assert set(returned_lf.collect_schema().dtypes()[-3:]) == {pl.Float32}


class TestAddRollingAvgRates:
    @pytest.mark.parametrize("label_dtype", [pl.Categorical, pl.String])
    def test_returns_expected_rates_for_any_label_dtype(self, label_dtype):
        case = Data.add_rolling_avg_rates_test_cases[0]
        expected_lf = pl.LazyFrame(
            case.expected_rows, schema=EXPECTED_SCHEMA, orient="row"
        ).with_columns(pl.col(IndCQC.published_job_role_label).cast(label_dtype))
        input_lf = expected_lf.drop(ROLLING_AVG_COLUMNS)

        returned_lf = job.add_rolling_avg_rates(input_lf)

        pl_testing.assert_frame_equal(
            returned_lf, expected_lf, check_row_order=False, check_column_order=False
        )

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.add_rolling_avg_rates_test_cases
        ],
    )
    def test_returns_expected_rolling_avg_rates(self, case):
        expected_lf = pl.LazyFrame(
            case.expected_rows, schema=EXPECTED_SCHEMA, orient="row"
        )
        input_lf = expected_lf.drop(ROLLING_AVG_COLUMNS)

        returned_lf = job.add_rolling_avg_rates(input_lf)

        pl_testing.assert_frame_equal(
            returned_lf,
            expected_lf,
            check_row_order=False,
            check_column_order=False,
        )
