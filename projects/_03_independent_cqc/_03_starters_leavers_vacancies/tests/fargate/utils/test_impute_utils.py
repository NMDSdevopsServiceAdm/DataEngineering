import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.impute_utils as job
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestImputeUtilsData as Data,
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


class TestCreateJobRoleGroupLookup:
    def test_maps_every_published_job_role_to_one_group(self):
        returned_df = job.create_job_role_group_lookup(pl.String).collect()

        assert returned_df.height == 15
        assert returned_df[IndCQC.published_job_role_label].n_unique() == 15
        assert returned_df[TempCols.job_role_group].n_unique() == 4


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
