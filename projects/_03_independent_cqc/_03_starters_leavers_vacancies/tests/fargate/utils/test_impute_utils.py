from datetime import date

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.impute_utils as job
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestImputeUtilsData as Data,
)
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    CARE_WORKER,
    SENIOR_CARE_WORKER,
    month,
)
from projects._03_independent_cqc._03_starters_leavers_vacancies.unittest_data.polars_slv_test_data import (
    TestImputedRatesData as ImputedRatesData,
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


IMPUTED_RATE_MEASURES = [
    (
        SLVCols.ascwds_starter_rate,
        SLVCols.ascwds_starter_rate_for_rolling_avg,
        SLVCols.ascwds_starter_rate_rolling_avg,
        SLVCols.ascwds_starter_rate_imputed,
    ),
    (
        SLVCols.ascwds_turnover_rate,
        SLVCols.ascwds_turnover_rate_for_rolling_avg,
        SLVCols.ascwds_turnover_rate_rolling_avg,
        SLVCols.ascwds_turnover_rate_imputed,
    ),
    (
        SLVCols.ascwds_vacancy_rate,
        SLVCols.ascwds_vacancy_rate_for_rolling_avg,
        SLVCols.ascwds_vacancy_rate_rolling_avg,
        SLVCols.ascwds_vacancy_rate_imputed,
    ),
]


def create_imputed_rates_frames(
    rows: list[tuple], role: str = CARE_WORKER
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """Returns an input frame and its expected output, with the same rates in every measure."""
    input_columns = {
        IndCQC.location_id: pl.String,
        IndCQC.establishment_id: pl.String,
        IndCQC.published_job_role_label: pl.String,
        IndCQC.cqc_location_import_date: pl.Date,
    }
    input_data = {
        IndCQC.location_id: ["1-001"] * len(rows),
        IndCQC.establishment_id: ["1"] * len(rows),
        IndCQC.published_job_role_label: [role] * len(rows),
        IndCQC.cqc_location_import_date: [month(row[0]) for row in rows],
    }
    expected_data = {}
    for rate, known_rate, rolling_avg, imputed_rate in IMPUTED_RATE_MEASURES:
        for position, column in enumerate(
            [rate, known_rate, rolling_avg, imputed_rate]
        ):
            data = [row[position + 1] for row in rows]
            if column == imputed_rate:
                expected_data[column] = data
            else:
                input_data[column] = data
            input_columns[column] = pl.Float32

    input_schema = {
        col: dtype for col, dtype in input_columns.items() if col in input_data
    }
    input_lf = pl.LazyFrame(input_data, schema=input_schema)
    expected_lf = pl.LazyFrame({**input_data, **expected_data}, schema=input_columns)
    return input_lf, expected_lf


class TestAddImputedRates:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in ImputedRatesData.add_imputed_rates_test_cases
        ],
    )
    def test_returns_expected_imputed_rates_for_every_measure(self, case):
        input_lf, expected_lf = create_imputed_rates_frames(case.rows)

        returned_lf = job.add_imputed_rates(input_lf)

        pl_testing.assert_frame_equal(
            returned_lf.sort(IndCQC.cqc_location_import_date),
            expected_lf,
            check_column_order=False,
            abs_tol=0.001,
        )

    def test_caps_estimated_vacancy_rate_but_not_submitted(self):
        input_lf, expected_lf = create_imputed_rates_frames(
            ImputedRatesData.add_imputed_vacancy_rates_cap_rows
        )

        returned_df = (
            job.add_imputed_rates(input_lf)
            .sort(IndCQC.cqc_location_import_date)
            .collect()
        )

        assert returned_df[SLVCols.ascwds_vacancy_rate_imputed].to_list() == (
            pytest.approx([0.85, 0.9, 0.95])
        )

    def test_does_not_fill_one_job_role_from_another(self):
        known_lf, _ = create_imputed_rates_frames([(1, 0.2, 0.2, 0.3, 0.2)])
        other_role_lf, _ = create_imputed_rates_frames(
            [(2, None, None, 0.3, None)], role=SENIOR_CARE_WORKER
        )
        input_lf = pl.concat([known_lf, other_role_lf])

        returned_df = job.add_imputed_rates(input_lf).collect()

        other_role_df = returned_df.filter(
            pl.col(IndCQC.published_job_role_label) == SENIOR_CARE_WORKER
        )
        assert other_role_df[SLVCols.ascwds_starter_rate_imputed][0] is None
