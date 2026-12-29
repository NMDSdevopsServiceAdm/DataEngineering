import polars as pl
import pytest

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate.utils.merge_utils as job
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)


class TestAddWorkerEmployees:
    @pytest.mark.parametrize(
        "permanent, temporary, expected",
        [
            pytest.param(5, 3, 8, id="sums_permanent_and_temporary"),
            pytest.param(0, 0, 0, id="keeps_zero_when_counts_are_zero"),
            pytest.param(None, None, None, id="null_when_no_worker_records"),
            pytest.param(5, None, 5, id="ignores_null_temporary"),
            pytest.param(None, 3, 3, id="ignores_null_permanent"),
        ],
    )
    def test_adds_worker_employees(self, permanent, temporary, expected):
        lf = pl.LazyFrame(
            {
                EmpStatus.permanent_count: [permanent],
                EmpStatus.temporary_count: [temporary],
            },
            schema={
                EmpStatus.permanent_count: pl.Int64,
                EmpStatus.temporary_count: pl.Int64,
            },
        )

        result = job.add_worker_employees(lf).collect()

        assert result[SLVCols.ascwds_worker_employees].to_list() == [expected]
