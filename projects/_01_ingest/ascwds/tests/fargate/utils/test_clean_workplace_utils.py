from datetime import date

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._01_ingest.ascwds.fargate.utils.clean_workplace_utils as job
from projects._01_ingest.unittest_data.polars_ingest_test_file_data import (
    TestCleanAscwdsWorkplaceUtilsData as Data,
)
from projects._01_ingest.unittest_data.polars_ingest_test_file_schema import (
    TestCleanAscwdsWorkplaceUtilsSchemas as Schemas,
)
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)


class TestExcludeTestAccountsFilter:
    def test_returns_rows_that_are_not_test_accounts(self):
        input_lf = pl.LazyFrame(Data.exclude_test_accounts_filter_input_data)
        expected_lf = pl.LazyFrame(Data.expected_exclude_test_accounts_filter_data)

        returned_lf = input_lf.filter(job.exclude_test_accounts_filter())

        pl_testing.assert_frame_equal(expected_lf, returned_lf)


class TestRecheckDuplicateEstablishments:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.recheck_duplicate_establishments_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        input_lf = pl.LazyFrame(case.input_data)
        expected_lf = pl.LazyFrame(
            case.expected_data,
            schema={
                AWPClean.establishment_id: pl.String,
                AWPClean.import_date: pl.String,
            },
        )

        returned_lf = job.recheck_duplicate_establishments(input_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestNullDuplicateEstablishmentNumericData:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_duplicate_establishment_numeric_data_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        input_lf = pl.LazyFrame(case.input_data)
        still_matching_lf = pl.LazyFrame(
            case.still_matching_data,
            schema={
                AWPClean.establishment_id: pl.String,
                AWPClean.import_date: pl.String,
            },
        )
        expected_lf = pl.LazyFrame(case.expected_data, schema=input_lf.collect_schema())

        returned_lf = job.null_duplicate_establishment_numeric_data(
            input_lf, still_matching_lf
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)

    def test_does_not_remove_any_rows(self):
        input_lf = pl.LazyFrame(
            Data.null_duplicate_establishment_numeric_data_row_count_input_data
        )
        still_matching_lf = pl.LazyFrame(
            Data.null_duplicate_establishment_numeric_data_row_count_still_matching_data
        )

        returned_lf = job.null_duplicate_establishment_numeric_data(
            input_lf, still_matching_lf
        )

        assert (
            returned_lf.select(pl.len()).collect().item()
            == input_lf.select(pl.len()).collect().item()
        )


class TestRemoveRowsWithDuplicateLocationIds:
    def test_remove_duplicate_location_ids_within_import_date(self):
        test_schema = [
            AWPClean.establishment_id,
            AWPClean.location_id,
            AWPClean.ascwds_workplace_import_date,
        ]
        test_lf = pl.LazyFrame(
            [
                ("1", "1-001", date(2026, 1, 1)),  # duplicate location_id
                ("2", "1-001", date(2026, 1, 1)),  # duplicate location_id
                ("3", "1-003", date(2026, 1, 1)),  # keep - unique
                ("4", None, date(2026, 1, 1)),  # keep - null location_id
                ("5", None, date(2026, 1, 1)),  # keep - null location_id
                ("6", "1-006", date(2026, 1, 1)),  # keep - unique within import date
                ("7", "1-006", date(2026, 1, 2)),  # keep - unique within import date
            ],
            schema=test_schema,
            orient="row",
        )
        returned_lf = job.remove_rows_with_duplicate_location_ids(test_lf)
        expected_lf = pl.LazyFrame(
            [
                ("3", "1-003", date(2026, 1, 1)),
                ("4", None, date(2026, 1, 1)),
                ("5", None, date(2026, 1, 1)),
                ("6", "1-006", date(2026, 1, 1)),
                ("7", "1-006", date(2026, 1, 2)),
            ],
            schema=test_schema,
            orient="row",
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestPurgeWorkplaceDataExpressions:
    exprs = job.PurgeWorkplaceDataExpressions()

    @pytest.mark.parametrize(
        "case",
        [pytest.param(case, id=case.id) for case in Data.purge_date_test_cases],
    )
    def test_purge_date(self, case):

        expected_lf = pl.LazyFrame(
            case.expected_data, Schemas.purge_date_exprs_schema, orient="row"
        )
        test_lf = expected_lf.drop(AWPClean.purge_date)

        returned_lf = test_lf.with_columns(self.exprs.purge_date)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.data_last_amended_date_test_cases
        ],
    )
    def test_data_last_amended_date(self, case):
        expected_lf = pl.LazyFrame(
            case.expected_data, Schemas.last_amended_date_exprs_schema, orient="row"
        )
        test_lf = expected_lf.drop(AWPClean.data_last_amended_date)

        returned_lf = test_lf.with_columns(self.exprs.data_last_amended_date)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.workplace_last_active_date_test_cases
        ],
    )
    def test_workplace_last_active_date(self, case):
        expected_lf = pl.LazyFrame(
            case.expected_data,
            Schemas.workplace_last_active_date_exprs_schema,
            orient="row",
        )
        test_lf = expected_lf.drop(AWPClean.workplace_last_active_date)
        returned_lf = test_lf.with_columns(self.exprs.workplace_last_active_date)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestAddMasterUpdateDateOrg:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.add_master_update_date_org_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        expected_lf = pl.LazyFrame(
            case.expected_data, Schemas.master_upd_date_org_schema, orient="row"
        )
        test_lf = expected_lf.drop(AWPClean.master_update_date_org)
        returned_lf = job.add_master_update_date_org(test_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestCreateCleanMainServiceIdColumn:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.create_clean_main_service_id_column_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        expected_lf = pl.LazyFrame(
            case.expected_data,
            schema=Schemas.create_clean_main_service_id_column_schema,
            orient="row",
        )
        input_lf = expected_lf.drop(AWPClean.main_service_id_clean)

        returned_lf = job.create_clean_main_service_id_column(input_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestCreatePurgeDateColumns:
    def test_function_returns_expected_values(self):
        expected_lf = pl.LazyFrame(Data.expected_create_purge_date_columns_rows)
        test_lf = expected_lf.drop(
            AWPClean.master_update_date_org,
            AWPClean.purge_date,
            AWPClean.data_last_amended_date,
            AWPClean.workplace_last_active_date,
        )

        returned_lf = job.create_purge_date_columns(test_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf, check_row_order=False)


class TestApplyDataCorrections:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.apply_data_corrections_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        test_lf = pl.LazyFrame(
            case.test_data, Schemas.apply_data_corrections_schema, orient="row"
        )

        expected_workplace_lf = pl.LazyFrame(
            case.expected_data,
            Schemas.apply_data_corrections_schema,
            orient="row",
        )

        returned_lf = job.apply_data_corrections(test_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_workplace_lf)


class TestBoundingExpressions:
    def test_filled_posts_lower_bound(self):
        assert job.BoundingExpressions().filled_posts_lower_bound == 1

    def test_filled_posts_expression_bounds_values_to_valid_range(self):
        exprs = job.BoundingExpressions()
        test_lf = pl.LazyFrame(
            {
                AWPClean.total_staff: [0, 5, None],
                AWPClean.worker_records: [1, 0, 2],
            }
        )
        expected_lf = pl.LazyFrame(
            {
                AWPClean.total_staff: [0, 5, None],
                AWPClean.worker_records: [1, 0, 2],
                f"{AWPClean.total_staff}_bounded": [None, 5, None],
                f"{AWPClean.worker_records}_bounded": [1, None, 2],
            },
            schema_overrides={
                f"{AWPClean.total_staff}_bounded": pl.Int16,
                f"{AWPClean.worker_records}_bounded": pl.Int16,
            },
        )

        returned_lf = test_lf.with_columns(exprs.filled_posts_expr)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestRecodeSlvJobRolesToZero:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.recode_slv_job_roles_to_zero_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        input_lf = pl.LazyFrame(
            case.input_data,
            schema=pl.Schema({col: pl.Int32 for col in case.input_data}),
        )
        expected_lf = pl.LazyFrame(case.expected_data, schema=input_lf.collect_schema())

        returned_lf = job.recode_slv_job_roles_to_zero(input_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestNullSlvJobRolesWhenNotKnown:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.null_slv_job_roles_when_not_known_test_cases
        ],
    )
    def test_function_returns_expected_values(self, case):
        input_lf = pl.LazyFrame(
            case.input_data,
            schema=pl.Schema({col: pl.Int32 for col in case.input_data}),
        )
        expected_lf = pl.LazyFrame(case.expected_data, schema=input_lf.collect_schema())

        returned_lf = job.null_slv_job_roles_when_not_known(input_lf)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestMergeLegacyJobRoleColumns:
    @pytest.mark.parametrize(
        "case",
        [
            pytest.param(case, id=case.id)
            for case in Data.merge_legacy_job_role_columns_test_cases
        ],
    )
    def test_merge_legacy_job_role_columns(self, case):
        test_lf = pl.LazyFrame(case.input_data)
        expected_lf = pl.LazyFrame(case.expected_data)
        returned_lf = job.merge_legacy_job_role_columns(test_lf, case.mapping)

        pl_testing.assert_frame_equal(returned_lf, expected_lf)
