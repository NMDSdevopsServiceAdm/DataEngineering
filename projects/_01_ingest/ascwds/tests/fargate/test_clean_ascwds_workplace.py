from unittest.mock import ANY, Mock, call, patch

import polars as pl

import projects._01_ingest.ascwds.fargate.clean_ascwds_workplace as job
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)

PATCH_PATH = "projects._01_ingest.ascwds.fargate.clean_ascwds_workplace"


class TestMain:
    WORKPLACE_SOURCE = "some/source"
    CLEANED_WORKPLACE_DESTINATION = "some/destination"
    SFC_INTERNAL_DESTINATION = "some/other/destination"

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.wUtils.merge_legacy_job_role_columns")
    @patch(f"{PATCH_PATH}.expr.is_slv_job_role_column")
    @patch(f"{PATCH_PATH}.utils.discover_combined_schema")
    @patch(f"{PATCH_PATH}.wUtils.remove_rows_with_duplicate_location_ids")
    @patch(f"{PATCH_PATH}.wUtils.create_purge_date_columns")
    @patch(f"{PATCH_PATH}.cUtils.apply_categorical_labels")
    @patch(f"{PATCH_PATH}.wUtils.create_clean_main_service_id_column")
    @patch(f"{PATCH_PATH}.cUtils.build_labels_lf")
    @patch(f"{PATCH_PATH}.cUtils.column_to_date")
    @patch(f"{PATCH_PATH}.cUtils.cast_date_strings_to_dates")
    @patch(f"{PATCH_PATH}.wUtils.null_duplicate_establishment_numeric_data")
    @patch(f"{PATCH_PATH}.wUtils.exclude_test_accounts_filter")
    @patch(f"{PATCH_PATH}.wUtils.recheck_duplicate_establishments")
    @patch(f"{PATCH_PATH}.wUtils.apply_data_corrections")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_main_runs(
        self,
        scan_parquet_mock: Mock,
        apply_data_corrections_mock: Mock,
        recheck_duplicate_establishments_mock: Mock,
        exclude_test_accounts_filter_mock: Mock,
        null_duplicate_establishment_numeric_data_mock: Mock,
        cast_date_strings_to_dates_mock: Mock,
        column_to_date_mock: Mock,
        build_labels_lf_mock: Mock,
        create_clean_main_service_id_column_mock: Mock,
        apply_categorical_labels_mock: Mock,
        create_purge_date_columns_mock: Mock,
        remove_rows_with_duplicate_location_ids_mock: Mock,
        discover_combined_schema_mock: Mock,
        is_slv_job_role_column_mock: Mock,
        merge_legacy_job_role_columns_mock: Mock,
        sink_to_parquet_mock: Mock,
    ):
        recheck_duplicate_establishments_mock.return_value = pl.LazyFrame(
            schema={AWPClean.establishment_id: pl.String}
        )
        discover_combined_schema_mock.return_value = {
            "jr09emp": pl.String,
            AWPClean.establishment_id: pl.String,
        }

        job.main(
            self.WORKPLACE_SOURCE,
            self.CLEANED_WORKPLACE_DESTINATION,
            self.SFC_INTERNAL_DESTINATION,
        )

        assert scan_parquet_mock.call_count == 2
        assert scan_parquet_mock.call_args_list[0] == call(
            self.WORKPLACE_SOURCE, schema=job.WORKPLACE_SCHEMA
        )
        assert scan_parquet_mock.call_args_list[1] == call(
            self.WORKPLACE_SOURCE,
            schema=pl.Schema(
                {"jr09emp": pl.String, AWPClean.establishment_id: pl.String}
            ),
        )

        apply_data_corrections_mock.assert_called_once()
        recheck_duplicate_establishments_mock.assert_called_once()
        exclude_test_accounts_filter_mock.assert_called_once()
        assert null_duplicate_establishment_numeric_data_mock.call_count == 2
        first_duplicates_lf = (
            null_duplicate_establishment_numeric_data_mock.call_args_list[0].args[1]
        )
        second_duplicates_lf = (
            null_duplicate_establishment_numeric_data_mock.call_args_list[1].args[1]
        )
        assert (
            first_duplicates_lf.collect_schema()[AWPClean.establishment_id] == pl.String
        )
        assert (
            second_duplicates_lf.collect_schema()[AWPClean.establishment_id]
            == job.CategoricalColumnTypes.EstablishmentCatType
        )
        cast_date_strings_to_dates_mock.assert_called_once()
        column_to_date_mock.assert_called_once()
        create_clean_main_service_id_column_mock.assert_called_once()
        build_labels_lf_mock.assert_called_once_with(
            {
                job.AWPClean.establishment_type: job.ESTABLISHMENT_TYPE_CODE_TO_LABEL,
                job.AWPClean.parent_permission: job.PARENT_PERMISSION_CODE_TO_LABEL,
                job.AWPClean.is_parent: job.IS_PARENT_CODE_TO_LABEL,
                job.AWPClean.main_service_id: job.MAIN_SERVICE_ID_CODE_TO_LABEL,
                job.AWPClean.registration_type: job.REGISTRATION_TYPE_CODE_TO_LABEL,
            }
        )
        apply_categorical_labels_mock.assert_called_once()
        create_purge_date_columns_mock.assert_called_once()
        remove_rows_with_duplicate_location_ids_mock.assert_called_once()
        discover_combined_schema_mock.assert_called_once_with(self.WORKPLACE_SOURCE)
        assert is_slv_job_role_column_mock.call_count == 2
        merge_legacy_job_role_columns_mock.assert_called_once_with(
            ANY, job.legacy_job_roles_dict
        )

        assert sink_to_parquet_mock.call_count == 2
        sink_to_parquet_mock.assert_has_calls(
            [
                call(ANY, output_path=self.SFC_INTERNAL_DESTINATION),
                call(ANY, output_path=self.CLEANED_WORKPLACE_DESTINATION),
            ]
        )

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.wUtils.merge_legacy_job_role_columns")
    @patch(f"{PATCH_PATH}.wUtils.null_slv_job_roles_when_not_known")
    @patch(f"{PATCH_PATH}.expr.is_slv_job_role_column")
    @patch(f"{PATCH_PATH}.utils.discover_combined_schema")
    @patch(f"{PATCH_PATH}.wUtils.remove_rows_with_duplicate_location_ids")
    @patch(f"{PATCH_PATH}.wUtils.create_purge_date_columns")
    @patch(f"{PATCH_PATH}.cUtils.apply_categorical_labels")
    @patch(f"{PATCH_PATH}.wUtils.create_clean_main_service_id_column")
    @patch(f"{PATCH_PATH}.cUtils.build_labels_lf")
    @patch(f"{PATCH_PATH}.cUtils.column_to_date")
    @patch(f"{PATCH_PATH}.cUtils.cast_date_strings_to_dates")
    @patch(f"{PATCH_PATH}.wUtils.null_duplicate_establishment_numeric_data")
    @patch(f"{PATCH_PATH}.wUtils.exclude_test_accounts_filter")
    @patch(f"{PATCH_PATH}.wUtils.recheck_duplicate_establishments")
    @patch(f"{PATCH_PATH}.wUtils.apply_data_corrections")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_main_bounds_total_staff_and_worker_records_to_new_columns(
        self,
        scan_parquet_mock: Mock,
        apply_data_corrections_mock: Mock,
        recheck_duplicate_establishments_mock: Mock,
        exclude_test_accounts_filter_mock: Mock,
        null_duplicate_establishment_numeric_data_mock: Mock,
        cast_date_strings_to_dates_mock: Mock,
        column_to_date_mock: Mock,
        build_labels_lf_mock: Mock,
        create_clean_main_service_id_column_mock: Mock,
        apply_categorical_labels_mock: Mock,
        create_purge_date_columns_mock: Mock,
        remove_rows_with_duplicate_location_ids_mock: Mock,
        discover_combined_schema_mock: Mock,
        is_slv_job_role_column_mock: Mock,
        null_slv_job_roles_when_not_known_mock: Mock,
        merge_legacy_job_role_columns_mock: Mock,
        sink_to_parquet_mock: Mock,
    ):
        recheck_duplicate_establishments_mock.return_value = pl.LazyFrame(
            schema={AWPClean.establishment_id: pl.String}
        )
        discover_combined_schema_mock.return_value = {
            "jr09emp": pl.String,
            AWPClean.establishment_id: pl.String,
        }
        null_slv_job_roles_when_not_known_mock.return_value = pl.LazyFrame(
            {
                AWPClean.total_staff: [0, 1, 5, None],
                AWPClean.worker_records: [1, 0, None, 2],
            }
        )

        job.main(
            self.WORKPLACE_SOURCE,
            self.CLEANED_WORKPLACE_DESTINATION,
            self.SFC_INTERNAL_DESTINATION,
        )

        returned_df = merge_legacy_job_role_columns_mock.call_args.args[0].collect()
        assert returned_df.to_dict(as_series=False) == {
            AWPClean.total_staff: [0, 1, 5, None],
            AWPClean.worker_records: [1, 0, None, 2],
            f"{AWPClean.total_staff}_bounded": [None, 1, 5, None],
            f"{AWPClean.worker_records}_bounded": [1, None, None, 2],
        }


class TestMinBound:
    def test_min_bound_is_one(self):
        assert job.MIN_BOUND == 1


class TestLegacyJobRolesDict:
    def test_dict_has_expected_contents(self):
        expected_dict = {
            "27": ["22"],
            "40": ["41"],
            "42": ["12", "13", "14", "18", "19", "20", "21"],
        }

        assert job.legacy_job_roles_dict == expected_dict
