import unittest
from unittest.mock import ANY, Mock, patch

import polars as pl

import projects._01_ingest.cqc_api.fargate.cqc_providers_4_full_clean as job
from polars_utils.column_types import CategoricalColumnTypes
from utils.column_names.cleaned_data_files.cqc_provider_cleaned import (
    CqcProviderCleanedColumns as CQCPClean,
)
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys

PATCH_PATH = "projects._01_ingest.cqc_api.fargate.cqc_providers_4_full_clean"


class CqcProvidersFullCleanTests(unittest.TestCase):
    TEST_FLATTENED_SOURCE = "some/cqc/source"
    TEST_CLEAN_DESTINATION = "some/reg/destination"
    TEST_DEREG_DESTINATION = "some/reg/destination"
    TEST_MANUAL_POSTCODE_CORRETIONS_SOURCE = "some/ons/source"

    mock_cqc_providers_data = Mock(name="cqc_providers_data")

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.column_to_date")
    @patch(f"{PATCH_PATH}.utils.scan_parquet", return_value=mock_cqc_providers_data)
    def test_main_runs_successfully(
        self,
        scan_parquet_mock: Mock,
        column_to_date_mock: Mock,
        sink_to_parquet_mock: Mock,
    ):
        job.main(self.TEST_FLATTENED_SOURCE, self.TEST_CLEAN_DESTINATION)

        scan_parquet_mock.assert_called_once_with(
            self.TEST_FLATTENED_SOURCE,
            schema=job.POLARS_PROVIDER_SCHEMA,
            selected_columns=job.cqc_provider_cols_to_import,
        )
        column_to_date_mock.assert_called_once()
        sink_to_parquet_mock.assert_called_once_with(ANY, self.TEST_CLEAN_DESTINATION)


class TestMainOutputTypes:
    def test_writes_provider_id_as_provider_categorical(self):
        input_lf = pl.LazyFrame(
            {
                CQCPClean.provider_id: ["1-1"],
                CQCPClean.type: ["Provider"],
                CQCPClean.registration_status: ["Registered"],
                Keys.import_date: ["20240101"],
            }
        )

        with (
            patch(f"{PATCH_PATH}.utils.scan_parquet", return_value=input_lf),
            patch(f"{PATCH_PATH}.utils.sink_to_parquet") as sink_to_parquet_mock,
        ):
            job.main("some/source", "some/destination")

        written_lf = sink_to_parquet_mock.call_args.args[0]
        assert (
            written_lf.collect_schema()[CQCPClean.provider_id]
            == CategoricalColumnTypes.ProviderCatType
        )
