from unittest.mock import ANY, Mock, patch

import projects._03_independent_cqc._03_starters_leavers_vacancies.fargate._03_impute as job

PATCH_PATH = (
    "projects._03_independent_cqc._03_starters_leavers_vacancies.fargate._03_impute"
)


class TestMain:
    CLEANED_DATA_SOURCE = "some/source"
    IMPUTED_DATA_DESTINATION = "some/destination"

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.add_imputed_rates")
    @patch(f"{PATCH_PATH}.add_rolling_avg_rates")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_main_runs(
        self,
        scan_parquet_mock: Mock,
        add_rolling_avg_rates_mock: Mock,
        add_imputed_rates_mock: Mock,
        sink_to_parquet_mock: Mock,
    ):
        job.main(
            self.CLEANED_DATA_SOURCE,
            self.IMPUTED_DATA_DESTINATION,
        )

        scan_parquet_mock.assert_called_once_with(self.CLEANED_DATA_SOURCE)
        add_rolling_avg_rates_mock.assert_called_once_with(
            scan_parquet_mock.return_value
        )
        add_imputed_rates_mock.assert_called_once_with(
            add_rolling_avg_rates_mock.return_value
        )
        sink_to_parquet_mock.assert_called_once_with(
            lazy_df=add_imputed_rates_mock.return_value,
            output_path=self.IMPUTED_DATA_DESTINATION,
        )
