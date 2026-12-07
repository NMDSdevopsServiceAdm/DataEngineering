from unittest.mock import Mock, call, patch

import polars as pl
import polars.testing as pl_testing
import pytest

import projects._02_sfc_internal._01_cqc_ratings.fargate.flatten_cqc_ratings as job
from projects._02_sfc_internal.unittest_data.polars_sfc_test_file_data import (
    FlattenCQCRatings as Data,
)
from projects._02_sfc_internal.unittest_data.polars_sfc_test_file_schemas import (
    FlattenCQCRatings as Schemas,
)


PATCH_PATH = "projects._02_sfc_internal._01_cqc_ratings.fargate.flatten_cqc_ratings"


class TestMain:
    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.rUtils.create_benchmark_ratings_dataset")
    @patch(f"{PATCH_PATH}.rUtils.join_establishment_ids")
    @patch(f"{PATCH_PATH}.rUtils.filter_to_first_import_of_most_recent_month")
    @patch(f"{PATCH_PATH}.rUtils.add_good_and_outstanding_flag_column")
    @patch(f"{PATCH_PATH}.rUtils.add_location_id_hash")
    @patch(f"{PATCH_PATH}.rUtils.create_standard_ratings_dataset")
    @patch(f"{PATCH_PATH}.rUtils.raise_on_unknown_ratings")
    @patch(f"{PATCH_PATH}.rUtils.add_numerical_ratings")
    @patch(f"{PATCH_PATH}.rUtils.add_latest_rating_flag_column")
    @patch(f"{PATCH_PATH}.rUtils.remove_blank_and_duplicate_rows")
    @patch(f"{PATCH_PATH}.rUtils.recode_unknown_codes_to_null")
    @patch(f"{PATCH_PATH}.pl.concat")
    @patch(f"{PATCH_PATH}.rUtils.prepare_assessment_ratings")
    @patch(f"{PATCH_PATH}.rUtils.prepare_historic_ratings")
    @patch(f"{PATCH_PATH}.rUtils.prepare_current_ratings")
    @patch(f"{PATCH_PATH}.rUtils.keep_latest_per_key")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_main_passes_each_stage_output_to_the_next(
        self,
        scan_parquet_mock: Mock,
        keep_latest_per_key_mock: Mock,
        prepare_current_ratings_mock: Mock,
        prepare_historic_ratings_mock: Mock,
        prepare_assessment_ratings_mock: Mock,
        concat_mock: Mock,
        recode_unknown_codes_to_null_mock: Mock,
        remove_blank_and_duplicate_rows_mock: Mock,
        add_latest_rating_flag_column_mock: Mock,
        add_numerical_ratings_mock: Mock,
        raise_on_unknown_ratings_mock: Mock,
        create_standard_ratings_dataset_mock: Mock,
        add_location_id_hash_mock: Mock,
        add_good_and_outstanding_flag_column_mock: Mock,
        filter_to_first_import_of_most_recent_month_mock: Mock,
        join_establishment_ids_mock: Mock,
        create_benchmark_ratings_dataset_mock: Mock,
        sink_to_parquet_mock: Mock,
    ):
        snapshot_lf_mock, delta_lf_mock, ascwds_lf_mock = Mock(), Mock(), Mock()
        scan_parquet_mock.side_effect = [
            snapshot_lf_mock,
            delta_lf_mock,
            ascwds_lf_mock,
        ]

        job.main(
            "snapshot_source/",
            "delta_source/",
            "ascwds_source/",
            "ratings_dest/",
            "benchmark_dest/",
        )

        assert scan_parquet_mock.call_args_list == [
            call("snapshot_source/", selected_columns=job.SNAPSHOT_COLUMNS_TO_IMPORT),
            call("delta_source/", selected_columns=job.DELTA_COLUMNS_TO_IMPORT),
            call(
                "ascwds_source/",
                selected_columns=job.ASCWDS_WORKPLACE_COLUMNS_TO_IMPORT,
            ),
        ]

        snapshot_filter_mock = snapshot_lf_mock.filter
        snapshot_filter_mock.assert_called_once()
        assert snapshot_filter_mock.call_args.args[0].meta.eq(
            pl.col(job.CQCL.type) == job.LocationType.social_care_identifier
        )
        keep_latest_per_key_mock.assert_called_once_with(
            delta_lf_mock, job.CQCL.location_id, job.Keys.import_date
        )
        snapshot_filter_mock.return_value.join.assert_called_once_with(
            keep_latest_per_key_mock.return_value,
            on=job.CQCL.location_id,
            how="left",
        )
        cqc_ratings_lf_mock = snapshot_filter_mock.return_value.join.return_value

        prepare_current_ratings_mock.assert_called_once_with(cqc_ratings_lf_mock)
        prepare_historic_ratings_mock.assert_called_once_with(cqc_ratings_lf_mock)
        prepare_assessment_ratings_mock.assert_called_once_with(cqc_ratings_lf_mock)
        concat_mock.assert_called_once_with(
            [
                prepare_current_ratings_mock.return_value,
                prepare_historic_ratings_mock.return_value,
                prepare_assessment_ratings_mock.return_value,
            ],
            how="diagonal",
        )
        recode_unknown_codes_to_null_mock.assert_called_once_with(
            concat_mock.return_value
        )
        remove_blank_and_duplicate_rows_mock.assert_called_once_with(
            recode_unknown_codes_to_null_mock.return_value
        )
        add_latest_rating_flag_column_mock.assert_called_once_with(
            remove_blank_and_duplicate_rows_mock.return_value
        )
        add_numerical_ratings_mock.assert_called_once_with(
            add_latest_rating_flag_column_mock.return_value
        )
        collected_ratings_mock = add_numerical_ratings_mock.return_value.collect
        collected_ratings_mock.assert_called_once_with()
        ratings_lf_mock = collected_ratings_mock.return_value.lazy.return_value
        raise_on_unknown_ratings_mock.assert_called_once_with(ratings_lf_mock)

        create_standard_ratings_dataset_mock.assert_called_once_with(ratings_lf_mock)
        add_location_id_hash_mock.assert_called_once_with(
            create_standard_ratings_dataset_mock.return_value
        )

        ratings_lf_mock.filter.assert_called_once()
        assert ratings_lf_mock.filter.call_args.args[0].meta.eq(
            (
                pl.col(job.CQCRatings.current_or_historic)
                == job.CQCCurrentOrHistoricValues.current
            )
            & (
                pl.col(job.CQCL.registration_status)
                == job.RegistrationStatus.registered
            )
        )
        add_good_and_outstanding_flag_column_mock.assert_called_once_with(
            ratings_lf_mock.filter.return_value
        )
        filter_to_first_import_of_most_recent_month_mock.assert_called_once_with(
            ascwds_lf_mock
        )
        join_establishment_ids_mock.assert_called_once_with(
            add_good_and_outstanding_flag_column_mock.return_value,
            filter_to_first_import_of_most_recent_month_mock.return_value,
        )
        create_benchmark_ratings_dataset_mock.assert_called_once_with(
            join_establishment_ids_mock.return_value
        )

        assert sink_to_parquet_mock.call_args_list == [
            call(add_location_id_hash_mock.return_value, "ratings_dest/"),
            call(create_benchmark_ratings_dataset_mock.return_value, "benchmark_dest/"),
        ]

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_sinks_standard_and_benchmark_ratings_to_their_destinations(
        self, scan_parquet_mock: Mock, sink_to_parquet_mock: Mock
    ):
        scan_parquet_mock.side_effect = [
            pl.LazyFrame(
                Data.main_snapshot_rows,
                schema=Schemas.main_snapshot_schema,
                orient="row",
            ),
            pl.LazyFrame(
                Data.main_delta_rows, schema=Schemas.main_delta_schema, orient="row"
            ),
            pl.LazyFrame(
                Data.main_ascwds_workplace_rows,
                schema=Schemas.main_ascwds_workplace_schema,
                orient="row",
            ),
        ]

        job.main(
            "snapshot_source/",
            "delta_source/",
            "ascwds_source/",
            "ratings_dest/",
            "benchmark_dest/",
        )

        scanned_sources = [c.args[0] for c in scan_parquet_mock.call_args_list]
        assert scanned_sources == [
            "snapshot_source/",
            "delta_source/",
            "ascwds_source/",
        ]

        sinks = {c.args[1]: c.args[0] for c in sink_to_parquet_mock.call_args_list}
        assert set(sinks) == {"ratings_dest/", "benchmark_dest/"}

        expected_ratings_lf = pl.LazyFrame(
            Data.expected_main_standard_rows,
            schema=Schemas.expected_main_standard_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(
            expected_ratings_lf, sinks["ratings_dest/"], check_row_order=False
        )

        expected_benchmark_lf = pl.LazyFrame(
            Data.expected_main_benchmark_rows,
            schema=Schemas.expected_create_benchmark_ratings_dataset_schema,
            orient="row",
        )
        pl_testing.assert_frame_equal(
            expected_benchmark_lf, sinks["benchmark_dest/"], check_row_order=False
        )

    @patch(f"{PATCH_PATH}.utils.sink_to_parquet")
    @patch(f"{PATCH_PATH}.utils.scan_parquet")
    def test_raises_before_sinking_when_rating_label_is_unknown(
        self, scan_parquet_mock: Mock, sink_to_parquet_mock: Mock
    ):
        scan_parquet_mock.side_effect = [
            pl.LazyFrame(
                Data.main_snapshot_rows,
                schema=Schemas.main_snapshot_schema,
                orient="row",
            ),
            pl.LazyFrame(
                Data.main_unknown_rating_delta_rows,
                schema=Schemas.main_delta_schema,
                orient="row",
            ),
            pl.LazyFrame(
                Data.main_ascwds_workplace_rows,
                schema=Schemas.main_ascwds_workplace_schema,
                orient="row",
            ),
        ]

        with pytest.raises(ValueError, match="Excellent"):
            job.main("snapshot/", "delta/", "ascwds/", "ratings/", "benchmark/")

        sink_to_parquet_mock.assert_not_called()
