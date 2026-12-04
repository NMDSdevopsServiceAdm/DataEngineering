from unittest.mock import Mock, call, patch

import polars as pl

import projects._02_sfc_internal._01_cqc_ratings.fargate.validate_flatten_cqc_ratings as job
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_names.validation_table_columns import Validation

PATCH_PATH = (
    "projects._02_sfc_internal._01_cqc_ratings.fargate.validate_flatten_cqc_ratings"
)

RATING_COLUMNS = [
    CQCRatings.overall_rating,
    CQCRatings.safe_rating,
    CQCRatings.well_led_rating,
    CQCRatings.caring_rating,
    CQCRatings.responsive_rating,
    CQCRatings.effective_rating,
]
KEY_QUESTION_VALUE_COLUMNS = [
    CQCRatings.safe_rating_value,
    CQCRatings.well_led_rating_value,
    CQCRatings.caring_rating_value,
    CQCRatings.responsive_rating_value,
    CQCRatings.effective_rating_value,
]
KNOWN_LABELS = ["Outstanding", "Good", "Requires improvement", "Inadequate"]
CHECK_METHODS = [
    "col_vals_not_null",
    "rows_distinct",
    "col_vals_between",
    "col_vals_in_set",
    "col_vals_not_in_set",
    "col_vals_eq",
    "interrogate",
]


class TestMain:
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.pb.Validate")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validates_data_requests_then_benchmarks_writing_each_report(
        self, mock_read: Mock, mock_validate_class: Mock, mock_write: Mock
    ):
        mock_read.return_value = pl.DataFrame({CQCRatings.location_id_hash: ["a" * 20]})
        validate = mock_validate_class.return_value
        for method in CHECK_METHODS:
            getattr(validate, method).return_value = validate

        job.main("bucket", "dr/", "dr_val/", "bm/", "bm_val/")

        assert [c.args[0] for c in mock_read.call_args_list] == [
            "s3://bucket/dr/",
            "s3://bucket/bm/",
        ]
        assert validate.method_calls == [
            # data requests
            call.col_vals_not_null(
                [
                    CQCL.location_id,
                    CQCRatings.location_id_hash,
                    CQCRatings.latest_rating_flag,
                    *KEY_QUESTION_VALUE_COLUMNS,
                    CQCRatings.total_rating_value,
                ]
            ),
            call.rows_distinct(),
            call.col_vals_between(Validation.location_id_hash_length, 20, 20),
            call.col_vals_in_set(RATING_COLUMNS, [*KNOWN_LABELS, None]),
            call.col_vals_between(KEY_QUESTION_VALUE_COLUMNS, 0, 4),
            call.col_vals_between(CQCRatings.total_rating_value, 0, 20),
            call.col_vals_in_set(CQCRatings.latest_rating_flag, [0, 1]),
            call.col_vals_eq(
                Validation.latest_rating_flag_count,
                1,
                pre=job.count_latest_rating_flags_per_location,
                brief="Each location needs exactly one row with latest_rating_flag of 1",
            ),
            call.interrogate(),
            # benchmarks
            call.col_vals_not_null(
                [
                    CQCRatings.benchmarks_location_id,
                    CQCRatings.benchmarks_establishment_id,
                    CQCRatings.benchmarks_overall_rating,
                    CQCRatings.good_or_outstanding_flag,
                ]
            ),
            call.rows_distinct(),
            call.col_vals_in_set(CQCRatings.benchmarks_overall_rating, KNOWN_LABELS),
            call.col_vals_in_set(CQCRatings.good_or_outstanding_flag, [0, 1]),
            call.col_vals_in_set(
                CQCRatings.benchmarks_overall_rating,
                ["Outstanding", "Good"],
                pre=job.filter_to_good_or_outstanding_flagged,
                brief="overall_rating needs to be Outstanding or Good when the good or outstanding flag is 1",
            ),
            call.col_vals_not_in_set(
                CQCRatings.benchmarks_overall_rating,
                ["Outstanding", "Good"],
                pre=job.filter_to_good_or_outstanding_unflagged,
                brief="overall_rating needs to not be Outstanding or Good when the good or outstanding flag is 0",
            ),
            call.interrogate(),
        ]
        assert [c.args[1:] for c in mock_write.call_args_list] == [
            ("bucket", "dr_val/"),
            ("bucket", "bm_val/"),
        ]

    @patch(f"{PATCH_PATH}.validate_benchmark_ratings")
    @patch(f"{PATCH_PATH}.validate_data_requests_ratings")
    def test_skips_benchmarks_when_data_requests_validation_fails(
        self, mock_data_requests: Mock, mock_benchmarks: Mock
    ):
        mock_data_requests.side_effect = AssertionError

        try:
            job.main("bucket", "dr/", "dr_val/", "bm/", "bm_val/")
        except AssertionError:
            pass

        mock_benchmarks.assert_not_called()


class TestCountLatestRatingFlagsPerLocation:
    def test_counts_rows_flagged_one_for_each_location(self):
        df = pl.DataFrame(
            {
                CQCL.location_id: ["1", "1", "1", "2", "2", "3"],
                CQCRatings.latest_rating_flag: [1, 0, 1, 0, 0, 1],
            }
        )

        result = job.count_latest_rating_flags_per_location(df).sort(CQCL.location_id)

        assert result.to_dict(as_series=False) == {
            CQCL.location_id: ["1", "2", "3"],
            Validation.latest_rating_flag_count: [2, 0, 1],
        }


class TestFilterToGoodOrOutstandingFlagged:
    def test_keeps_only_rows_flagged_one(self):
        df = pl.DataFrame(
            {
                CQCRatings.benchmarks_location_id: ["1", "2", "3"],
                CQCRatings.good_or_outstanding_flag: [1, 0, 1],
            }
        )

        result = job.filter_to_good_or_outstanding_flagged(df)

        assert result.get_column(CQCRatings.benchmarks_location_id).to_list() == [
            "1",
            "3",
        ]


class TestFilterToGoodOrOutstandingUnflagged:
    def test_keeps_only_rows_flagged_zero(self):
        df = pl.DataFrame(
            {
                CQCRatings.benchmarks_location_id: ["1", "2", "3"],
                CQCRatings.good_or_outstanding_flag: [1, 0, 0],
            }
        )

        result = job.filter_to_good_or_outstanding_unflagged(df)

        assert result.get_column(CQCRatings.benchmarks_location_id).to_list() == [
            "2",
            "3",
        ]
