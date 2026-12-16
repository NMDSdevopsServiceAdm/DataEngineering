import json

import pointblank as pb
import polars as pl
import polars.testing as pl_testing
import pytest

import projects._03_independent_cqc._01_filled_posts._06_job_role_estimates.fargate.utils.validation_utils as job

STEP_RESULT_FIELDS = [
    "active",
    "i",
    "assertion_type",
    "column",
    "all_passed",
    "n",
    "n_passed",
    "n_failed",
    "warning",
    "error",
    "critical",
]


def has_four_rows(df: pl.DataFrame) -> bool:
    return df.height == 4


def build_validation() -> pb.Validate:
    data = pl.DataFrame(
        {"a": [1, None, 3, 4], "b": [1, 2, 3, 4], "c": [5, 6, None, None]}
    )
    return (
        pb.Validate(
            data=data,
            thresholds=pb.Thresholds(error=1),
            brief=True,
            actions=pb.Actions(warning="step {step}"),
        )
        .col_vals_not_null(columns=["a", "c"])
        .col_vals_gt(columns="b", value=0)
        .col_vals_gt(columns="b", value=2)
        .specially(has_four_rows)
        .col_vals_expr(pl.col("b") < 4)
    )


def step_results(validation: pb.Validate) -> list[dict]:
    return [
        {field: getattr(step, field) for field in STEP_RESULT_FIELDS}
        for step in validation.validation_info
    ]


class TestInterrogateStepwise:
    def test_returns_same_step_results_as_single_interrogate(self):
        expected = build_validation().interrogate()

        returned = job.interrogate_stepwise(build_validation())

        assert step_results(returned) == step_results(expected)

    def test_numbers_steps_by_position_in_full_validation(self):
        returned = job.interrogate_stepwise(build_validation())

        assert [step.i for step in returned.validation_info] == [1, 2, 3, 4, 5, 6]

    def test_keeps_failing_row_extracts(self):
        expected = build_validation().interrogate()

        returned = job.interrogate_stepwise(build_validation())

        for step_number in (1, 3, 4):
            pl_testing.assert_frame_equal(
                returned.get_data_extracts(step_number, frame=True),
                expected.get_data_extracts(step_number, frame=True),
            )

    def test_does_not_keep_table_copy_on_steps(self):
        returned = job.interrogate_stepwise(build_validation())

        assert all(step.tbl_checked is None for step in returned.validation_info)

    def test_sets_run_times_used_by_reports(self):
        returned = job.interrogate_stepwise(build_validation())

        assert returned.time_start is not None
        assert returned.time_end >= returned.time_start

    def test_produces_same_json_report_as_single_interrogate(self):
        timing_fields = {"time_processed", "proc_duration_s"}
        expected = build_validation().interrogate()

        returned = job.interrogate_stepwise(build_validation())

        def without_timing(validation: pb.Validate) -> list[dict]:
            return [
                {k: v for k, v in step.items() if k not in timing_fields}
                for step in json.loads(validation.get_json_report())
            ]

        assert without_timing(returned) == without_timing(expected)

    def test_matches_single_interrogate_when_step_cannot_run(self):
        def build() -> pb.Validate:
            return (
                pb.Validate(data=pl.DataFrame({"a": [1, 2]}), brief=True)
                .col_vals_not_null(columns="a")
                .col_vals_gt(columns="missing_column", value=0)
            )

        expected = build().interrogate()

        returned = job.interrogate_stepwise(build())

        assert step_results(returned) == step_results(expected)
        assert [s.active for s in returned.validation_info] == [True, False]
        assert returned.get_tabular_report() is not None

    def test_does_not_run_steps_defined_as_inactive(self):
        validation = (
            pb.Validate(data=pl.DataFrame({"a": [1, 2]}))
            .col_vals_gt(columns="a", value=0)
            .col_vals_gt(columns="a", value=5, active=False)
        )

        returned = job.interrogate_stepwise(validation)

        assert returned.validation_info[1].n is None

    def test_summary_report_renders(self):
        returned = job.interrogate_stepwise(build_validation())

        assert "step" in returned.get_tabular_report().as_raw_html().lower()

    def test_assert_below_threshold_still_raises_for_failed_steps(self):
        returned = job.interrogate_stepwise(build_validation())

        with pytest.raises(AssertionError):
            returned.assert_below_threshold(level="error")
