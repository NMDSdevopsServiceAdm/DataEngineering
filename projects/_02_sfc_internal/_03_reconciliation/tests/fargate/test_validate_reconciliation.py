import re
from unittest.mock import Mock, call, patch

import pytest

import projects._02_sfc_internal._03_reconciliation.fargate.validate_reconciliation as job
from utils.column_names.reconciliation_columns import (
    ReconciliationColumns as ReconColumn,
)
from utils.column_values.categorical_column_values import (
    SingleSubDescription,
    Subject,
)

PATCH_PATH = (
    "projects._02_sfc_internal._03_reconciliation.fargate.validate_reconciliation"
)


NMDS_NAME_DESCRIPTION_SUBJECT = [
    ReconColumn.nmds,
    ReconColumn.name,
    ReconColumn.description,
    ReconColumn.subject,
]
CHECK_METHODS = [
    "col_vals_not_null",
    "rows_distinct",
    "col_vals_in_set",
    "col_vals_regex",
    "row_count_match",
    "col_vals_ge",
    "interrogate",
]


class TestMain:
    @patch(f"{PATCH_PATH}.build_parents_description_pattern", return_value="pattern")
    @patch(f"{PATCH_PATH}.vl.write_reports")
    @patch(f"{PATCH_PATH}.pb.Validate")
    @patch(f"{PATCH_PATH}.utils.read_parquet")
    def test_validation_calls_and_report_writes(
        self,
        mock_read: Mock,
        mock_validate_class: Mock,
        mock_write: Mock,
        _mock_pattern: Mock,
    ):
        validate = mock_validate_class.return_value
        for method in CHECK_METHODS:
            getattr(validate, method).return_value = validate

        job.main("bucket", "s/", "p/", "c/", "s_val/", "p_val/", "c_val/")

        assert [c.args[0] for c in mock_read.call_args_list] == [
            "s3://bucket/s/",
            "s3://bucket/p/",
            "s3://bucket/c/",
        ]
        assert validate.method_calls == [
            # singles and subs
            call.col_vals_not_null(NMDS_NAME_DESCRIPTION_SUBJECT),
            call.rows_distinct([ReconColumn.nmds]),
            call.col_vals_in_set(
                ReconColumn.subject, [Subject.single_sub_subject_value]
            ),
            call.col_vals_in_set(
                ReconColumn.description,
                [
                    SingleSubDescription.single_sub_deregistered_description,
                    SingleSubDescription.single_sub_reg_type_description,
                ],
            ),
            call.interrogate(),
            # parents
            call.col_vals_not_null(NMDS_NAME_DESCRIPTION_SUBJECT),
            call.rows_distinct([ReconColumn.nmds]),
            call.col_vals_in_set(ReconColumn.subject, [Subject.parent_subject_value]),
            call.col_vals_regex(ReconColumn.description, "pattern"),
            call.interrogate(),
            # potentials count
            call.row_count_match(1),
            call.col_vals_ge(ReconColumn.potentials_count, 0),
            call.interrogate(),
        ]
        assert [c.args[1:] for c in mock_write.call_args_list] == [
            ("bucket", "s_val/"),
            ("bucket", "p_val/"),
            ("bucket", "c_val/"),
        ]


class TestBuildParentsDescriptionPattern:
    @pytest.mark.parametrize(
        "description",
        [
            "new_potential_subs: 1-001 ",
            "old_potential_subs: 1-001, 1-002 ",
            "missing_or_incorrect_potential_subs: 1-001 ",
            "new_potential_subs: 1-001 missing_or_incorrect_potential_subs: 1-002 ",
            "new_potential_subs: 1-001 old_potential_subs: 1-002 "
            "missing_or_incorrect_potential_subs: 1-003, 1-004 ",
        ],
    )
    def test_matches_descriptions_the_job_can_write(self, description):
        assert re.fullmatch(job.build_parents_description_pattern(), description)

    @pytest.mark.parametrize(
        "description",
        [
            "",
            " ",
            "new_potential_subs: ",
            "old_potential_subs: 1-001 new_potential_subs: 1-002 ",
            "new_potential_subs: 1-001",
            "other_subs: 1-001 ",
        ],
        ids=[
            "empty",
            "space",
            "no_ids",
            "wrong_order",
            "no_trailing_space",
            "bad_label",
        ],
    )
    def test_rejects_descriptions_the_job_cannot_write(self, description):
        assert not re.fullmatch(job.build_parents_description_pattern(), description)
