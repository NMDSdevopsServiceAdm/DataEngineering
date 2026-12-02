import re
import sys
from itertools import combinations

import pointblank as pb

from polars_utils import utils
from polars_utils.validation import actions as vl
from polars_utils.validation.constants import GLOBAL_ACTIONS, GLOBAL_THRESHOLDS
from utils.column_names.reconciliation_columns import (
    ReconciliationColumns as ReconColumn,
)
from utils.column_values.categorical_column_values import SingleSubDescription


def main(
    bucket_name: str,
    single_and_subs_source_path: str,
    parents_source_path: str,
    potentials_count_source_path: str,
    single_and_subs_reports_path: str,
    parents_reports_path: str,
    potentials_count_reports_path: str,
) -> None:
    """Validates the three reconciliation outputs and writes a report for each.

    The outputs are small manual-review reports, so they are read eagerly.

    Args:
        bucket_name (str): Bucket (name only) holding the datasets and reports.
        single_and_subs_source_path (str): Path of the singles and subs report.
        parents_source_path (str): Path of the parents report.
        potentials_count_source_path (str): Path of the potentials count.
        single_and_subs_reports_path (str): Path to write the singles and subs
            validation reports to.
        parents_reports_path (str): Path to write the parents validation reports to.
        potentials_count_reports_path (str): Path to write the potentials count
            validation reports to.
    """
    single_and_subs_df = utils.read_parquet(
        f"s3://{bucket_name}/{single_and_subs_source_path}"
    )
    parents_df = utils.read_parquet(f"s3://{bucket_name}/{parents_source_path}")
    potentials_count_df = utils.read_parquet(
        f"s3://{bucket_name}/{potentials_count_source_path}"
    )

    single_and_subs_validation = (
        pb.Validate(
            data=single_and_subs_df,
            label=f"Validation of {single_and_subs_source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .col_vals_not_null(
            [
                ReconColumn.nmds,
                ReconColumn.name,
                ReconColumn.description,
                ReconColumn.subject,
            ]
        )
        .rows_distinct()
        .rows_distinct([ReconColumn.nmds])
        .col_vals_in_set(
            ReconColumn.description,
            [
                SingleSubDescription.single_sub_deregistered_description,
                SingleSubDescription.single_sub_reg_type_description,
            ],
        )
        .interrogate()
    )
    vl.write_reports(
        single_and_subs_validation, bucket_name, single_and_subs_reports_path
    )

    parents_validation = (
        pb.Validate(
            data=parents_df,
            label=f"Validation of {parents_source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .col_vals_not_null(
            [
                ReconColumn.nmds,
                ReconColumn.name,
                ReconColumn.description,
                ReconColumn.subject,
            ]
        )
        .rows_distinct()
        .rows_distinct([ReconColumn.nmds])
        .col_vals_regex(ReconColumn.description, build_parents_description_pattern())
        .interrogate()
    )
    vl.write_reports(parents_validation, bucket_name, parents_reports_path)

    potentials_count_validation = (
        pb.Validate(
            data=potentials_count_df,
            label=f"Validation of {potentials_count_source_path}",
            thresholds=GLOBAL_THRESHOLDS,
            brief=True,
            actions=GLOBAL_ACTIONS,
        )
        .row_count_match(1)
        .col_vals_ge(ReconColumn.potentials_count, 0)
        .interrogate()
    )
    vl.write_reports(
        potentials_count_validation, bucket_name, potentials_count_reports_path
    )


def build_parents_description_pattern() -> str:
    """Builds a regex matching every Description the parents report can contain.

    A Description is one or more of the new, old and missing-or-incorrect segments,
    in that order. Each segment is a label followed by comma-separated NMDS IDs, and
    is followed by a single space.

    Returns:
        str: A full-match regex with one alternative per segment combination.
    """
    segment_labels = [
        ReconColumn.new_potential_subs,
        ReconColumn.old_potential_subs,
        ReconColumn.missing_or_incorrect_potential_subs,
    ]
    nmds_id = r"[^\s,]+"
    segments = [
        rf"{re.escape(label)}: {nmds_id}(?:, {nmds_id})* " for label in segment_labels
    ]
    alternatives = [
        "".join(combination)
        for size in range(1, len(segments) + 1)
        for combination in combinations(segments, size)
    ]
    return f"^(?:{'|'.join(alternatives)})$"


if __name__ == "__main__":
    print(f"Validation script called with parameters: {sys.argv}")

    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source datasets and validation reports"),
        (
            "--single_and_subs_source_path",
            "The filepath of the singles and subs reconciliation report",
        ),
        (
            "--parents_source_path",
            "The filepath of the parents reconciliation report",
        ),
        (
            "--potentials_count_source_path",
            "The filepath of the potentials count",
        ),
        (
            "--single_and_subs_reports_path",
            "The filepath to output the singles and subs validation reports",
        ),
        (
            "--parents_reports_path",
            "The filepath to output the parents validation reports",
        ),
        (
            "--potentials_count_reports_path",
            "The filepath to output the potentials count validation reports",
        ),
    )
    print("Starting validation for reconciliation outputs")

    main(
        args.bucket_name,
        args.single_and_subs_source_path,
        args.parents_source_path,
        args.potentials_count_source_path,
        args.single_and_subs_reports_path,
        args.parents_reports_path,
        args.potentials_count_reports_path,
    )
    print("Validation of reconciliation outputs complete")
