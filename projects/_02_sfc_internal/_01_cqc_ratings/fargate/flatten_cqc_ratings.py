import sys

import polars as pl

from polars_utils import utils
from projects._02_sfc_internal._01_cqc_ratings.fargate.utils import utils as rUtils
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings
from utils.column_names.raw_data_files.ascwds_workplace_columns import (
    AscwdsWorkplaceColumns as AWP,
)
from utils.column_names.raw_data_files.ascwds_workplace_columns import (
    PartitionKeys as Keys,
)
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_values.categorical_column_values import (
    CQCCurrentOrHistoricValues,
    LocationType,
    RegistrationStatus,
)

DELTA_COLUMNS_TO_IMPORT = [
    CQCL.location_id,
    Keys.import_date,
    CQCL.current_ratings,
    CQCL.historic_ratings,
    CQCL.assessment,
]

SNAPSHOT_COLUMNS_TO_IMPORT = [
    CQCL.location_id,
    CQCL.registration_status,
    CQCL.type,
]

ASCWDS_WORKPLACE_COLUMNS_TO_IMPORT = [
    Keys.import_date,
    Keys.year,
    Keys.month,
    Keys.day,
    AWP.establishment_id,
    AWP.location_id,
]


def main(
    cqc_full_snapshot_source: str,
    cqc_locations_api_delta_source: str,
    ascwds_workplace_source: str,
    cqc_ratings_destination: str,
    benchmark_ratings_destination: str,
) -> None:
    """Flattens CQC ratings and assessments into standard and benchmark datasets.

    Args:
        cqc_full_snapshot_source (str): Source s3 directory for the latest full
            snapshot of CQC registered and deregistered locations.
        cqc_locations_api_delta_source (str): Source s3 directory for raw CQC
            locations delta data.
        ascwds_workplace_source (str): Source s3 directory for ASC-WDS workplace
            data.
        cqc_ratings_destination (str): Destination s3 directory for the standard CQC
            ratings dataset.
        benchmark_ratings_destination (str): Destination s3 directory for the
            benchmark ratings dataset.
    """
    cqc_snapshot_lf = utils.scan_parquet(
        cqc_full_snapshot_source, selected_columns=SNAPSHOT_COLUMNS_TO_IMPORT
    )
    cqc_snapshot_lf = cqc_snapshot_lf.filter(
        pl.col(CQCL.type) == LocationType.social_care_identifier
    )

    cqc_delta_lf = utils.scan_parquet(
        cqc_locations_api_delta_source, selected_columns=DELTA_COLUMNS_TO_IMPORT
    )
    cqc_delta_lf = rUtils.keep_latest_per_key(
        cqc_delta_lf, CQCL.location_id, Keys.import_date
    )

    cqc_ratings_lf = cqc_snapshot_lf.join(cqc_delta_lf, on=CQCL.location_id, how="left")

    current_ratings_lf = rUtils.prepare_current_ratings(cqc_ratings_lf)
    historic_ratings_lf = rUtils.prepare_historic_ratings(cqc_ratings_lf)
    assessment_ratings_lf = rUtils.prepare_assessment_ratings(cqc_ratings_lf)

    ratings_lf = pl.concat(
        [current_ratings_lf, historic_ratings_lf, assessment_ratings_lf],
        how="diagonal",
    )

    ratings_lf = rUtils.recode_unknown_codes_to_null(ratings_lf)
    ratings_lf = rUtils.remove_blank_and_duplicate_rows(ratings_lf)
    ratings_lf = rUtils.add_latest_rating_flag_column(ratings_lf)
    ratings_lf = rUtils.add_numerical_ratings(ratings_lf)
    # Collected once so the check and both sinks don't each rerun the plan. Only
    # the flattened ratings (~100k rows) are held, not the wide source data.
    ratings_lf = ratings_lf.collect().lazy()
    rUtils.raise_on_unknown_ratings(ratings_lf)

    standard_ratings_lf = rUtils.create_standard_ratings_dataset(ratings_lf)
    standard_ratings_lf = rUtils.add_location_id_hash(standard_ratings_lf)

    # Benchmarks only need current ratings of registered locations.
    benchmark_ratings_lf = ratings_lf.filter(
        (pl.col(CQCRatings.current_or_historic) == CQCCurrentOrHistoricValues.current)
        & (pl.col(CQCL.registration_status) == RegistrationStatus.registered)
    )
    benchmark_ratings_lf = rUtils.add_good_and_outstanding_flag_column(
        benchmark_ratings_lf
    )
    ascwds_workplace_lf = utils.scan_parquet(
        ascwds_workplace_source, selected_columns=ASCWDS_WORKPLACE_COLUMNS_TO_IMPORT
    )
    ascwds_workplace_lf = rUtils.filter_to_first_import_of_most_recent_month(
        ascwds_workplace_lf
    )

    benchmark_ratings_lf = rUtils.join_establishment_ids(
        benchmark_ratings_lf, ascwds_workplace_lf
    )
    benchmark_ratings_lf = rUtils.create_benchmark_ratings_dataset(benchmark_ratings_lf)

    utils.sink_to_parquet(standard_ratings_lf, cqc_ratings_destination)
    utils.sink_to_parquet(benchmark_ratings_lf, benchmark_ratings_destination)


if __name__ == "__main__":
    print("Fargate job 'flatten_cqc_ratings' starting...")
    print(f"Job parameters: {sys.argv}")

    args = utils.get_args(
        (
            "--cqc_full_snapshot_source",
            "Source s3 directory for the latest full snapshot of CQC registered and deregistered locations dataset",
        ),
        (
            "--cqc_locations_api_delta_source",
            "Source s3 directory for raw CQC locations delta dataset",
        ),
        (
            "--ascwds_workplace_source",
            "Source s3 directory for parquet ASCWDS workplace dataset",
        ),
        (
            "--cqc_ratings_destination",
            "Destination s3 directory for cleaned parquet CQC ratings dataset",
        ),
        (
            "--benchmark_ratings_destination",
            "Destination s3 directory for cleaned parquet benchmark ratings dataset",
        ),
    )
    main(
        args.cqc_full_snapshot_source,
        args.cqc_locations_api_delta_source,
        args.ascwds_workplace_source,
        args.cqc_ratings_destination,
        args.benchmark_ratings_destination,
    )

    print("Fargate job 'flatten_cqc_ratings' complete")
