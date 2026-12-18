import polars as pl

from polars_utils import utils
from polars_utils.filtering_utils import lookback_cap_filter_expr
from projects._03_independent_cqc._01_filled_posts._06_job_role_estimates.fargate.utils.merge_utils import (
    join_estimates_to_ascwds,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC

# Set streaming chunk size for memory management - each thread (per CPU core) will load
# in a chunk of this size.
pl.Config.set_streaming_chunk_size(50000)

metadata_columns = [
    IndCQC.name,
    IndCQC.provider_id,
    IndCQC.brand_id,
    IndCQC.services_offered,
    IndCQC.primary_service_type_second_level,
    IndCQC.care_home,
    IndCQC.dormancy,
    IndCQC.number_of_beds,
    IndCQC.imputed_registration_date,
    IndCQC.ascwds_workplace_import_date,
    IndCQC.establishment_id,
    IndCQC.organisation_id,
    IndCQC.worker_records_bounded,
    IndCQC.ascwds_filled_posts_dedup_clean,
    IndCQC.ascwds_pir_merged,
    IndCQC.ascwds_filtering_rule,
    IndCQC.current_ons_import_date,
    IndCQC.current_cssr,
    IndCQC.current_region,
    IndCQC.current_icb,
    IndCQC.current_rural_urban_indicator_2011,
    IndCQC.current_lsoa21,
    IndCQC.current_msoa21,
    IndCQC.estimate_filled_posts_source,
    IndCQC.ascwds_filled_posts_source,
    IndCQC.care_home_model,
    IndCQC.imputed_posts_care_home_model,
    IndCQC.imputed_posts_non_res_combined_model,
    IndCQC.non_res_combined_model,
    IndCQC.pir_people_directly_employed_dedup,
    IndCQC.posts_rolling_average_model,
    IndCQC.ct_care_home_total_employed_imputed,
    IndCQC.ct_non_res_care_workers_employed_imputed,
    IndCQC.care_home_status_count,
]
ascwds_columns_to_import = [
    IndCQC.ascwds_worker_import_date,
    IndCQC.establishment_id,
    IndCQC.main_job_role_clean_labelled,
    IndCQC.ascwds_job_role_counts,
]
transformation_columns = [
    IndCQC.location_id,
    IndCQC.cqc_location_import_date,
    IndCQC.establishment_id,
    IndCQC.ascwds_workplace_import_date,
    IndCQC.estimate_filled_posts,
    IndCQC.estimate_filled_posts_source,
    IndCQC.primary_service_type,
    IndCQC.registered_manager_names,
    IndCQC.ascwds_filled_posts_dedup_clean,
]


def main(
    estimates_source: str,
    ascwds_job_role_counts_source: str,
    merged_data_destination: str,
    metadata_destination: str,
) -> None:
    """
    Merges estimates of filled posts data with AWS-WDS data.

    Args:
        estimates_source (str): path to the estimates ind cqc filled posts data
        ascwds_job_role_counts_source (str): path to the prepared ascwds job role counts data
        merged_data_destination (str): destination for merged output
        metadata_destination (str): destination for metadata
    """
    combined_columns = list(dict.fromkeys(transformation_columns + metadata_columns))
    full_estimates_lf = (
        utils.scan_parquet(estimates_source)
        .filter(lookback_cap_filter_expr())
        .select(combined_columns)
        .with_row_index(name=IndCQC.id_per_locationid_import_date)
    )
    estimated_posts_base_lf = full_estimates_lf.select(
        IndCQC.id_per_locationid_import_date, *transformation_columns
    )
    # This will be joined on at the end.
    metadata_lf = full_estimates_lf.select(
        IndCQC.id_per_locationid_import_date, *metadata_columns
    )

    col_name_map = {
        IndCQC.ascwds_worker_import_date: IndCQC.ascwds_workplace_import_date
    }
    ascwds_job_role_counts_lf = (
        utils.scan_parquet(ascwds_job_role_counts_source)
        .select(ascwds_columns_to_import)
        .rename(col_name_map)
    )

    estimated_job_role_posts_lf = join_estimates_to_ascwds(
        estimated_posts_base_lf,
        ascwds_job_role_counts_lf,
    )

    utils.sink_to_parquet(
        lazy_df=estimated_job_role_posts_lf,
        output_path=merged_data_destination,
    )

    utils.sink_to_parquet(
        lazy_df=metadata_lf,
        output_path=metadata_destination,
    )


if __name__ == "__main__":
    args = utils.get_args(
        (
            "--estimates_source",
            "Source s3 directory for estimated ind cqc filled posts data",
        ),
        (
            "--ascwds_job_role_counts_source",
            "Source s3 directory for parquet ASCWDS worker job role counts dataset",
        ),
        (
            "--merged_data_destination",
            "Destination s3 directory for merged data",
        ),
        ("--metadata_destination", "Destination s3 directory for metadata"),
    )
    main(
        estimates_source=args.estimates_source,
        ascwds_job_role_counts_source=args.ascwds_job_role_counts_source,
        merged_data_destination=args.merged_data_destination,
        metadata_destination=args.metadata_destination,
    )
