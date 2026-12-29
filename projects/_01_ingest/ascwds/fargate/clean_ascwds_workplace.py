import polars as pl
import polars.selectors as cs

from polars_utils import cleaning_utils as cUtils
from polars_utils import expressions as expr
from polars_utils import utils
from polars_utils.column_types import CategoricalColumnTypes
from projects._01_ingest.ascwds.fargate.utils import clean_workplace_utils as wUtils
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)
from utils.column_values.ascwds_labelled_vocab import (
    ESTABLISHMENT_TYPE_CODE_TO_LABEL,
    IS_PARENT_CODE_TO_LABEL,
    MAIN_SERVICE_ID_CODE_TO_LABEL,
    PARENT_PERMISSION_CODE_TO_LABEL,
    REGISTRATION_TYPE_CODE_TO_LABEL,
)

INT_COLUMNS: list[str] = [
    AWPClean.total_staff,
    AWPClean.worker_records,
    AWPClean.total_starters,
    AWPClean.total_leavers,
    AWPClean.total_vacancies,
]

WORKPLACE_SCHEMA = {
    AWPClean.organisation_id: pl.String,
    AWPClean.period: pl.String,
    AWPClean.establishment_id: pl.String,
    AWPClean.establishment_id_from_nmds: pl.String,
    AWPClean.parent_id: pl.String,
    AWPClean.nmds_id: pl.String,
    AWPClean.establishment_created_date: pl.String,
    AWPClean.establishment_updated_date: pl.String,
    AWPClean.master_update_date: pl.String,
    AWPClean.last_logged_in: pl.String,
    AWPClean.la_permission: pl.String,
    AWPClean.is_bulk_uploader: pl.String,
    AWPClean.is_parent: pl.String,
    AWPClean.parent_permission: pl.String,
    AWPClean.registration_type: pl.String,
    AWPClean.provider_id: pl.String,
    AWPClean.location_id: pl.String,
    AWPClean.establishment_type: pl.String,
    AWPClean.establishment_name: pl.String,
    AWPClean.address: pl.String,
    AWPClean.postcode: pl.String,
    AWPClean.region_id: pl.String,
    AWPClean.total_staff: pl.String,
    AWPClean.worker_records: pl.String,
    AWPClean.total_starters: pl.String,
    AWPClean.total_leavers: pl.String,
    AWPClean.total_vacancies: pl.String,
    AWPClean.main_service_id: pl.String,
    AWPClean.version: pl.String,
    AWPClean.import_date: pl.String,
}

SFC_INTERNAL_COLUMNS = [
    AWPClean.ascwds_workplace_import_date,
    AWPClean.establishment_id,
    AWPClean.nmds_id,
    AWPClean.master_update_date,
    AWPClean.master_update_date_org,
    AWPClean.establishment_created_date,
    AWPClean.is_parent,
    AWPClean.parent_id,
    AWPClean.organisation_id,
    AWPClean.parent_permission,
    AWPClean.establishment_type,
    AWPClean.registration_type,
    AWPClean.location_id,
    AWPClean.main_service_id,
    AWPClean.establishment_name,
    AWPClean.region_id,
    AWPClean.total_staff,
    AWPClean.worker_records,
    AWPClean.last_logged_in_date,
    AWPClean.la_permission,
    AWPClean.workplace_last_active_date,
    AWPClean.purge_date,
]

columns_to_apply_labels = [
    AWPClean.establishment_type,
    AWPClean.parent_permission,
    AWPClean.is_parent,
    AWPClean.main_service_id,
    AWPClean.registration_type,
]

legacy_job_roles_dict = {
    "27": ["22"],
    "40": ["41"],
    "42": ["12", "13", "14", "18", "19", "20", "21"],
}


def main(
    workplace_source: str,
    cleaned_workplace_destination: str,
    ascwds_for_sfc_internal_destination: str,
) -> None:
    """
    Clean raw AWS-WDS data.

    Args:
        workplace_source (str): path to the raw ASC-WDS workplace data
        cleaned_workplace_destination (str): destination for cleaned ASC-WDS
            workplace output
        ascwds_for_sfc_internal_destination (str): destination for ASC-WDS data
            for SFC internal pipeline use
    """
    lf = utils.scan_parquet(workplace_source, schema=WORKPLACE_SCHEMA).select(
        WORKPLACE_SCHEMA.keys()
    )

    lf = wUtils.apply_data_corrections(lf)

    lf = lf.filter(wUtils.exclude_test_accounts_filter())

    still_matching_duplicates_lf = wUtils.recheck_duplicate_establishments(lf)
    lf = wUtils.null_duplicate_establishment_numeric_data(
        lf, still_matching_duplicates_lf
    )

    lf = lf.rename({AWPClean.last_logged_in: AWPClean.last_logged_in_date})

    lf = cUtils.cast_date_strings_to_dates(lf)

    lf = cUtils.column_to_date(
        lf, AWPClean.import_date, AWPClean.ascwds_workplace_import_date
    )

    data_labels_lf = cUtils.build_labels_lf(
        {
            AWPClean.establishment_type: ESTABLISHMENT_TYPE_CODE_TO_LABEL,
            AWPClean.parent_permission: PARENT_PERMISSION_CODE_TO_LABEL,
            AWPClean.is_parent: IS_PARENT_CODE_TO_LABEL,
            AWPClean.main_service_id: MAIN_SERVICE_ID_CODE_TO_LABEL,
            AWPClean.registration_type: REGISTRATION_TYPE_CODE_TO_LABEL,
        }
    )

    lf = cUtils.apply_categorical_labels(
        lf,
        data_labels_lf,
        columns_to_apply_labels,
        add_as_new_column=False,
    )

    lf = wUtils.create_clean_main_service_id_column(lf)

    # Cast to Categorical/Enum here so it's saved in the output parquet file.
    lf = lf.with_columns(
        pl.col(AWPClean.organisation_id).cast(
            CategoricalColumnTypes.OrganisationIdCatType
        ),
        pl.col(AWPClean.establishment_id).cast(
            CategoricalColumnTypes.EstablishmentCatType
        ),
        pl.col(AWPClean.location_id).cast(CategoricalColumnTypes.LocationCatType),
        pl.col(AWPClean.region_id).cast(CategoricalColumnTypes.RegionIdCatType),
        pl.col(AWPClean.establishment_type).cast(
            CategoricalColumnTypes.EstablishmentTypeCatType
        ),
        pl.col(AWPClean.registration_type).cast(
            CategoricalColumnTypes.RegistrationTypeCatType
        ),
        pl.col(AWPClean.main_service_id).cast(
            CategoricalColumnTypes.MainServiceIdCatType
        ),
        pl.col(AWPClean.main_service_id_clean).cast(
            CategoricalColumnTypes.MainServiceIdCatType
        ),
        pl.col(AWPClean.la_permission).cast(CategoricalColumnTypes.LaPermissionCatType),
        pl.col(AWPClean.is_bulk_uploader).cast(
            CategoricalColumnTypes.IsBulkUploaderCatType
        ),
        pl.col(AWPClean.is_parent).cast(CategoricalColumnTypes.IsParentCatType),
        pl.col(AWPClean.parent_permission).cast(
            CategoricalColumnTypes.ParentPermissionCatType
        ),
    )

    still_matching_duplicates_lf = still_matching_duplicates_lf.with_columns(
        pl.col(AWPClean.establishment_id).cast(
            CategoricalColumnTypes.EstablishmentCatType
        )
    )

    lf = wUtils.create_purge_date_columns(lf)

    # The LazyFrame is split into two at this point:
    # - SfC internal pipeline (includes workplaces exceeding their purge date)
    # - Cleaned ASC-WDS workplace data (filtered to workplaces last *amended* on or after the purge date)

    # SfC Internal pipeline
    sfc_internal_lf = lf.select(SFC_INTERNAL_COLUMNS)

    utils.sink_to_parquet(
        sfc_internal_lf, output_path=ascwds_for_sfc_internal_destination
    )

    # Cleaned ASC-WDS workplace data
    workplace_lf = lf.filter(
        pl.col(AWPClean.data_last_amended_date) >= pl.col(AWPClean.purge_date)
    )

    workplace_lf = wUtils.remove_rows_with_duplicate_location_ids(workplace_lf)

    combined_schema = utils.discover_combined_schema(workplace_source)
    slv_lf = utils.scan_parquet(workplace_source, schema=combined_schema).select(
        *[AWPClean.establishment_id, AWPClean.import_date],
        expr.is_slv_job_role_column(),
        expr.is_job_role_employees_column(),
    )

    # Personal assistant data was collected in the ASC-WDS up to Oct 2017.
    # This role has a dedicated survey, therefore ASC-WDS data is not required.
    slv_lf = slv_lf.drop(cs.starts_with("jr33"))

    slv_lf = slv_lf.with_columns(
        pl.col(AWPClean.import_date).cast(pl.String),
        pl.col(AWPClean.establishment_id).cast(
            CategoricalColumnTypes.EstablishmentCatType
        ),
    )

    workplace_lf = workplace_lf.join(
        slv_lf, on=[AWPClean.establishment_id, AWPClean.import_date], how="left"
    )

    workplace_lf = workplace_lf.with_columns(
        pl.col(INT_COLUMNS).cast(pl.Int32, strict=False),
        expr.is_slv_job_role_column().cast(pl.Int32, strict=False),
        expr.is_job_role_employees_column().cast(pl.Int32, strict=False),
    )

    workplace_lf = wUtils.recode_slv_job_roles_to_zero(workplace_lf)

    workplace_lf = wUtils.null_duplicate_establishment_numeric_data(
        workplace_lf, still_matching_duplicates_lf
    )

    workplace_lf = wUtils.null_slv_job_roles_when_not_known(workplace_lf)

    columns_to_bound = [AWPClean.total_staff, AWPClean.worker_records]
    min_bound = 1

    workplace_lf = workplace_lf.with_columns(
        expr.null_outside_bounds(columns_to_bound, lower=min_bound)
        .cast(pl.Int16)
        .name.suffix("_bounded")
    )

    workplace_lf = wUtils.merge_legacy_job_role_columns(
        workplace_lf, legacy_job_roles_dict
    )

    utils.sink_to_parquet(workplace_lf, output_path=cleaned_workplace_destination)


if __name__ == "__main__":
    args = utils.get_args(
        (
            "--workplace_source",
            "Source s3 directory for raw ASC-WDS workplace data",
        ),
        (
            "--cleaned_workplace_destination",
            "Destination s3 directory for cleaned ASC-WDS workplace output",
        ),
        (
            "--ascwds_for_sfc_internal_destination",
            "Destination s3 directory for ASC-WDS data for SFC internal pipeline use",
        ),
    )
    main(
        workplace_source=args.workplace_source,
        cleaned_workplace_destination=args.cleaned_workplace_destination,
        ascwds_for_sfc_internal_destination=args.ascwds_for_sfc_internal_destination,
    )
