from dataclasses import dataclass

from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerCareHomeCleanColumns as CTCHClean,
)
from utils.column_names.capacity_tracker_columns import (
    CapacityTrackerNonResCleanColumns as CTNRClean,
)
from utils.column_names.cleaned_data_files.ascwds_worker_cleaned import (
    AscwdsWorkerCleanedColumns as AWKClean,
)
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)
from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedColumns as CQCLClean,
)
from utils.column_names.cleaned_data_files.cqc_pir_cleaned import (
    CqcPIRCleanedColumns as CQCPIRClean,
)
from utils.column_names.cleaned_data_files.ons_cleaned import (
    OnsCleanedColumns as ONSClean,
)


@dataclass
class PartitionKeys:
    day: str = "day"
    import_date: str = "import_date"
    month: str = "month"
    year: str = "year"


@dataclass
class ArchivePartitionKeys:
    archive_day: str = "archive_day"
    archive_month: str = "archive_month"
    archive_year: str = "archive_year"
    archive_timestamp: str = "archive_timestamp"


@dataclass
class ArchiveDateRunNumberPartitionKeys:
    archive_date: str = "archive_date"
    run_number: str = "run_number"


@dataclass
class ArchiveRunLogColumns:
    approved: str = "approved"
    archive_date_time: str = "archive_date_time"
    commit_sha: str = "commit_sha"
    locally_checked: str = "locally_checked"
    max_ascwds_workplace_import_date: str = "max_ascwds_workplace_import_date"
    max_cqc_location_import_date: str = "max_cqc_location_import_date"
    max_cqc_pir_import_date: str = "max_cqc_pir_import_date"
    max_ct_care_home_import_date: str = "max_ct_care_home_import_date"
    max_ct_non_res_import_date: str = "max_ct_non_res_import_date"
    max_current_ons_import_date: str = "max_current_ons_import_date"
    promoted: str = "promoted"
    promoted_at: str = "promoted_at"
    reconciled: str = "reconciled"
    reconciled_at: str = "reconciled_at"
    selected_for_publication: str = "selected_for_publication"
    tag: str = "tag"


@dataclass
class IndCqcColumns:
    absolute_residual: str = "absolute_residual"
    activity_count: str = "activity_count"
    activity_count_capped: str = "activity_count_capped"
    ascwds_pir_merged: str = "ascwds_pir_merged"
    ascwds_filled_posts: str = "ascwds_filled_posts"
    ascwds_filled_posts_dedup: str = ascwds_filled_posts + "_deduplicated"
    ascwds_filled_posts_dedup_clean: str = ascwds_filled_posts_dedup + "_clean"
    ascwds_filled_posts_dedup_clean_repeated: str = (
        ascwds_filled_posts_dedup_clean + "_repeated"
    )
    ascwds_filled_posts_source: str = ascwds_filled_posts + "_source"
    ascwds_filtering_rule: str = "ascwds_filtering_rule"
    ascwds_job_role_counts: str = "ascwds_job_role_counts"
    ascwds_job_role_counts_temporary: str = "ascwds_job_role_counts_temporary"
    ascwds_job_role_ratios: str = "ascwds_job_role_ratios"
    ascwds_job_role_ratios_filtered: str = ascwds_job_role_ratios + "_filtered"
    ascwds_job_role_ratios_temporary: str = "ascwds_job_role_ratios_temporary"
    ascwds_job_role_ratios_exploded: str = "ascwds_job_role_ratios_exploded"
    ascwds_job_role_rolling_ratio: str = "ascwds_job_role_rolling_ratio"
    ascwds_job_role_rolling_sum: str = "ascwds_job_role_rolling_sum"
    ascwds_job_role_ratios_merged: str = "ascwds_job_role_ratios_merged"
    ascwds_job_role_ratios_merged_source: str = "ascwds_job_role_ratios_merged_source"
    ascwds_rate_of_change_trendline_model: str = "ascwds_rate_of_change_trendline_model"
    ascwds_worker_import_date: str = AWKClean.ascwds_worker_import_date
    ascwds_workplace_import_date: str = AWPClean.ascwds_workplace_import_date
    average_absolute_residual: str = "average_absolute_residual"
    average_percentage_residual: str = "average_percentage_residual"
    banded_bed_ratio_rolling_average_model: str = (
        "banded_bed_ratio_rolling_average_model"
    )
    brand_id: str = CQCLClean.brand_id
    care_home: str = CQCLClean.care_home
    care_home_model: str = "care_home_model"
    care_home_model_run_id: str = care_home_model + "_run_id"
    care_home_status_count: str = "care_home_status_count"
    combined_ratio_and_filled_posts: str = "combined_ratio_and_filled_posts"
    contemporary_constituency: str = ONSClean.contemporary_constituency
    contemporary_cssr: str = ONSClean.contemporary_cssr
    contemporary_icb: str = ONSClean.contemporary_icb
    contemporary_icb_region: str = ONSClean.contemporary_icb_region
    contemporary_imd_score: str = ONSClean.contemporary_imd_score
    contemporary_latitude: str = ONSClean.contemporary_latitude
    contemporary_longitude: str = ONSClean.contemporary_longitude
    contemporary_lsoa11: str = ONSClean.contemporary_lsoa11
    contemporary_lsoa21: str = ONSClean.contemporary_lsoa21
    contemporary_msoa11: str = ONSClean.contemporary_msoa11
    contemporary_msoa21: str = ONSClean.contemporary_msoa21
    contemporary_ons_import_date: str = ONSClean.contemporary_ons_import_date
    contemporary_region: str = ONSClean.contemporary_region
    contemporary_rural_urban_indicator_2011: str = (
        ONSClean.contemporary_rural_urban_ind_11
    )
    contemporary_sub_icb: str = ONSClean.contemporary_sub_icb
    cqc_location_import_date: str = CQCLClean.cqc_location_import_date
    cqc_location_import_date_indexed: str = (
        CQCLClean.cqc_location_import_date + "_indexed"
    )
    cqc_location_import_date_indexed_cubed: str = (
        cqc_location_import_date_indexed + "_cubed"
    )
    cqc_pir_import_date: str = CQCPIRClean.cqc_pir_import_date
    cqc_sector: str = CQCLClean.cqc_sector
    ct_care_home_filtering_rule: str = "ct_care_home_filtering_rule"
    ct_care_home_import_date: str = CTCHClean.ct_care_home_import_date
    ct_care_home_posts_per_bed_ratio: str = "ct_care_home_posts_per_bed_ratio"
    ct_care_home_total_employed: str = CTCHClean.ct_care_home_total_employed
    ct_care_home_total_employed_cleaned: str = ct_care_home_total_employed + "_cleaned"
    ct_care_home_total_employed_cleaned_provider_sum: str = (
        ct_care_home_total_employed_cleaned + "_provider_sum"
    )
    ct_care_home_total_employed_imputed: str = ct_care_home_total_employed + "_imputed"
    ct_combined_care_home_and_non_res: str = "ct_combined_care_home_and_non_res"
    ct_combined_care_home_and_non_res_rate_of_change_trendline: str = (
        ct_combined_care_home_and_non_res + "_rate_of_change_trendline"
    )
    ct_non_res_all_posts: str = "capacity_tracker_non_res_all_posts"
    ct_non_res_care_workers_employed: str = CTNRClean.cqc_care_workers_employed
    ct_non_res_care_workers_employed_provider_sum: str = (
        ct_non_res_care_workers_employed + "_provider_sum"
    )
    ct_non_res_care_workers_employed_cleaned: str = (
        ct_non_res_care_workers_employed + "_cleaned"
    )
    ct_non_res_care_workers_employed_imputed: str = (
        CTNRClean.cqc_care_workers_employed + "_imputed"
    )
    ct_non_res_filled_post_estimate: str = (
        "capacity_tracker_non_res_filled_post_estimate"
    )
    ct_non_res_filled_post_estimate_source: str = (
        ct_non_res_filled_post_estimate + "_source"
    )
    ct_non_res_filtering_rule: str = "ct_non_res_filtering_rule"
    ct_non_res_import_date: str = CTNRClean.ct_non_res_import_date
    current_constituency: str = ONSClean.current_constituency
    current_cssr: str = ONSClean.current_cssr
    current_icb: str = ONSClean.current_icb
    current_icb_region: str = ONSClean.current_icb_region
    current_imd_score: str = ONSClean.current_imd_score
    current_latitude: str = ONSClean.current_latitude
    current_longitude: str = ONSClean.current_longitude
    current_lsoa11: str = ONSClean.current_lsoa11
    current_lsoa21: str = ONSClean.current_lsoa21
    current_msoa11: str = ONSClean.current_msoa11
    current_msoa21: str = ONSClean.current_msoa21
    current_ons_import_date: str = ONSClean.current_ons_import_date
    current_region: str = ONSClean.current_region
    current_rural_urban_indicator_2011: str = ONSClean.current_rural_urban_ind_11
    current_rural_urban_indicator_2011_for_non_res_model: str = (
        ONSClean.current_rural_urban_ind_11 + "_for_non_res_model"
    )
    current_sub_icb: str = ONSClean.current_sub_icb
    days_between_submissions: str = "days_between_submissions"
    difference_between_estimate_and_cqc_registered_managers: str = (
        "difference_between_estimate_and_cqc_registered_managers"
    )
    difference_between_estimate_filled_posts_and_summed_job_roles: str = (
        "difference_between_estimate_filled_posts_and_summed_job_roles"
    )
    distribution_mean: str = "distribution_mean"
    distribution_standard_deviation: str = "distribution_standard_deviation"
    distribution_kurtosis: str = "distribution_kurtosis"
    distribution_skewness: str = "distribution_skewness"
    dormancy: str = CQCLClean.dormancy
    dormant_date: str = "dormant_date"
    last_dormant_date: str = "last_dormant_date"
    establishment_id: str = AWPClean.establishment_id
    estimate_filled_posts: str = "estimate_filled_posts"
    estimate_filled_posts_by_job_role: str = "estimate_filled_posts_by_job_role"
    estimate_filled_posts_by_job_role_pre_reallocation: str = (
        "estimate_filled_posts_by_job_role_pre_reallocation"
    )
    estimate_filled_posts_by_job_role_unadjusted: str = (
        "estimate_filled_posts_by_job_role_unadjusted"
    )
    estimate_filled_posts_size_group: str = "estimate_filled_posts_size_group"
    estimated_managerial_filled_posts_temp: str = (
        "estimated_managerial_filled_posts_temp"
    )
    estimate_filled_posts_source: str = "estimate_filled_posts_source"
    estimate_source: str = "estimate_source"
    estimate_value: str = "estimate_value"
    expected_filled_posts: str = "expected_filled_posts"
    extrapolation_backwards: str = "extrapolation_backwards"
    extrapolation_forwards: str = "extrapolation_forwards"
    extrapolation_model: str = "extrapolation_model"
    extrapolation_ratio: str = "extrapolation_ratio"
    features: str = "features"
    filled_posts_per_bed_ratio: str = "filled_posts_per_bed_ratio"
    filled_posts_per_bed_ratio_within_std_resids: str = (
        "filled_posts_per_bed_ratio_within_std_resids"
    )
    final_submission_time: str = "final_submission_time"
    first_filled_posts: str = "first_filled_posts"
    first_model_value: str = "first_model_value"
    first_non_null_value: str = "first_non_null_value"
    first_rolling_average: str = "first_rolling_average"
    first_submission_time: str = "first_submission_time"
    has_non_null_value: str = "has_non_null_value"
    id_per_locationid_import_date: str = "id_per_locationid_import_date"
    id_per_locationid_import_date_job_role: str = (
        "id_per_locationid_import_date_job_role"
    )
    imputed_ascwds_job_role_counts: str = "imputed_ascwds_job_role_counts"
    imputed_ascwds_job_role_ratios: str = "imputed_ascwds_job_role_ratios"
    imputed_job_role_ratios_for_trendline: str = "imputed_job_role_ratios_for_trendline"
    imputed_posts_care_home_model: str = "imputed_posts_care_home_model"
    imputed_posts_non_res_combined_model: str = "imputed_posts_non_res_combined_model"
    imputed_filled_post_model: str = "imputed_filled_post_model"
    imputed_filled_posts_per_bed_ratio_model: str = (
        "imputed_filled_posts_per_bed_ratio_model"
    )
    imputed_registration_date: str = CQCLClean.imputed_registration_date
    interpolation_model: str = "interpolation_model"
    job_role_filtering_rule: str = "job_role_filtering_rule"
    last_ascwds_submission: str = "last_ascwds_submission"
    last_filled_posts: str = "last_filled_posts"
    last_pir_submission: str = "last_pir_submission"
    last_rolling_average: str = "last_rolling_average"
    location_id: str = CQCLClean.location_id
    lower_percentile: str = "lower_percentile"
    main_job_group_labelled: str = "main_job_group_labels"
    main_job_role_clean_labelled: str = AWKClean.main_job_role_clean_labelled
    max_filled_posts: str = "max_filled_posts"
    max_filled_posts_per_bed_ratio: str = "max_filled_posts_per_bed_ratio"
    max_residual: str = "max_residual"
    min_filled_posts_per_bed_ratio: str = "min_filled_posts_per_bed_ratio"
    min_residual: str = "min_residual"
    name: str = CQCLClean.name
    next_submission_time: str = "next_submission_time"
    non_res_combined_model: str = "non_res_combined_model"
    non_res_with_dormancy_model: str = "non_res_with_dormancy_model"
    non_res_with_dormancy_model_run_id: str = non_res_with_dormancy_model + "_run_id"
    non_res_without_dormancy_model: str = "non_res_without_dormancy_model"
    non_res_without_dormancy_model_run_id: str = (
        non_res_without_dormancy_model + "_run_id"
    )
    national_percentage_care_worker_filled_posts: str = (
        "national_percentage_care_worker_filled_posts"
    )
    national_percentage_direct_care_filled_posts: str = (
        "national_percentage_direct_care_filled_posts"
    )
    national_percentage_managers_filled_posts: str = (
        "national_percentage_managers_filled_posts"
    )
    national_percentage_regulated_professions_filled_posts: str = (
        "national_percentage_regulated_professions_filled_posts"
    )
    national_percentage_other_filled_posts: str = (
        "national_percentage_other_filled_posts"
    )
    number_of_beds: str = CQCLClean.number_of_beds
    number_of_beds_at_provider: str = "number_of_beds_at_provider"
    number_of_beds_banded: str = "number_of_beds_banded"
    number_of_beds_banded_for_rolling_avg: str = (
        number_of_beds_banded + "_for_rolling_avg"
    )
    number_of_beds_banded_roc: str = number_of_beds_banded + "_for_rate_of_change"
    organisation_id: str = AWPClean.organisation_id
    percentage_of_residuals_within_absolute_value: str = (
        "percentage_of_residuals_within_absolute_value"
    )
    percentage_of_residuals_within_absolute_or_percentage_values: str = (
        "percentage_of_residuals_within_absolute_or_percentage_values"
    )
    percentage_of_residuals_within_percentage_value: str = (
        "percentage_of_residuals_within_percentage_value"
    )
    percentage_of_standardised_residuals_within_limit: str = (
        "percentage_of_standardised_residuals_within_limit"
    )
    percentage_residual: str = "percentage_residual"
    person_family_name: str = CQCLClean.person_family_name
    person_given_name: str = CQCLClean.person_given_name
    person_roles: str = CQCLClean.person_roles
    person_title: str = CQCLClean.person_title
    pir_filled_posts_model: str = "pir_filled_posts_model"
    pir_people_directly_employed_cleaned: str = (
        CQCPIRClean.pir_people_directly_employed_cleaned
    )
    pir_people_directly_employed_dedup: str = (
        CQCPIRClean.pir_people_directly_employed_cleaned + "_deduplicated"
    )
    postcode: str = CQCLClean.postal_code
    posts_rolling_average_model: str = "posts_rolling_average_model"
    prediction: str = "prediction"
    prediction_run_id: str = "prediction_run_id"
    previous_model_value: str = "previous_model_value"
    previous_non_null_value: str = "previous_non_null_value"
    previous_submission_time: str = "previous_submission_time"
    primary_service_type: str = CQCLClean.primary_service_type
    primary_service_type_second_level: str = (
        CQCLClean.primary_service_type + "_second_level"
    )
    proportion_of_days_between_submissions: str = (
        "proportion_of_days_between_submissions"
    )
    proportion_of_model_predictions_within_ten: str = (
        "proportion_of_model_predictions_within_ten"
    )
    proportion_of_model_predictions_within_twenty_five: str = (
        "proportion_of_model_predictions_within_twenty_five"
    )
    proportion_of_non_rm_managerial_estimated_filled_posts_by_role: str = (
        "proportion_of_non_rm_managerial_estimated_filled_posts_by_role"
    )
    proportion_of_time_between_submissions: str = (
        "proportion_of_time_between_submissions"
    )
    provider_id: str = CQCLClean.provider_id
    provider_name: str = CQCLClean.provider_name
    published_job_role_label: str = "published_job_role_label"
    r2: str = "r2"
    registered_manager_count: str = "registered_manager_count"
    registered_manager_names: str = CQCLClean.registered_manager_names
    registration_date: str = CQCLClean.registration_date
    regulated_activities_offered: str = CQCLClean.regulated_activities_offered
    related_location: str = CQCLClean.related_location
    residual: str = "residual"
    residuals_ascwds_filled_posts_clean_dedup_non_res_pir: str = (
        "residuals_ascwds_filled_posts_clean_dedup_non_res_pir"
    )
    residuals_estimate_filled_posts_non_res_pir: str = (
        "residuals_estimate_filled_posts_non_res_pir"
    )
    rmse: str = "rmse"
    service_count: str = "service_count"
    service_count_capped: str = "service_count_capped"
    services_offered: str = CQCLClean.services_offered
    single_period_rate_of_change = "single_period_rate_of_change"
    specialisms_offered: str = CQCLClean.specialisms_offered
    specialism_dementia: str = CQCLClean.specialism_dementia
    specialism_learning_disabilities: str = CQCLClean.specialism_learning_disabilities
    specialism_mental_health: str = CQCLClean.specialism_mental_health
    standardised_residual: str = "standardised_residual"
    submitted_ascwds_data: str = "submitted_ascwds_data"
    sum_non_rm_managerial_estimated_filled_posts: str = (
        "sum_non_rm_managerial_estimated_filled_posts"
    )
    time_between_submissions: str = "time_between_submissions"
    time_registered: str = "time_registered"
    time_registered_capped_at_four_years: str = "time_registered_capped_at_four_years"
    time_since_dormant: str = "time_since_dormant"
    total_staff_bounded: str = AWPClean.total_staff_bounded
    unix_time: str = "unix_time"
    upper_percentile: str = "upper_percentile"
    worker_records_bounded: str = AWPClean.worker_records_bounded


@dataclass
class JobRoleImputeTempColumns:
    """The names of the temporary columns used while imputing ASC-WDS job role ratios."""

    first_known_date: str = "jr_impute_first_known_date"
    last_known_date: str = "jr_impute_last_known_date"
    first_known_value: str = "jr_impute_first_known_value"
    last_known_value: str = "jr_impute_last_known_value"
    previous_known_date: str = "jr_impute_previous_known_date"
    next_known_date: str = "jr_impute_next_known_date"
    ratio_total: str = "jr_impute_ratio_total"
    contributing_rows: str = "jr_impute_contributing_rows"
    unnormalised_ratios: str = "jr_impute_unnormalised_ratios"


@dataclass
class EmploymentStatusImputeTempColumns:
    """
    The names of the temporary columns used while imputing employment status percentages.

    The `_prefix` fields are joined to each percentage column's name, since first/last known
    values and rolling totals are needed once per employment status.
    """

    first_known_date: str = "es_impute_first_known_date"
    last_known_date: str = "es_impute_last_known_date"
    previous_known_date: str = "es_impute_previous_known_date"
    next_known_date: str = "es_impute_next_known_date"
    contributing_locations: str = "es_impute_contributing_locations"
    first_known_value_prefix: str = "es_impute_first_known_value_"
    last_known_value_prefix: str = "es_impute_last_known_value_"
    rolling_total_prefix: str = "es_impute_rolling_total_"


@dataclass
class SLVImputeTempColumns:
    """
    The names of the temporary columns used while imputing SLV rolling average rates.

    `*_total` fields are the summed rate numerators and employee bases per measure.
    The `level_suffix` is joined to each rolling average column's name for the level being joined.
    """

    job_role_group: str = "slv_impute_job_role_group"
    starter_total: str = "slv_impute_starter_total"
    starter_employees_total: str = "slv_impute_starter_employees_total"
    turnover_total: str = "slv_impute_turnover_total"
    turnover_employees_total: str = "slv_impute_turnover_employees_total"
    vacancy_total: str = "slv_impute_vacancy_total"
    vacancy_employees_total: str = "slv_impute_vacancy_employees_total"
    level_suffix: str = "_level"
    imputed_estimate: str = "slv_impute_estimate"


@dataclass
class PrimaryServiceRateOfChangeColumns:
    """The names of the temporary columns created during the rate of change process."""

    abs_change: str = "absolute_period_change"
    abs_pct: str = "absolute_period_change_percentile"
    current_period: str = "current_period"
    current_period_cleaned: str = "current_period_cleaned"
    current_period_interpolated: str = "current_period_interpolated"
    perc_change: str = "percentage_period_change"
    perc_pct: str = "percentage_period_change_percentile"
    previous_period_cleaned: str = "previous_period_cleaned"
    previous_period_interpolated: str = "previous_period_interpolated"
    rolling_current_sum: str = "rolling_current_sum"
    rolling_previous_sum: str = "rolling_previous_sum"
    submission_count: str = "submission_count"


@dataclass
class NonResWithAndWithoutDormancyCombinedColumns:
    """The names of the temporary columns used in the combining of the models process."""

    adjustment_ratio: str = "adjustment_ratio"
    avg_with_dormancy: str = "avg_with_dormancy"
    avg_without_dormancy: str = "avg_without_dormancy"
    first_overlap_date: str = "first_overlap_date"
    non_res_without_dormancy_model_adjusted: str = (
        "non_res_without_dormancy_model_adjusted"
    )
    non_res_without_dormancy_model_adjusted_and_residual_applied: str = (
        "non_res_without_dormancy_model_adjusted_and_residual_applied"
    )
    residual_at_overlap: str = "residual_at_overlap"
    time_registered_banded_and_capped: str = "time_registered_banded_and_capped"


@dataclass
class NullGroupedProviderColumns:
    """The names of the temporary columns created during the null grouped providers process."""

    count_of_awcwds_locations_in_provider: str = "count_of_awcwds_locations_in_provider"
    count_of_awcwds_locations_with_data_in_provider: str = (
        "count_of_awcwds_locations_with_data_in_provider"
    )
    count_of_cqc_locations_in_provider: str = "count_of_cqc_locations_in_provider"
    location_pir_average: str = "location_pir_average"
    potential_grouped_provider: str = "potential_grouped_provider"
    provider_pir_count: str = "provider_pir_count"
    provider_pir_sum: str = "provider_pir_sum"
    grouped_provider_status: str = "grouped_provider_status"
    grp_prov_identified_date: str = "grouped_provider_identified_date"
    grp_prov_fixed_date: str = "grouped_provider_fixed_date"


@dataclass
class ExtrapolationColumns:
    """The names of the temporary columns created during the extrapolation process."""

    first_model: str = "_first_model"
    first_value: str = "_first_value"
    final_submission_time: str = "_final_submission_time"
    first_submission_time: str = "_first_submission_time"
    model_with_nulls: str = "_model_with_nulls"
    previous_model: str = "_previous_model"
    previous_value: str = "_previous_value"


@dataclass
class InterpolationColumns:
    """The names of the temporary columns created during the interpolation process."""

    previous_submission_date: str = "_interp_previous_submission_date"
    next_submission_date: str = "_interp_next_submission_date"


@dataclass
class ModelRegistryKeys:
    auto_retrain: str = "auto_retrain"
    dependent: str = "dependent"
    features: str = "features"
    model_params: str = "model_params"
    model_type: str = "model_type"
    version: str = "version"


@dataclass
class ModelMetadataKeys:
    feature_columns: str = "feature_columns"


@dataclass
class EmploymentStatusColumns:
    total_count: str = "ascwds_emp_stat_total_count"
    employee_count: str = "ascwds_emp_stat_employee_count"
    permanent_count: str = "ascwds_emp_stat_permanent_count"
    temporary_count: str = "ascwds_emp_stat_temporary_count"
    bank_or_pool_count: str = "ascwds_emp_stat_bank_or_pool_count"
    agency_count: str = "ascwds_emp_stat_agency_count"
    other_count: str = "ascwds_emp_stat_other_count"

    permanent_count_dedup: str = permanent_count + "_dedup"
    temporary_count_dedup: str = temporary_count + "_dedup"
    bank_or_pool_count_dedup: str = bank_or_pool_count + "_dedup"
    agency_count_dedup: str = agency_count + "_dedup"
    other_count_dedup: str = other_count + "_dedup"

    permanent_count_clean: str = permanent_count + "_clean"
    temporary_count_clean: str = temporary_count + "_clean"
    bank_or_pool_count_clean: str = bank_or_pool_count + "_clean"
    agency_count_clean: str = agency_count + "_clean"
    other_count_clean: str = other_count + "_clean"

    filtering_rule: str = "ascwds_emp_stat_filtering_rule"

    staff_total_clean: str = "ascwds_emp_stat_staff_total_clean"
    employees_pct: str = "ascwds_emp_stat_employees_pct"
    submission_count: str = "ascwds_emp_stat_submission_count"
    employees_pct_median: str = employees_pct + "_median"
    employees_pct_minus_median: str = employees_pct + "_minus_median"

    permanent_pct: str = "ascwds_emp_stat_permanent_pct"
    temporary_pct: str = "ascwds_emp_stat_temporary_pct"
    bank_or_pool_pct: str = "ascwds_emp_stat_bank_or_pool_pct"
    agency_pct: str = "ascwds_emp_stat_agency_pct"
    other_pct: str = "ascwds_emp_stat_other_pct"

    permanent_pct_imputed_trendline: str = permanent_pct + "_imputed_trendline"
    temporary_pct_imputed_trendline: str = temporary_pct + "_imputed_trendline"
    bank_or_pool_pct_imputed_trendline: str = bank_or_pool_pct + "_imputed_trendline"
    agency_pct_imputed_trendline: str = agency_pct + "_imputed_trendline"
    other_pct_imputed_trendline: str = other_pct + "_imputed_trendline"

    permanent_pct_rolling_avg: str = permanent_pct + "_rolling_avg"
    temporary_pct_rolling_avg: str = temporary_pct + "_rolling_avg"
    bank_or_pool_pct_rolling_avg: str = bank_or_pool_pct + "_rolling_avg"
    agency_pct_rolling_avg: str = agency_pct + "_rolling_avg"
    other_pct_rolling_avg: str = other_pct + "_rolling_avg"

    permanent_pct_imputed: str = permanent_pct + "_imputed"
    temporary_pct_imputed: str = temporary_pct + "_imputed"
    bank_or_pool_pct_imputed: str = bank_or_pool_pct + "_imputed"
    agency_pct_imputed: str = agency_pct + "_imputed"
    other_pct_imputed: str = other_pct + "_imputed"

    estimated_permanent_pct: str = "estimated_emp_stat_permanent_pct"
    estimated_temporary_pct: str = "estimated_emp_stat_temporary_pct"
    estimated_bank_or_pool_pct: str = "estimated_emp_stat_bank_or_pool_pct"
    estimated_agency_pct: str = "estimated_emp_stat_agency_pct"
    estimated_other_pct: str = "estimated_emp_stat_other_pct"
    estimated_pct_source: str = "estimated_emp_stat_pct_source"

    estimated_permanent_count: str = "estimated_emp_stat_permanent_count"
    estimated_temporary_count: str = "estimated_emp_stat_temporary_count"
    estimated_bank_or_pool_count: str = "estimated_emp_stat_bank_or_pool_count"
    estimated_agency_count: str = "estimated_emp_stat_agency_count"
    estimated_other_count: str = "estimated_emp_stat_other_count"
    estimated_employees: str = "estimated_employees"


@dataclass
class StartersLeaversVacanciesColumns:
    ascwds_starters: str = "ascwds_starters"
    ascwds_leavers: str = "ascwds_leavers"
    ascwds_vacancies: str = "ascwds_vacancies"

    ascwds_starters_dedup: str = ascwds_starters + "_dedup"
    ascwds_leavers_dedup: str = ascwds_leavers + "_dedup"
    ascwds_vacancies_dedup: str = ascwds_vacancies + "_dedup"

    ascwds_starters_clean: str = ascwds_starters + "_clean"
    ascwds_leavers_clean: str = ascwds_leavers + "_clean"
    ascwds_vacancies_clean: str = ascwds_vacancies + "_clean"

    ascwds_starters_filtering_rule: str = ascwds_starters + "_filtering_rule"
    ascwds_leavers_filtering_rule: str = ascwds_leavers + "_filtering_rule"
    ascwds_vacancies_filtering_rule: str = ascwds_vacancies + "_filtering_rule"

    ascwds_turnover_rate: str = "ascwds_turnover_rate"
    ascwds_starter_rate: str = "ascwds_starter_rate"
    ascwds_vacancy_rate: str = "ascwds_vacancy_rate"

    ascwds_turnover_rate_for_rolling_avg: str = (
        ascwds_turnover_rate + "_for_rolling_avg"
    )
    ascwds_starter_rate_for_rolling_avg: str = ascwds_starter_rate + "_for_rolling_avg"
    ascwds_vacancy_rate_for_rolling_avg: str = ascwds_vacancy_rate + "_for_rolling_avg"
    meets_minimum_employees: str = "meets_minimum_employees"

    ascwds_turnover_rate_rolling_avg: str = ascwds_turnover_rate + "_rolling_avg"
    ascwds_starter_rate_rolling_avg: str = ascwds_starter_rate + "_rolling_avg"
    ascwds_vacancy_rate_rolling_avg: str = ascwds_vacancy_rate + "_rolling_avg"

    ascwds_turnover_rate_imputed: str = ascwds_turnover_rate + "_imputed"
    ascwds_starter_rate_imputed: str = ascwds_starter_rate + "_imputed"
    ascwds_vacancy_rate_imputed: str = ascwds_vacancy_rate + "_imputed"

    estimated_starters: str = "estimated_starters"
    estimated_leavers: str = "estimated_leavers"
    estimated_vacancies: str = "estimated_vacancies"

    estimated_starters_source: str = estimated_starters + "_source"
    estimated_leavers_source: str = estimated_leavers + "_source"
    estimated_vacancies_source: str = estimated_vacancies + "_source"


@dataclass
class ModelEvaluationColumns:
    """The names of the columns added when evaluating models, such as filled posts."""

    baseline_brier_score: str = "baseline_brier_score"
    baseline_mae: str = "baseline_mae"
    bias: str = "bias"
    bias_slope_per_year: str = "bias_slope_per_year"
    brier_score: str = "brier_score"
    brier_skill_score: str = "brier_skill_score"
    column_name: str = "column_name"
    coverage: str = "coverage"
    financial_year: str = "financial_year"
    fold: str = "fold"
    group: str = "group"
    hit_max_iter: str = "hit_max_iter"
    imputed_target_posts: str = "imputed_target_posts"
    known_rows: str = "known_rows"
    known_rows_scored: str = "known_rows_scored"
    level: str = "level"
    locations: str = "locations"
    log_prediction: str = "log_prediction"
    mae: str = "mae"
    mae_pp: str = "mae_pp"
    mae_skill_score: str = "mae_skill_score"
    max_iter: str = "max_iter"
    mean_period_to_period_change: str = "mean_period_to_period_change"
    metric: str = "metric"
    minimum_rows_in_period: str = "minimum_rows_in_period"
    model: str = "model"
    n_iter: str = "n_iter"
    never_submitted: str = "never_submitted"
    number_of_features: str = "number_of_features"
    number_of_groups: str = "number_of_groups"
    number_of_periods: str = "number_of_periods"
    number_of_rows: str = "number_of_rows"
    prediction_unclipped: str = "prediction_unclipped"
    ratio_prediction: str = "ratio_prediction"
    rows: str = "rows"
    size_band: str = "size_band"
    top_1_accuracy: str = "top_1_accuracy"
    value: str = "value"
    weighted_absolute_percentage_error: str = "weighted_absolute_percentage_error"
    zero_coefficients: str = "zero_coefficients"


@dataclass
class ModelEvaluationLabels:
    """The levels and group/fold labels in long-format model evaluation scores."""

    pooled: str = "pooled"
    all_rows: str = "all_rows"
    all_groups: str = "all"
    coverage: str = "coverage"
    headline_group_totals: str = "headline_group_totals"
    headline_by_year: str = "headline_by_year"
    period_totals: str = "period_totals"
    size_band: str = "size_band"
    row_level_posts: str = "row_level_posts"
    row_level_metadata_scale: str = "row_level_metadata_scale"
    imputed_target_rows: str = "imputed_target_rows"
    imputed_target_period_bias: str = "imputed_target_period_bias"
    fit_diagnostics: str = "fit_diagnostics"
    jumpiness: str = "jumpiness"


@dataclass
class ShareModelColumns:
    """The names of the columns added when modelling and scoring share breakdowns."""

    imputation_row_kind: str = "imputation_row_kind"
    group_weight: str = "group_weight"
    share: str = "share"
    mean_absolute_error: str = "mean_absolute_error"
