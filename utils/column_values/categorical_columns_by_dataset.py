from dataclasses import dataclass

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
    CqcPIRCleanedColumns as PIRClean,
)
from utils.column_names.cleaned_data_files.ons_cleaned import (
    OnsCleanedColumns as ONSClean,
)
from utils.column_names.cleaned_data_files.ons_cleaned import ONScol as ONS
from utils.column_names.direct_payments_column_names import (
    DirectPaymentColumnNames as DP,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.ascwds_labelled_vocab import (
    EmploymentStatusID,
    EmploymentStatusLabels,
    EstablishmentType,
    IsParent,
    MainJobRoleID,
    MainJobRoleLabels,
    MainServiceID,
    ParentPermission,
    PublishedJobRoleLabels,
    RegionID,
    RegistrationType,
)
from utils.column_values.categorical_column_values import (
    RUI,
    RUI2021,
    ASCWDSFilledPostsSource,
    AscwdsFilteringRule,
    AscwdsJobRoleRatiosMergedSource,
    CareHome,
    ContemporaryCSSR,
    CTFilteringRule,
    CTNonResFilledPostEstimateSource,
    CurrentCSSR,
    Dormancy,
    EmploymentStatusEstimateSource,
    EmploymentStatusFilteringRule,
    EstimateFilledPostsSource,
    ImputedProportionEmployingStaffSource,
    JobGroupLabels,
    LeaversEstimateSource,
    LeaversFilteringRule,
    PrimaryServiceType,
    PrimaryServiceTypeSecondLevel,
    Region,
    RegistrationStatus,
    RelatedLocation,
    Sector,
    Services,
    Specialisms,
    SpecialistGeneralistOther,
    StartersEstimateSource,
    StartersFilteringRule,
    VacanciesEstimateSource,
    VacanciesFilteringRule,
)


@dataclass
class ASCWDSWorkerRawCategoricalValues:
    main_job_role_labels_column_values = MainJobRoleLabels(
        AWKClean.main_job_role_clean_labelled
    )
    main_job_role_id_column_values = MainJobRoleID(AWKClean.main_job_role_clean)


@dataclass
class ASCWDSWorkerCleanedCategoricalValues:
    main_job_role_labels_column_values = MainJobRoleLabels(
        AWKClean.main_job_role_clean_labelled
    )
    main_job_role_id_column_values = MainJobRoleID(
        AWKClean.main_job_role_clean,
        value_to_remove=[MainJobRoleID.technician, MainJobRoleID.care_navigator],
    )
    employment_status_id_column_values = EmploymentStatusID(
        AWKClean.employment_status_clean
    )
    employment_status_labels_column_values = EmploymentStatusLabels(
        AWKClean.employment_status_clean_labelled
    )


@dataclass
class ASCWDSWorkplaceCleanedCategoricalValues:
    establishment_type_column_values = EstablishmentType(
        AWPClean.establishment_type, contains_null_values=True
    )
    parent_permission_column_values = ParentPermission(
        AWPClean.parent_permission, contains_null_values=True
    )
    is_parent_column_values = IsParent(AWPClean.is_parent)
    main_service_id_column_values = MainServiceID(
        AWPClean.main_service_id, contains_null_values=True
    )
    registration_type_column_values = RegistrationType(AWPClean.registration_type)
    region_id_column_values = RegionID(AWPClean.region_id, contains_null_values=True)


@dataclass
class LocationsApiCleanedCategoricalValues:
    care_home_column_values = CareHome(CQCLClean.care_home)
    sector_column_values = Sector(CQCLClean.cqc_sector)
    dormancy_column_values = Dormancy(CQCLClean.dormancy, contains_null_values=True)
    registration_status_column_values = RegistrationStatus(
        CQCLClean.registration_status
    )
    primary_service_type_column_values = PrimaryServiceType(
        CQCLClean.primary_service_type
    )
    primary_service_type_second_level_column_values = PrimaryServiceTypeSecondLevel(
        CQCLClean.primary_service_type_second_level
    )
    current_region_column_values = Region(CQCLClean.current_region)
    contemporary_region_column_values = Region(CQCLClean.contemporary_region)
    current_rui_column_values = RUI(CQCLClean.current_rural_urban_ind_11)
    current_cssr_column_values = CurrentCSSR(CQCLClean.current_cssr)
    contemporary_cssr_column_values = ContemporaryCSSR(CQCLClean.contemporary_cssr)
    related_location_column_values = RelatedLocation(CQCLClean.related_location)
    specialism_dementia_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_dementia
    )
    specialism_learning_disabilities_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_learning_disabilities
    )
    specialism_mental_health_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_mental_health
    )


@dataclass
class PIRCleanedCategoricalValues:
    care_home_column_values = CareHome(PIRClean.care_home)


@dataclass
class PostcodeDirectoryCleanedCategoricalValues:
    current_region_column_values = Region(ONSClean.current_region)
    contemporary_region_column_values = Region(ONSClean.contemporary_region)
    current_rui_column_values = RUI(ONSClean.current_rural_urban_ind_11)
    current_rui_21_column_values = RUI2021(ONSClean.current_rural_urban_ind_21)
    contemporary_rui_column_values = RUI(ONSClean.contemporary_rural_urban_ind_11)
    current_cssr_column_values = CurrentCSSR(ONSClean.current_cssr)
    contemporary_cssr_column_values = ContemporaryCSSR(ONSClean.contemporary_cssr)


@dataclass
class PostcodeDirectoryRawCategoricalValues:
    region_column_values = Region(ONS.region)
    rui_column_values = RUI(ONS.rural_urban_indicator_2011)
    cssr_column_values = ContemporaryCSSR(ONS.cssr)


@dataclass
class MergedIndCQCCategoricalValues:
    care_home_column_values = CareHome(IndCQC.care_home)
    sector_column_values = Sector(
        IndCQC.cqc_sector, value_to_remove=Sector.local_authority
    )
    dormancy_column_values = Dormancy(IndCQC.dormancy, contains_null_values=True)
    primary_service_type_column_values = PrimaryServiceType(IndCQC.primary_service_type)
    current_region_column_values = Region(IndCQC.current_region)
    contemporary_region_column_values = Region(IndCQC.contemporary_region)
    current_rui_column_values = RUI(IndCQC.current_rural_urban_indicator_2011)
    current_cssr_column_values = CurrentCSSR(IndCQC.current_cssr)
    contemporary_cssr_column_values = ContemporaryCSSR(IndCQC.contemporary_cssr)
    related_location_column_values = RelatedLocation(CQCLClean.related_location)


@dataclass
class CleanedIndCQCCategoricalValues:
    care_home_column_values = CareHome(IndCQC.care_home)
    sector_column_values = Sector(
        IndCQC.cqc_sector, value_to_remove=Sector.local_authority
    )
    dormancy_column_values = Dormancy(IndCQC.dormancy, contains_null_values=True)
    primary_service_type_column_values = PrimaryServiceType(IndCQC.primary_service_type)
    current_region_column_values = Region(IndCQC.current_region)
    contemporary_region_column_values = Region(IndCQC.contemporary_region)
    current_rui_column_values = RUI(IndCQC.current_rural_urban_indicator_2011)
    current_cssr_column_values = CurrentCSSR(IndCQC.current_cssr)
    contemporary_cssr_column_values = ContemporaryCSSR(IndCQC.contemporary_cssr)
    ascwds_filled_posts_source_column_values = ASCWDSFilledPostsSource(
        IndCQC.ascwds_filled_posts_source, contains_null_values=True
    )
    ascwds_filtering_rule_column_values = AscwdsFilteringRule(
        IndCQC.ascwds_filtering_rule
    )
    ct_care_home_filtering_rule_column_values = CTFilteringRule(
        IndCQC.ct_care_home_filtering_rule
    )
    ct_non_res_filtering_rule_column_values = CTFilteringRule(
        IndCQC.ct_non_res_filtering_rule,
        value_to_remove=CTFilteringRule.beds_ratio_outlier,
    )
    related_location_column_values = RelatedLocation(CQCLClean.related_location)
    specialism_dementia_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_dementia
    )
    specialism_learning_disabilities_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_learning_disabilities
    )
    specialism_mental_health_column_values = SpecialistGeneralistOther(
        IndCQC.specialism_mental_health
    )


@dataclass
class ImputedIndCqcAscwdsAndPirCategoricalValues:
    care_home_column_values = CareHome(IndCQC.care_home)
    sector_column_values = Sector(
        IndCQC.cqc_sector, value_to_remove=Sector.local_authority
    )
    dormancy_column_values = Dormancy(IndCQC.dormancy, contains_null_values=True)
    primary_service_type_column_values = PrimaryServiceType(IndCQC.primary_service_type)
    current_region_column_values = Region(IndCQC.current_region)
    contemporary_region_column_values = Region(IndCQC.contemporary_region)
    current_rui_column_values = RUI(IndCQC.current_rural_urban_indicator_2011)
    current_cssr_column_values = CurrentCSSR(IndCQC.current_cssr)
    contemporary_cssr_column_values = ContemporaryCSSR(IndCQC.contemporary_cssr)
    ascwds_filled_posts_source_column_values = ASCWDSFilledPostsSource(
        IndCQC.ascwds_filled_posts_source, contains_null_values=True
    )
    ascwds_filtering_rule_column_values = AscwdsFilteringRule(
        IndCQC.ascwds_filtering_rule
    )


@dataclass
class FeatureEngineeringCategoricalValues:
    current_region_column_values = Region(IndCQC.current_region)
    services_column_values = Services(IndCQC.services_offered)
    specialisms_column_values = Specialisms(IndCQC.specialisms_offered)
    current_rui_column_values = RUI(IndCQC.current_rural_urban_indicator_2011)
    dormancy_column_values = Dormancy(IndCQC.dormancy)
    related_location_column_values = RelatedLocation(IndCQC.related_location)
    care_home_column_care_home_values = CareHome(
        IndCQC.care_home, value_to_remove=CareHome.not_care_home
    )
    care_home_column_non_care_home_values = CareHome(
        IndCQC.care_home, value_to_remove=CareHome.care_home
    )


@dataclass
class EstimatedIndCQCFilledPostsCategoricalValues:
    care_home_column_values = CareHome(IndCQC.care_home)
    primary_service_type_column_values = PrimaryServiceType(IndCQC.primary_service_type)
    primary_service_type_second_level_column_values = PrimaryServiceTypeSecondLevel(
        IndCQC.primary_service_type_second_level
    )
    current_region_column_values = Region(IndCQC.current_region)
    current_cssr_column_values = CurrentCSSR(IndCQC.current_cssr)
    ascwds_filled_posts_source_column_values = ASCWDSFilledPostsSource(
        IndCQC.ascwds_filled_posts_source, contains_null_values=True
    )
    estimate_filled_posts_source_column_values = EstimateFilledPostsSource(
        IndCQC.estimate_filled_posts_source,
        value_to_remove=EstimateFilledPostsSource.imputed_pir_filled_posts_model,
    )
    ct_non_res_filled_post_estimate_source_column_values = (
        CTNonResFilledPostEstimateSource(
            IndCQC.ct_non_res_filled_post_estimate_source, contains_null_values=True
        )
    )


@dataclass
class EstimatedIndCQCFilledPostsByJobRoleCategoricalValues:
    care_home_column_values = CareHome(IndCQC.care_home)
    primary_service_type_column_values = PrimaryServiceType(IndCQC.primary_service_type)
    primary_service_type_second_level_column_values = PrimaryServiceTypeSecondLevel(
        IndCQC.primary_service_type_second_level
    )
    current_region_column_values = Region(IndCQC.current_region)
    current_cssr_column_values = CurrentCSSR(IndCQC.current_cssr)
    ascwds_filled_posts_source_column_values = ASCWDSFilledPostsSource(
        IndCQC.ascwds_filled_posts_source, contains_null_values=True
    )
    estimate_filled_posts_source_column_values = EstimateFilledPostsSource(
        IndCQC.estimate_filled_posts_source,
        value_to_remove=EstimateFilledPostsSource.imputed_pir_filled_posts_model,
    )
    current_rui_column_values = RUI(IndCQC.current_rural_urban_indicator_2011)
    dormancy_column_values = Dormancy(IndCQC.dormancy, contains_null_values=True)
    ascwds_filtering_rule_column_values = AscwdsFilteringRule(
        IndCQC.ascwds_filtering_rule
    )
    main_job_role_labels_column_values = MainJobRoleLabels(
        AWKClean.main_job_role_clean_labelled
    )
    ascwds_job_role_ratios_merged_source_column_values = (
        AscwdsJobRoleRatiosMergedSource(IndCQC.ascwds_job_role_ratios_merged_source)
    )
    main_job_group_labels_column_values = JobGroupLabels(IndCQC.main_job_group_labelled)


@dataclass
class DiagnosticOnKnownFilledPostsCategoricalValues:
    estimate_filled_posts_source_column_values = EstimateFilledPostsSource(
        IndCQC.estimate_filled_posts_source,
        value_to_remove=[
            EstimateFilledPostsSource.ascwds_pir_merged,
            EstimateFilledPostsSource.imputed_pir_filled_posts_model,
        ],
    )


@dataclass
class DirectPaymentRecipientsEstimateCategoricalValues:
    imputed_proportion_employing_staff_source_column_values = (
        ImputedProportionEmployingStaffSource(
            DP.imputed_proportion_employing_staff_source
        )
    )


@dataclass
class SLVPrepareCategoricalValues:
    published_job_role_labels_column_values = PublishedJobRoleLabels(
        AWKClean.main_job_role_clean_labelled
    )


@dataclass
class SLVCleanCategoricalValues:
    starters_filtering_rule_column_values = StartersFilteringRule(
        SLVCols.ascwds_starters_filtering_rule
    )
    leavers_filtering_rule_column_values = LeaversFilteringRule(
        SLVCols.ascwds_leavers_filtering_rule
    )
    vacancies_filtering_rule_column_values = VacanciesFilteringRule(
        SLVCols.ascwds_vacancies_filtering_rule
    )


@dataclass
class SLVEstimateCategoricalValues:
    """Source column values for estimated starters, leavers and vacancies."""

    starters_source_column_values = StartersEstimateSource(
        SLVCols.estimated_starters_source
    )
    leavers_source_column_values = LeaversEstimateSource(
        SLVCols.estimated_leavers_source
    )
    vacancies_source_column_values = VacanciesEstimateSource(
        SLVCols.estimated_vacancies_source
    )


@dataclass
class EmploymentStatusEstimateCategoricalValues:
    estimate_source_column_values = EmploymentStatusEstimateSource(
        EmpStatus.estimated_pct_source
    )


@dataclass
class EmploymentStatusCleanCategoricalValues:
    filtering_rule_column_values = EmploymentStatusFilteringRule(
        EmpStatus.filtering_rule
    )
