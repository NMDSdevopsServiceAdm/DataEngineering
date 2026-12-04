from dataclasses import dataclass

import polars as pl

from utils.column_values.categorical_column_values import EstimateFilledPostsSource
from utils.column_values.categorical_columns_by_dataset import (
    CleanedIndCQCCategoricalValues as CleanedIndCQCCatVals,
)
from utils.column_values.categorical_columns_by_dataset import (
    EmploymentStatusEstimateCategoricalValues as EmpStatusEstimateCatVals,
)
from utils.column_values.categorical_columns_by_dataset import (
    EstimatedIndCQCFilledPostsByJobRoleCategoricalValues as JobRoleEstimatesCatVals,
)
from utils.column_values.categorical_columns_by_dataset import (
    LocationsApiCleanedCategoricalValues as CQCLocationCatVals,
)
from utils.column_values.categorical_columns_by_dataset import (
    SLVEstimateCategoricalValues as SLVEstimateCatVals,
)


@dataclass
class CategoricalColumnTypes:
    """Reusable polars Categorical and Enum dtype constants.

    Use `pl.Enum` when the column's vocab is finite, known upfront, and
    controlled by our own pipeline (e.g. CQC location classifications,
    internally-computed filtering-rule/source-tag columns) - enforcement at
    cast time is safe because we're the only ones who can add a new value.

    Use `pl.Categorical` (no explicit category list) when the vocab is
    open-ended (free-form IDs like `brand`/`establishment`), externally
    sourced and relabelled independently (ONS geography), or sourced from
    ASC-WDS's own reference data, which has changed under us before (e.g.
    the `technician`/`care_navigator` job-role codes retired mid-2024) -
    hard `Enum` enforcement there would fail the whole cast the moment
    ASC-WDS adds or retires a code, instead of surfacing as a triageable
    `col_vals_in_set` validation failure.
    """

    AscwdsFilledPostsSourceEnumType = pl.Enum(
        CleanedIndCQCCatVals.ascwds_filled_posts_source_column_values.categorical_values
    )
    AscwdsFilteringRuleEnumType = pl.Enum(
        CleanedIndCQCCatVals.ascwds_filtering_rule_column_values.categorical_values
    )
    AscwdsJobRoleRatiosMergedSourceEnumType = pl.Enum(
        JobRoleEstimatesCatVals.ascwds_job_role_ratios_merged_source_column_values.categorical_values
    )
    BrandCatType = pl.Categorical(pl.Categories("brand", namespace="filled_posts"))
    CareHomeEnumType = pl.Enum(
        CQCLocationCatVals.care_home_column_values.categorical_values
    )
    CqcSectorEnumType = pl.Enum(
        CQCLocationCatVals.sector_column_values.categorical_values
    )
    DormancyEnumType = pl.Enum(
        CQCLocationCatVals.dormancy_column_values.categorical_values
    )
    EmploymentStatusCatType = pl.Categorical(
        pl.Categories("employment_status", namespace="filled_posts")
    )
    EmploymentStatusEstimateSourceEnumType = pl.Enum(
        EmpStatusEstimateCatVals.estimate_source_column_values.categorical_values
    )
    EmploymentStatusFilteringRuleCatType = pl.Categorical(
        pl.Categories(
            "employment_status_filtering_rule",
            namespace="filled_posts",
            physical=pl.UInt8,
        )
    )
    EmploymentStatusIdCatType = pl.Categorical(
        pl.Categories("employment_status_id", namespace="filled_posts")
    )
    EstablishmentCatType = pl.Categorical(
        pl.Categories("establishment", namespace="filled_posts")
    )
    EstablishmentTypeCatType = pl.Categorical(
        pl.Categories("establishment_type", namespace="filled_posts")
    )
    EstimatesFilledPostSourceEnumType = pl.Enum(
        [
            EstimateFilledPostsSource.imputed_pir_filled_posts_model,
            EstimateFilledPostsSource.ascwds_pir_merged,
            EstimateFilledPostsSource.imputed_posts_care_home_model,
            EstimateFilledPostsSource.care_home_model,
            EstimateFilledPostsSource.imputed_posts_non_res_combined_model,
            EstimateFilledPostsSource.non_res_combined_model,
            EstimateFilledPostsSource.posts_rolling_average_model,
        ]
    )
    IsBulkUploaderCatType = pl.Categorical(
        pl.Categories("is_bulk_uploader", namespace="filled_posts")
    )
    IsParentCatType = pl.Categorical(
        pl.Categories("is_parent", namespace="filled_posts")
    )
    JobGroupCatType = pl.Categorical(
        pl.Categories("job_group", namespace="filled_posts")
    )
    JobRoleCatType = pl.Categorical(pl.Categories("job_role", namespace="filled_posts"))
    JobRoleFilteringRuleCatType = pl.Categorical(
        pl.Categories(
            "job_role_filtering_rule", namespace="filled_posts", physical=pl.UInt8
        )
    )
    LaPermissionCatType = pl.Categorical(
        pl.Categories("la_permission", namespace="filled_posts")
    )
    LocationCatType = pl.Categorical(
        pl.Categories("location", namespace="filled_posts")
    )
    MainJobRoleIdCatType = pl.Categorical(
        pl.Categories("main_job_role_id", namespace="filled_posts")
    )
    MainServiceIdCatType = pl.Categorical(
        pl.Categories("main_service_id", namespace="filled_posts")
    )
    OnsCssrCatType = pl.Categorical(pl.Categories("ons_cssr", namespace="filled_posts"))
    OnsIcbCatType = pl.Categorical(pl.Categories("ons_icb", namespace="filled_posts"))
    OnsIcbRegionCatType = pl.Categorical(
        pl.Categories("ons_icb_region", namespace="filled_posts")
    )
    OnsLsoa21CatType = pl.Categorical(
        pl.Categories("ons_lsoa21", namespace="filled_posts")
    )
    OnsMsoa21CatType = pl.Categorical(
        pl.Categories("ons_msoa21", namespace="filled_posts")
    )
    OnsRegionCatType = pl.Categorical(
        pl.Categories("ons_region", namespace="filled_posts")
    )
    OnsRuralUrbanInd11EnumType = pl.Enum(
        CQCLocationCatVals.current_rui_column_values.categorical_values
    )
    OnsSubIcbCatType = pl.Categorical(
        pl.Categories("ons_sub_icb", namespace="filled_posts")
    )
    OrganisationIdCatType = pl.Categorical(
        pl.Categories("organisation_id", namespace="filled_posts")
    )
    ParentPermissionCatType = pl.Categorical(
        pl.Categories("parent_permission", namespace="filled_posts")
    )
    PrimaryServiceEnumType = pl.Enum(
        CQCLocationCatVals.primary_service_type_column_values.categorical_values
    )
    PrimaryServiceTypeSecondLevelCatType = pl.Categorical(
        pl.Categories("primary_service_type_second_level", namespace="filled_posts")
    )
    ProviderCatType = pl.Categorical(
        pl.Categories("provider", namespace="filled_posts")
    )
    ProviderTypeCatType = pl.Categorical(
        pl.Categories("type", namespace="filled_posts")
    )
    PublishedJobRoleLabelCatType = pl.Categorical(
        pl.Categories("published_job_role_label", namespace="filled_posts")
    )
    RegionIdCatType = pl.Categorical(
        pl.Categories("region_id", namespace="filled_posts")
    )
    RegistrationStatusEnumType = pl.Enum(
        CQCLocationCatVals.registration_status_column_values.categorical_values
    )
    RegistrationTypeCatType = pl.Categorical(
        pl.Categories("registration_type", namespace="filled_posts")
    )
    SpecialismDementiaCatType = pl.Categorical(
        pl.Categories("specialism_dementia", namespace="filled_posts")
    )
    SpecialismLearningDisabilitiesCatType = pl.Categorical(
        pl.Categories("specialism_learning_disabilities", namespace="filled_posts")
    )
    SpecialismMentalHealthCatType = pl.Categorical(
        pl.Categories("specialism_mental_health", namespace="filled_posts")
    )
    StartersEstimateSourceEnumType = pl.Enum(
        SLVEstimateCatVals.starters_source_column_values.categorical_values
    )
    LeaversEstimateSourceEnumType = pl.Enum(
        SLVEstimateCatVals.leavers_source_column_values.categorical_values
    )
    VacanciesEstimateSourceEnumType = pl.Enum(
        SLVEstimateCatVals.vacancies_source_column_values.categorical_values
    )
