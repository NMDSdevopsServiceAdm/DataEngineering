from projects._03_independent_cqc._01_filled_posts._04_model.utils.value_labels import (
    ModelTypes,
    RegionLabels,
    RelatedLocationLabels,
    RuralUrbanLabels,
    ServicesLabels,
    SpecialismsLabels,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import ModelRegistryKeys as MRKeys

# Models are a rolling average plus a Lasso correction (ResidualLasso), so the
# rolling average is each model's last feature.
model_registry = {
    IndCQC.care_home_model: {
        MRKeys.version: "8.0.0",
        MRKeys.auto_retrain: True,
        MRKeys.model_type: ModelTypes.residual_lasso,
        MRKeys.model_params: {"n_alphas": 40, "max_iter": 5_000, "inner_folds": 5},
        MRKeys.dependent: IndCQC.imputed_filled_posts_per_bed_ratio_model,
        MRKeys.features: [
            *sorted(
                [
                    IndCQC.activity_count_capped,
                    IndCQC.cqc_location_import_date_indexed,
                    IndCQC.number_of_beds,
                    IndCQC.service_count_capped,
                    *RegionLabels.labels_dict.keys(),
                    *RuralUrbanLabels.care_home_labels_dict.keys(),
                    *ServicesLabels.care_home_labels_dict.keys(),
                    *SpecialismsLabels.labels_dict.keys(),
                ]
            ),
            IndCQC.banded_bed_ratio_rolling_average_model,
        ],
    },
    IndCQC.non_res_without_dormancy_model: {
        MRKeys.version: "6.0.0",
        MRKeys.auto_retrain: True,
        MRKeys.model_type: ModelTypes.residual_lasso,
        MRKeys.model_params: {"n_alphas": 40, "max_iter": 5_000, "inner_folds": 5},
        MRKeys.dependent: IndCQC.imputed_filled_post_model,
        MRKeys.features: [
            *sorted(
                [
                    IndCQC.activity_count_capped,
                    IndCQC.cqc_location_import_date_indexed,
                    IndCQC.service_count_capped,
                    IndCQC.time_registered_capped_at_four_years,
                    *RelatedLocationLabels.labels_dict.keys(),
                    *RegionLabels.labels_dict.keys(),
                    *RuralUrbanLabels.non_res_labels_dict.keys(),
                    *ServicesLabels.non_res_labels_dict.keys(),
                    *SpecialismsLabels.labels_dict.keys(),
                ]
            ),
            IndCQC.posts_rolling_average_model,
        ],
    },
    IndCQC.non_res_with_dormancy_model: {
        MRKeys.version: "7.0.0",
        MRKeys.auto_retrain: True,
        MRKeys.model_type: ModelTypes.residual_lasso,
        MRKeys.model_params: {"n_alphas": 40, "max_iter": 5_000, "inner_folds": 5},
        MRKeys.dependent: IndCQC.imputed_filled_post_model,
        MRKeys.features: [
            *sorted(
                [
                    IndCQC.activity_count_capped,
                    IndCQC.cqc_location_import_date_indexed,
                    IndCQC.cqc_location_import_date_indexed_cubed,
                    IndCQC.service_count_capped,
                    IndCQC.time_registered,
                    IndCQC.time_since_dormant,
                    *RelatedLocationLabels.labels_dict.keys(),
                    *RegionLabels.labels_dict.keys(),
                    *RuralUrbanLabels.non_res_labels_dict.keys(),
                    *ServicesLabels.non_res_labels_dict.keys(),
                    *SpecialismsLabels.labels_dict.keys(),
                ]
            ),
            IndCQC.posts_rolling_average_model,
        ],
    },
}
