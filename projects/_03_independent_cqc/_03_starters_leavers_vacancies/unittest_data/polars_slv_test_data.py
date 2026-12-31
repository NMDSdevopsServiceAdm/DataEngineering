from dataclasses import dataclass
from datetime import date
from typing import Any

from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)
from utils.column_names.ind_cqc_pipeline_columns import (
    EmploymentStatusColumns as EmpStatus,
)
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.ind_cqc_pipeline_columns import (
    StartersLeaversVacanciesColumns as SLVCols,
)
from utils.column_values.ascwds_labelled_vocab import PublishedJobRoleLabels


@dataclass
class ReduceToPublishedRolesTestCase:
    id: str
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class RelabelJobRoleColumnsTestCase:
    id: str
    input_columns: list[str]
    expected_columns: list[str]


@dataclass
class ReshapeJobRoleColsToRowsTestCase:
    id: str
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


# The reshape unconditionally references every one of the 15 published labels' 3
# metric columns (trusting that the raw ASC-WDS schema always declares them), so
# every case below carries the full set - `other`'s columns are all-null in the
# single-row case, to also exercise the dense-null-row behaviour.
_reshape_single_row_case = ReshapeJobRoleColsToRowsTestCase(
    id="reshapes_all_labels_and_keeps_dense_row_when_a_labels_metrics_are_all_null",
    input_data={
        AWPClean.establishment_id: ["1"],
        AWPClean.ascwds_workplace_import_date: [date(2024, 1, 1)],
        f"{PublishedJobRoleLabels.senior_management}_strt": [2],
        f"{PublishedJobRoleLabels.senior_management}_stop": [3],
        f"{PublishedJobRoleLabels.senior_management}_vacy": [4],
        f"{PublishedJobRoleLabels.registered_manager}_strt": [3],
        f"{PublishedJobRoleLabels.registered_manager}_stop": [4],
        f"{PublishedJobRoleLabels.registered_manager}_vacy": [5],
        f"{PublishedJobRoleLabels.social_worker}_strt": [4],
        f"{PublishedJobRoleLabels.social_worker}_stop": [5],
        f"{PublishedJobRoleLabels.social_worker}_vacy": [6],
        f"{PublishedJobRoleLabels.senior_care_worker}_strt": [5],
        f"{PublishedJobRoleLabels.senior_care_worker}_stop": [6],
        f"{PublishedJobRoleLabels.senior_care_worker}_vacy": [7],
        f"{PublishedJobRoleLabels.care_worker}_strt": [6],
        f"{PublishedJobRoleLabels.care_worker}_stop": [7],
        f"{PublishedJobRoleLabels.care_worker}_vacy": [8],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_strt": [7],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_stop": [8],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_vacy": [9],
        f"{PublishedJobRoleLabels.occupational_therapist}_strt": [8],
        f"{PublishedJobRoleLabels.occupational_therapist}_stop": [9],
        f"{PublishedJobRoleLabels.occupational_therapist}_vacy": [10],
        f"{PublishedJobRoleLabels.registered_nurse}_strt": [9],
        f"{PublishedJobRoleLabels.registered_nurse}_stop": [10],
        f"{PublishedJobRoleLabels.registered_nurse}_vacy": [11],
        f"{PublishedJobRoleLabels.allied_health_professional}_strt": [10],
        f"{PublishedJobRoleLabels.allied_health_professional}_stop": [11],
        f"{PublishedJobRoleLabels.allied_health_professional}_vacy": [12],
        f"{PublishedJobRoleLabels.deputy_manager}_strt": [11],
        f"{PublishedJobRoleLabels.deputy_manager}_stop": [12],
        f"{PublishedJobRoleLabels.deputy_manager}_vacy": [13],
        f"{PublishedJobRoleLabels.support_worker}_strt": [12],
        f"{PublishedJobRoleLabels.support_worker}_stop": [13],
        f"{PublishedJobRoleLabels.support_worker}_vacy": [14],
        f"{PublishedJobRoleLabels.other_managers}_strt": [13],
        f"{PublishedJobRoleLabels.other_managers}_stop": [14],
        f"{PublishedJobRoleLabels.other_managers}_vacy": [15],
        f"{PublishedJobRoleLabels.other_regulated_professions}_strt": [14],
        f"{PublishedJobRoleLabels.other_regulated_professions}_stop": [15],
        f"{PublishedJobRoleLabels.other_regulated_professions}_vacy": [16],
        f"{PublishedJobRoleLabels.other_direct_care}_strt": [15],
        f"{PublishedJobRoleLabels.other_direct_care}_stop": [16],
        f"{PublishedJobRoleLabels.other_direct_care}_vacy": [17],
        f"{PublishedJobRoleLabels.other}_strt": [None],
        f"{PublishedJobRoleLabels.other}_stop": [None],
        f"{PublishedJobRoleLabels.other}_vacy": [None],
    },
    expected_data={
        AWPClean.establishment_id: ["1"] * 15,
        AWPClean.ascwds_workplace_import_date: [date(2024, 1, 1)] * 15,
        IndCQC.published_job_role_label: [
            PublishedJobRoleLabels.senior_management,
            PublishedJobRoleLabels.registered_manager,
            PublishedJobRoleLabels.social_worker,
            PublishedJobRoleLabels.senior_care_worker,
            PublishedJobRoleLabels.care_worker,
            PublishedJobRoleLabels.community_support_and_outreach,
            PublishedJobRoleLabels.occupational_therapist,
            PublishedJobRoleLabels.registered_nurse,
            PublishedJobRoleLabels.allied_health_professional,
            PublishedJobRoleLabels.deputy_manager,
            PublishedJobRoleLabels.support_worker,
            PublishedJobRoleLabels.other_managers,
            PublishedJobRoleLabels.other_regulated_professions,
            PublishedJobRoleLabels.other_direct_care,
            PublishedJobRoleLabels.other,
        ],
        SLVCols.ascwds_starters: [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, None],
        SLVCols.ascwds_leavers: [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, None],
        SLVCols.ascwds_vacancies: [
            4,
            5,
            6,
            7,
            8,
            9,
            10,
            11,
            12,
            13,
            14,
            15,
            16,
            17,
            None,
        ],
    },
)

# Two source rows, each with its own distinct value per label (row A = the label's
# position 1-15, row B = 100 + that position), so a grain-pairing bug (a value
# leaking or shuffling onto the wrong establishment/date after the explode) would
# show up as a mismatched row rather than passing by coincidence.
_reshape_multi_row_case = ReshapeJobRoleColsToRowsTestCase(
    id="keeps_grain_columns_paired_with_their_own_row_across_multiple_source_rows",
    input_data={
        AWPClean.establishment_id: ["10", "20"],
        AWPClean.ascwds_workplace_import_date: [date(2024, 2, 1), date(2024, 3, 1)],
        f"{PublishedJobRoleLabels.senior_management}_strt": [1, 101],
        f"{PublishedJobRoleLabels.senior_management}_stop": [1, 101],
        f"{PublishedJobRoleLabels.senior_management}_vacy": [1, 101],
        f"{PublishedJobRoleLabels.registered_manager}_strt": [2, 102],
        f"{PublishedJobRoleLabels.registered_manager}_stop": [2, 102],
        f"{PublishedJobRoleLabels.registered_manager}_vacy": [2, 102],
        f"{PublishedJobRoleLabels.social_worker}_strt": [3, 103],
        f"{PublishedJobRoleLabels.social_worker}_stop": [3, 103],
        f"{PublishedJobRoleLabels.social_worker}_vacy": [3, 103],
        f"{PublishedJobRoleLabels.senior_care_worker}_strt": [4, 104],
        f"{PublishedJobRoleLabels.senior_care_worker}_stop": [4, 104],
        f"{PublishedJobRoleLabels.senior_care_worker}_vacy": [4, 104],
        f"{PublishedJobRoleLabels.care_worker}_strt": [5, 105],
        f"{PublishedJobRoleLabels.care_worker}_stop": [5, 105],
        f"{PublishedJobRoleLabels.care_worker}_vacy": [5, 105],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_strt": [6, 106],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_stop": [6, 106],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_vacy": [6, 106],
        f"{PublishedJobRoleLabels.occupational_therapist}_strt": [7, 107],
        f"{PublishedJobRoleLabels.occupational_therapist}_stop": [7, 107],
        f"{PublishedJobRoleLabels.occupational_therapist}_vacy": [7, 107],
        f"{PublishedJobRoleLabels.registered_nurse}_strt": [8, 108],
        f"{PublishedJobRoleLabels.registered_nurse}_stop": [8, 108],
        f"{PublishedJobRoleLabels.registered_nurse}_vacy": [8, 108],
        f"{PublishedJobRoleLabels.allied_health_professional}_strt": [9, 109],
        f"{PublishedJobRoleLabels.allied_health_professional}_stop": [9, 109],
        f"{PublishedJobRoleLabels.allied_health_professional}_vacy": [9, 109],
        f"{PublishedJobRoleLabels.deputy_manager}_strt": [10, 110],
        f"{PublishedJobRoleLabels.deputy_manager}_stop": [10, 110],
        f"{PublishedJobRoleLabels.deputy_manager}_vacy": [10, 110],
        f"{PublishedJobRoleLabels.support_worker}_strt": [11, 111],
        f"{PublishedJobRoleLabels.support_worker}_stop": [11, 111],
        f"{PublishedJobRoleLabels.support_worker}_vacy": [11, 111],
        f"{PublishedJobRoleLabels.other_managers}_strt": [12, 112],
        f"{PublishedJobRoleLabels.other_managers}_stop": [12, 112],
        f"{PublishedJobRoleLabels.other_managers}_vacy": [12, 112],
        f"{PublishedJobRoleLabels.other_regulated_professions}_strt": [13, 113],
        f"{PublishedJobRoleLabels.other_regulated_professions}_stop": [13, 113],
        f"{PublishedJobRoleLabels.other_regulated_professions}_vacy": [13, 113],
        f"{PublishedJobRoleLabels.other_direct_care}_strt": [14, 114],
        f"{PublishedJobRoleLabels.other_direct_care}_stop": [14, 114],
        f"{PublishedJobRoleLabels.other_direct_care}_vacy": [14, 114],
        f"{PublishedJobRoleLabels.other}_strt": [15, 115],
        f"{PublishedJobRoleLabels.other}_stop": [15, 115],
        f"{PublishedJobRoleLabels.other}_vacy": [15, 115],
    },
    expected_data={
        AWPClean.establishment_id: ["10"] * 15 + ["20"] * 15,
        AWPClean.ascwds_workplace_import_date: [date(2024, 2, 1)] * 15
        + [date(2024, 3, 1)] * 15,
        IndCQC.published_job_role_label: [
            PublishedJobRoleLabels.senior_management,
            PublishedJobRoleLabels.registered_manager,
            PublishedJobRoleLabels.social_worker,
            PublishedJobRoleLabels.senior_care_worker,
            PublishedJobRoleLabels.care_worker,
            PublishedJobRoleLabels.community_support_and_outreach,
            PublishedJobRoleLabels.occupational_therapist,
            PublishedJobRoleLabels.registered_nurse,
            PublishedJobRoleLabels.allied_health_professional,
            PublishedJobRoleLabels.deputy_manager,
            PublishedJobRoleLabels.support_worker,
            PublishedJobRoleLabels.other_managers,
            PublishedJobRoleLabels.other_regulated_professions,
            PublishedJobRoleLabels.other_direct_care,
            PublishedJobRoleLabels.other,
        ]
        * 2,
        SLVCols.ascwds_starters: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        + [101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115],
        SLVCols.ascwds_leavers: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        + [101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115],
        SLVCols.ascwds_vacancies: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        + [101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115],
    },
)


@dataclass
class TestPrepareWorkplaceUtilsData:
    reshape_job_role_cols_to_rows_test_cases = [
        _reshape_single_row_case,
        _reshape_multi_row_case,
    ]

    reduce_to_published_roles_test_cases = [
        ReduceToPublishedRolesTestCase(
            id="leaves_published_role_untouched",
            input_data={
                AWPClean.job_role_01_employees: 1,  # senior_management - published
            },
            expected_data={
                AWPClean.job_role_01_employees: 1,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="folds_single_unpublished_role_into_its_job_group",
            input_data={
                AWPClean.job_role_35_employees: 5,  # safeguarding_officer -> regulated_professions
            },
            expected_data={
                "jr1002emp": 5,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="sums_multiple_unpublished_roles_into_same_job_group",
            input_data={
                AWPClean.job_role_02_employees: 2,  # middle_management -> managers
                AWPClean.job_role_03_employees: 3,  # first_line_manager -> managers
            },
            expected_data={
                "jr1001emp": 5,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="folds_direct_care_group_role_into_its_job_group",
            input_data={
                AWPClean.job_role_10_employees: 7,  # employment_support -> direct_care
            },
            expected_data={
                "jr1003emp": 7,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="folds_other_group_role_into_its_job_group",
            input_data={
                AWPClean.job_role_25_employees: 4,  # admin_staff -> other
            },
            expected_data={
                "jr1004emp": 4,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="ignores_null_values_in_sum",
            input_data={
                AWPClean.job_role_02_employees: 2,
                AWPClean.job_role_03_employees: None,
            },
            expected_data={
                "jr1001emp": 2,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="returns_null_when_all_unpublished_roles_are_null",
            input_data={
                AWPClean.job_role_02_employees: None,
                AWPClean.job_role_03_employees: None,
            },
            expected_data={
                "jr1001emp": None,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="merges_all_matching_suffixes",
            input_data={
                AWPClean.job_role_02_employees: 2,
                AWPClean.job_role_03_employees: 3,
                AWPClean.job_role_02_starters: 4,
                AWPClean.job_role_03_starters: 5,
            },
            expected_data={
                "jr1001emp": 5,
                "jr1001strt": 9,
            },
        ),
        ReduceToPublishedRolesTestCase(
            id="handles_extra_non_job_role_columns_in_input_data",
            input_data={
                AWPClean.job_role_01_employees: 1,
                "not_a_job_role_column": "A",
            },
            expected_data={
                AWPClean.job_role_01_employees: 1,
                "not_a_job_role_column": "A",
            },
        ),
    ]

    relabel_job_role_columns_test_cases = [
        RelabelJobRoleColumnsTestCase(
            id="known_code_renames_to_published_label_and_suffix",
            input_columns=[AWPClean.job_role_01_employees],
            expected_columns=[f"{PublishedJobRoleLabels.senior_management}_emp"],
        ),
        RelabelJobRoleColumnsTestCase(
            id="suffix_is_derived_per_column_not_a_fixed_list",
            input_columns=[
                AWPClean.job_role_04_starters,
                AWPClean.job_role_06_leavers,
                AWPClean.job_role_07_vacancies,
            ],
            expected_columns=[
                f"{PublishedJobRoleLabels.registered_manager}_strt",
                f"{PublishedJobRoleLabels.social_worker}_stop",
                f"{PublishedJobRoleLabels.senior_care_worker}_vacy",
            ],
        ),
        RelabelJobRoleColumnsTestCase(
            id="synthetic_merged_codes_rename_via_synthetic_dict",
            input_columns=["jr1001emp", "jr1002strt", "jr1003stop", "jr1004vacy"],
            expected_columns=[
                f"{PublishedJobRoleLabels.other_managers}_emp",
                f"{PublishedJobRoleLabels.other_regulated_professions}_strt",
                f"{PublishedJobRoleLabels.other_direct_care}_stop",
                f"{PublishedJobRoleLabels.other}_vacy",
            ],
        ),
        RelabelJobRoleColumnsTestCase(
            id="non_jr_prefixed_columns_are_left_untouched",
            input_columns=[AWPClean.establishment_id, AWPClean.job_role_08_employees],
            expected_columns=[
                AWPClean.establishment_id,
                f"{PublishedJobRoleLabels.care_worker}_emp",
            ],
        ),
        RelabelJobRoleColumnsTestCase(
            id="no_job_role_columns_present_is_a_no_op",
            input_columns=[
                AWPClean.establishment_id,
                AWPClean.ascwds_workplace_import_date,
            ],
            expected_columns=[
                AWPClean.establishment_id,
                AWPClean.ascwds_workplace_import_date,
            ],
        ),
    ]


@dataclass
class TestPrepareMainData:
    # Metadata is matched to a single date; the cleaned source also carries an
    # extra, unmatched date so filtering to metadata's dates is exercised for real.
    metadata_matched_dates_data = {
        IndCQC.ascwds_workplace_import_date: [date(2024, 10, 8)],
    }
    cleaned_workplace_with_extra_date_data = {
        AWPClean.location_id: ["loc1", "loc1"],
        AWPClean.establishment_id: ["1-001", "1-001"],
        AWPClean.ascwds_workplace_import_date: [date(2024, 10, 1), date(2024, 10, 8)],
    }


@dataclass
class CreateSlvRateColumnsTestCase:
    id: str
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class AddRateColumnsForRollingAvgTestCase:
    id: str
    input_data: dict[str, Any]
    expected_starter: list[float | None]
    expected_turnover: list[float | None]
    expected_vacancy: list[float | None]


def rolling_avg_rows(
    employees: list[float | None],
    starter: list[float | None] | None = None,
    turnover: list[float | None] | None = None,
    vacancy: list[float | None] | None = None,
    workplace_ids: list[str] | None = None,
    import_dates: list[date] | None = None,
) -> dict[str, Any]:
    """Builds input rows; rates default to fixed values and one shared workplace."""
    n = len(employees)
    return {
        IndCQC.location_id: ["1-001"] * n,
        IndCQC.establishment_id: workplace_ids or ["1"] * n,
        IndCQC.cqc_location_import_date: import_dates or [date(2025, 1, 1)] * n,
        EmpStatus.estimated_employees: employees,
        SLVCols.ascwds_starter_rate: starter or [0.5] * n,
        SLVCols.ascwds_turnover_rate: turnover or [1.5] * n,
        SLVCols.ascwds_vacancy_rate: vacancy or [0.25] * n,
    }


@dataclass
class TestCleanUtilsData:
    create_slv_rate_columns_test_cases = [
        CreateSlvRateColumnsTestCase(
            id="returns_expected_rates_for_typical_rows",
            input_data={
                EmpStatus.estimated_employees: [8, 2],
                SLVCols.ascwds_starters_clean: [2, 0],
                SLVCols.ascwds_leavers_clean: [4, 3],
                SLVCols.ascwds_vacancies_clean: [2, 0],
            },
            expected_data={
                EmpStatus.estimated_employees: [8, 2],
                SLVCols.ascwds_starters_clean: [2, 0],
                SLVCols.ascwds_leavers_clean: [4, 3],
                SLVCols.ascwds_vacancies_clean: [2, 0],
                SLVCols.ascwds_turnover_rate: [0.5, 1.5],
                SLVCols.ascwds_starter_rate: [0.25, 0.0],
                SLVCols.ascwds_vacancy_rate: [0.2, 0.0],
            },
        ),
        CreateSlvRateColumnsTestCase(
            id="returns_null_rates_when_employees_is_null",
            input_data={
                EmpStatus.estimated_employees: [None],
                SLVCols.ascwds_starters_clean: [1],
                SLVCols.ascwds_leavers_clean: [1],
                SLVCols.ascwds_vacancies_clean: [1],
            },
            expected_data={
                EmpStatus.estimated_employees: [None],
                SLVCols.ascwds_starters_clean: [1],
                SLVCols.ascwds_leavers_clean: [1],
                SLVCols.ascwds_vacancies_clean: [1],
                SLVCols.ascwds_turnover_rate: [None],
                SLVCols.ascwds_starter_rate: [None],
                SLVCols.ascwds_vacancy_rate: [None],
            },
        ),
        CreateSlvRateColumnsTestCase(
            id="returns_null_rates_when_employees_and_vacancies_are_both_zero",
            input_data={
                EmpStatus.estimated_employees: [0],
                SLVCols.ascwds_starters_clean: [0],
                SLVCols.ascwds_leavers_clean: [0],
                SLVCols.ascwds_vacancies_clean: [0],
            },
            expected_data={
                EmpStatus.estimated_employees: [0],
                SLVCols.ascwds_starters_clean: [0],
                SLVCols.ascwds_leavers_clean: [0],
                SLVCols.ascwds_vacancies_clean: [0],
                SLVCols.ascwds_turnover_rate: [None],
                SLVCols.ascwds_starter_rate: [None],
                SLVCols.ascwds_vacancy_rate: [None],
            },
        ),
        CreateSlvRateColumnsTestCase(
            id="returns_full_vacancy_rate_when_employees_is_zero_but_vacancies_exist",
            input_data={
                EmpStatus.estimated_employees: [0],
                SLVCols.ascwds_starters_clean: [0],
                SLVCols.ascwds_leavers_clean: [0],
                SLVCols.ascwds_vacancies_clean: [1],
            },
            expected_data={
                EmpStatus.estimated_employees: [0],
                SLVCols.ascwds_starters_clean: [0],
                SLVCols.ascwds_leavers_clean: [0],
                SLVCols.ascwds_vacancies_clean: [1],
                SLVCols.ascwds_turnover_rate: [None],
                SLVCols.ascwds_starter_rate: [None],
                SLVCols.ascwds_vacancy_rate: [1.0],
            },
        ),
        CreateSlvRateColumnsTestCase(
            id="returns_expected_rates_for_fractional_estimated_employees",
            input_data={
                EmpStatus.estimated_employees: [1.5, 7.5],
                SLVCols.ascwds_starters_clean: [3, 3],
                SLVCols.ascwds_leavers_clean: [3, 6],
                SLVCols.ascwds_vacancies_clean: [1, 5],
            },
            expected_data={
                EmpStatus.estimated_employees: [1.5, 7.5],
                SLVCols.ascwds_starters_clean: [3, 3],
                SLVCols.ascwds_leavers_clean: [3, 6],
                SLVCols.ascwds_vacancies_clean: [1, 5],
                SLVCols.ascwds_turnover_rate: [2.0, 0.8],
                SLVCols.ascwds_starter_rate: [2.0, 0.4],
                SLVCols.ascwds_vacancy_rate: [0.4, 0.4],
            },
        ),
    ]

    add_rate_columns_for_rolling_avg_test_cases = [
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_all_rates_when_workplace_total_is_9_point_9",
            input_data=rolling_avg_rows([4.95, 4.95]),
            expected_starter=[None, None],
            expected_turnover=[None, None],
            expected_vacancy=[None, None],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="keeps_all_rates_when_workplace_total_is_exactly_10",
            input_data=rolling_avg_rows([5.0, 5.0]),
            expected_starter=[0.5, 0.5],
            expected_turnover=[1.5, 1.5],
            expected_vacancy=[0.25, 0.25],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_only_the_role_below_1_when_workplace_total_is_met",
            input_data=rolling_avg_rows([0.9, 9.5]),
            expected_starter=[None, 0.5],
            expected_turnover=[None, 1.5],
            expected_vacancy=[None, 0.25],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="keeps_role_of_exactly_1_when_workplace_total_is_met",
            input_data=rolling_avg_rows([1.0, 9.0]),
            expected_starter=[0.5, 0.5],
            expected_turnover=[1.5, 1.5],
            expected_vacancy=[0.25, 0.25],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_rates_when_both_minimums_fail",
            input_data=rolling_avg_rows([0.5, 0.4]),
            expected_starter=[None, None],
            expected_turnover=[None, None],
            expected_vacancy=[None, None],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_row_with_null_employees_and_ignores_it_in_workplace_total",
            input_data=rolling_avg_rows([None, 10.0]),
            expected_starter=[None, 0.5],
            expected_turnover=[None, 1.5],
            expected_vacancy=[None, 0.25],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="keeps_rates_when_several_small_roles_sum_to_minimum",
            input_data=rolling_avg_rows([2.5] * 4),
            expected_starter=[0.5] * 4,
            expected_turnover=[1.5] * 4,
            expected_vacancy=[0.25] * 4,
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_rates_when_several_roles_sum_below_minimum",
            input_data=rolling_avg_rows([2.4] * 4),
            expected_starter=[None] * 4,
            expected_turnover=[None] * 4,
            expected_vacancy=[None] * 4,
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="nulls_roles_below_1_even_when_workplace_total_is_large",
            input_data=rolling_avg_rows([0.9] * 12),
            expected_starter=[None] * 12,
            expected_turnover=[None] * 12,
            expected_vacancy=[None] * 12,
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="does_not_pool_employees_across_workplaces_or_dates",
            input_data=rolling_avg_rows(
                [6.0, 6.0, 6.0, 12.0],
                workplace_ids=["1", "2", "1", "1"],
                import_dates=[
                    date(2025, 1, 1),
                    date(2025, 1, 1),
                    date(2025, 2, 1),
                    date(2025, 3, 1),
                ],
            ),
            expected_starter=[None, None, None, 0.5],
            expected_turnover=[None, None, None, 1.5],
            expected_vacancy=[None, None, None, 0.25],
        ),
        AddRateColumnsForRollingAvgTestCase(
            id="copies_each_rate_independently_when_some_rates_are_null",
            input_data=rolling_avg_rows(
                [6.0, 6.0],
                starter=[1.0, None],
                turnover=[None, 2.0],
                vacancy=[0.5, 0.5],
            ),
            expected_starter=[1.0, None],
            expected_turnover=[None, 2.0],
            expected_vacancy=[0.5, 0.5],
        ),
    ]


@dataclass
class AddRollingAvgRatesTestCase:
    id: str
    # (label, service, region, import date, employees, vacancies clean,
    #  starter rate, turnover rate, vacancy rate,
    #  expected starter, expected turnover, expected vacancy)
    expected_rows: list[tuple]


CARE_WORKER = PublishedJobRoleLabels.care_worker
SENIOR_CARE_WORKER = PublishedJobRoleLabels.senior_care_worker
DEPUTY_MANAGER = PublishedJobRoleLabels.deputy_manager
REGISTERED_MANAGER = PublishedJobRoleLabels.registered_manager


@dataclass
class TestImputeUtilsData:
    add_rolling_avg_rates_test_cases = [
        AddRollingAvgRatesTestCase(
            id="pools_workplaces_and_uses_vacancies_in_vacancy_denominator",
            expected_rows=[
                # starters 1 and 9, leavers 2 and 3, vacancies 5 and 5 of 10 and 30 employees
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    5,
                    0.1,
                    0.2,
                    0.33,
                    0.25,
                    0.125,
                    0.2,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    30.0,
                    5,
                    0.3,
                    0.1,
                    0.14,
                    0.25,
                    0.125,
                    0.2,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="includes_current_date_and_11_months_before_but_not_12",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2023, 12, 1),
                    10.0,
                    10,
                    1.0,
                    1.0,
                    0.5,
                    1.0,
                    1.0,
                    0.5,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2024, 1, 1),
                    10.0,
                    5,
                    0.5,
                    0.5,
                    0.33,
                    0.75,
                    0.75,
                    3 / 7,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2024, 12, 1),
                    10.0,
                    0,
                    0.0,
                    0.0,
                    0.0,
                    0.25,
                    0.25,
                    0.2,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="level_1_uses_role_service_and_region_when_available",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.5,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.5,
                    None,
                    None,
                    0.5,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.1,
                    None,
                    None,
                    0.1,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="level_2_uses_role_and_service_when_region_has_none",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.2,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.2,
                    None,
                    None,
                    0.2,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "B",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.9,
                    None,
                    None,
                    0.9,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="level_3_uses_role_when_service_has_none",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.3,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "B",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.3,
                    None,
                    None,
                    0.3,
                    None,
                    None,
                ),
                (
                    SENIOR_CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.9,
                    None,
                    None,
                    0.9,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="level_4_uses_role_group_and_service_when_role_has_none",
            expected_rows=[
                (
                    DEPUTY_MANAGER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.4,
                    None,
                    None,
                ),
                (
                    REGISTERED_MANAGER,
                    "A",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.4,
                    None,
                    None,
                    0.4,
                    None,
                    None,
                ),
                (
                    REGISTERED_MANAGER,
                    "B",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.9,
                    None,
                    None,
                    0.9,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="level_5_uses_role_group_when_service_has_none",
            expected_rows=[
                (
                    DEPUTY_MANAGER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.6,
                    None,
                    None,
                ),
                (
                    REGISTERED_MANAGER,
                    "B",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.6,
                    None,
                    None,
                    0.6,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="gives_value_on_date_with_no_submissions_from_window_and_null_once_window_is_empty",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2024, 1, 1),
                    10.0,
                    None,
                    0.5,
                    None,
                    None,
                    0.5,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2024, 2, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.5,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 3, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="keeps_employees_and_vacancies_for_each_measure_separate",
            expected_rows=[
                # starter only: 5 starters of 10 employees; turnover only: 3 leavers of
                # 30; vacancy only: 2 vacancies of 10 employees (row 2's 8 are excluded)
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    2,
                    0.5,
                    None,
                    0.17,
                    0.5,
                    0.1,
                    2 / 12,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    30.0,
                    8,
                    None,
                    0.1,
                    None,
                    0.5,
                    0.1,
                    2 / 12,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="falls_back_past_a_null_region_key",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    None,
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.2,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.2,
                    None,
                    None,
                    0.2,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="falls_back_past_a_null_service_key",
            expected_rows=[
                (
                    CARE_WORKER,
                    None,
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    0.3,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "B",
                    "S",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.3,
                    None,
                    None,
                    0.3,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="leaves_unmapped_label_null_when_it_has_no_data_of_its_own",
            expected_rows=[
                (
                    "Unmapped role",
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    10.0,
                    None,
                    0.4,
                    None,
                    None,
                    0.4,
                    None,
                    None,
                ),
            ],
        ),
        AddRollingAvgRatesTestCase(
            id="gives_no_value_when_summed_employees_are_below_one",
            expected_rows=[
                (
                    CARE_WORKER,
                    "A",
                    "N",
                    date(2025, 1, 1),
                    0.5,
                    0,
                    0.5,
                    0.5,
                    0.0,
                    None,
                    None,
                    None,
                ),
            ],
        ),
    ]


@dataclass
class TotalRollingAvgInputsTestCase:
    id: str
    # (label, service, region, import date, employees, vacancies clean,
    #  starter rate, turnover rate, vacancy rate)
    input_rows: list[tuple]
    # (starter total, starter employees, turnover total, turnover employees,
    #  vacancy total, vacancy employees)
    expected_totals: tuple


@dataclass
class TestImputeUtilsTotalsData:
    total_rolling_avg_inputs_test_cases = [
        TotalRollingAvgInputsTestCase(
            id="totals_each_measure_over_only_its_populated_rows",
            input_rows=[
                (CARE_WORKER, "A", "N", date(2025, 1, 1), 10.0, 2, 0.5, None, 0.17),
                (CARE_WORKER, "A", "N", date(2025, 1, 1), 30.0, 8, None, 0.1, None),
            ],
            expected_totals=(5.0, 10.0, 3.0, 30.0, 2.0, 10.0),
        ),
        TotalRollingAvgInputsTestCase(
            id="totals_zero_when_no_row_is_populated",
            input_rows=[
                (CARE_WORKER, "A", "N", date(2025, 1, 1), 10.0, 2, None, None, None),
            ],
            expected_totals=(0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        ),
    ]


def month(n: int) -> date:
    """Returns the first of the nth month, where month 1 is January 2020."""
    return date(2020 + (n - 1) // 12, (n - 1) % 12 + 1, 1)


@dataclass
class AddImputedRatesTestCase:
    id: str
    # (month number, submitted rate, known rate, rolling average, expected imputed rate)
    rows: list[tuple]


@dataclass
class TestImputedRatesData:
    add_imputed_rates_test_cases = [
        AddImputedRatesTestCase(
            id="moves_known_rate_along_rolling_avg",
            rows=[
                (1, 0.20, 0.20, 0.30, 0.20),
                (2, None, None, 0.36, 0.26),
                (3, None, None, 0.30, 0.20),
            ],
        ),
        AddImputedRatesTestCase(
            id="raises_known_zero_rate_by_adding_the_change",
            rows=[
                (1, 0.00, 0.00, 0.30, 0.00),
                (2, None, None, 0.36, 0.06),
                (3, None, None, 0.30, 0.00),
            ],
        ),
        AddImputedRatesTestCase(
            id="floors_estimate_without_carrying_floor_to_next_row",
            rows=[
                (1, 0.05, 0.05, 0.30, 0.05),
                (2, None, None, 0.22, 0.00),
                (3, None, None, 0.30, 0.05),
            ],
        ),
        AddImputedRatesTestCase(
            id="interpolates_between_known_rates_five_years_apart",
            rows=[
                (1, 0.20, 0.20, 0.30, 0.20),
                (31, None, None, 0.30, 0.30),
                (61, 0.40, 0.40, 0.30, 0.40),
            ],
        ),
        AddImputedRatesTestCase(
            id="leaves_gap_just_over_five_years_null",
            rows=[
                (1, 0.20, 0.20, 0.30, 0.20),
                (31, None, None, 0.30, None),
                (62, 0.40, 0.40, 0.30, 0.40),
            ],
        ),
        AddImputedRatesTestCase(
            id="extrapolates_forwards_exactly_two_years",
            rows=[
                (1, 0.20, 0.20, 0.30, 0.20),
                (25, None, None, 0.30, 0.20),
            ],
        ),
        AddImputedRatesTestCase(
            id="leaves_row_just_over_two_years_after_last_known_null",
            rows=[
                (1, 0.20, 0.20, 0.30, 0.20),
                (26, None, None, 0.30, None),
            ],
        ),
        AddImputedRatesTestCase(
            id="extrapolates_backwards_exactly_two_years",
            rows=[
                (6, None, None, 0.30, 0.20),
                (30, 0.20, 0.20, 0.30, 0.20),
            ],
        ),
        AddImputedRatesTestCase(
            id="leaves_row_just_over_two_years_before_first_known_null",
            rows=[
                (5, None, None, 0.30, None),
                (30, 0.20, 0.20, 0.30, 0.20),
            ],
        ),
        AddImputedRatesTestCase(
            id="keeps_below_base_submitted_rate_without_carrying_it",
            rows=[
                (1, 5.00, None, 0.30, 5.00),
                (2, None, None, 0.40, None),
            ],
        ),
        AddImputedRatesTestCase(
            id="stays_null_when_no_rate_is_known",
            rows=[
                (1, None, None, 0.30, None),
                (2, None, None, 0.40, None),
            ],
        ),
    ]

    # vacancy only: (month number, submitted rate, known rate, rolling average,
    # expected imputed rate)
    add_imputed_vacancy_rates_cap_rows = [
        (1, 0.85, 0.85, 0.30, 0.85),
        (2, None, None, 0.40, 0.90),
        (3, 0.95, None, 0.40, 0.95),
    ]
