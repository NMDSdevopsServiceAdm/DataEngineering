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
        f"{PublishedJobRoleLabels.senior_management}_temp": [999],
        f"{PublishedJobRoleLabels.senior_management}_strt": [2],
        f"{PublishedJobRoleLabels.senior_management}_stop": [3],
        f"{PublishedJobRoleLabels.senior_management}_vacy": [4],
        f"{PublishedJobRoleLabels.senior_management}_emp": [54],
        f"{PublishedJobRoleLabels.registered_manager}_strt": [3],
        f"{PublishedJobRoleLabels.registered_manager}_stop": [4],
        f"{PublishedJobRoleLabels.registered_manager}_vacy": [5],
        f"{PublishedJobRoleLabels.registered_manager}_emp": [55],
        f"{PublishedJobRoleLabels.social_worker}_strt": [4],
        f"{PublishedJobRoleLabels.social_worker}_stop": [5],
        f"{PublishedJobRoleLabels.social_worker}_vacy": [6],
        f"{PublishedJobRoleLabels.social_worker}_emp": [56],
        f"{PublishedJobRoleLabels.senior_care_worker}_strt": [5],
        f"{PublishedJobRoleLabels.senior_care_worker}_stop": [6],
        f"{PublishedJobRoleLabels.senior_care_worker}_vacy": [7],
        f"{PublishedJobRoleLabels.senior_care_worker}_emp": [57],
        f"{PublishedJobRoleLabels.care_worker}_strt": [6],
        f"{PublishedJobRoleLabels.care_worker}_stop": [7],
        f"{PublishedJobRoleLabels.care_worker}_vacy": [8],
        f"{PublishedJobRoleLabels.care_worker}_emp": [58],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_strt": [7],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_stop": [8],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_vacy": [9],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_emp": [59],
        f"{PublishedJobRoleLabels.occupational_therapist}_strt": [8],
        f"{PublishedJobRoleLabels.occupational_therapist}_stop": [9],
        f"{PublishedJobRoleLabels.occupational_therapist}_vacy": [10],
        f"{PublishedJobRoleLabels.occupational_therapist}_emp": [60],
        f"{PublishedJobRoleLabels.registered_nurse}_strt": [9],
        f"{PublishedJobRoleLabels.registered_nurse}_stop": [10],
        f"{PublishedJobRoleLabels.registered_nurse}_vacy": [11],
        f"{PublishedJobRoleLabels.registered_nurse}_emp": [61],
        f"{PublishedJobRoleLabels.allied_health_professional}_strt": [10],
        f"{PublishedJobRoleLabels.allied_health_professional}_stop": [11],
        f"{PublishedJobRoleLabels.allied_health_professional}_vacy": [12],
        f"{PublishedJobRoleLabels.allied_health_professional}_emp": [62],
        f"{PublishedJobRoleLabels.deputy_manager}_strt": [11],
        f"{PublishedJobRoleLabels.deputy_manager}_stop": [12],
        f"{PublishedJobRoleLabels.deputy_manager}_vacy": [13],
        f"{PublishedJobRoleLabels.deputy_manager}_emp": [63],
        f"{PublishedJobRoleLabels.support_worker}_strt": [12],
        f"{PublishedJobRoleLabels.support_worker}_stop": [13],
        f"{PublishedJobRoleLabels.support_worker}_vacy": [14],
        f"{PublishedJobRoleLabels.support_worker}_emp": [64],
        f"{PublishedJobRoleLabels.other_managers}_strt": [13],
        f"{PublishedJobRoleLabels.other_managers}_stop": [14],
        f"{PublishedJobRoleLabels.other_managers}_vacy": [15],
        f"{PublishedJobRoleLabels.other_managers}_emp": [65],
        f"{PublishedJobRoleLabels.other_regulated_professions}_strt": [14],
        f"{PublishedJobRoleLabels.other_regulated_professions}_stop": [15],
        f"{PublishedJobRoleLabels.other_regulated_professions}_vacy": [16],
        f"{PublishedJobRoleLabels.other_regulated_professions}_emp": [66],
        f"{PublishedJobRoleLabels.other_direct_care}_strt": [15],
        f"{PublishedJobRoleLabels.other_direct_care}_stop": [16],
        f"{PublishedJobRoleLabels.other_direct_care}_vacy": [17],
        f"{PublishedJobRoleLabels.other_direct_care}_emp": [67],
        f"{PublishedJobRoleLabels.other}_strt": [None],
        f"{PublishedJobRoleLabels.other}_stop": [None],
        f"{PublishedJobRoleLabels.other}_vacy": [None],
        f"{PublishedJobRoleLabels.other}_emp": [None],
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
        SLVCols.ascwds_workplace_employees: [
            54,
            55,
            56,
            57,
            58,
            59,
            60,
            61,
            62,
            63,
            64,
            65,
            66,
            67,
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
        f"{PublishedJobRoleLabels.senior_management}_emp": [51, 151],
        f"{PublishedJobRoleLabels.registered_manager}_strt": [2, 102],
        f"{PublishedJobRoleLabels.registered_manager}_stop": [2, 102],
        f"{PublishedJobRoleLabels.registered_manager}_vacy": [2, 102],
        f"{PublishedJobRoleLabels.registered_manager}_emp": [52, 152],
        f"{PublishedJobRoleLabels.social_worker}_strt": [3, 103],
        f"{PublishedJobRoleLabels.social_worker}_stop": [3, 103],
        f"{PublishedJobRoleLabels.social_worker}_vacy": [3, 103],
        f"{PublishedJobRoleLabels.social_worker}_emp": [53, 153],
        f"{PublishedJobRoleLabels.senior_care_worker}_strt": [4, 104],
        f"{PublishedJobRoleLabels.senior_care_worker}_stop": [4, 104],
        f"{PublishedJobRoleLabels.senior_care_worker}_vacy": [4, 104],
        f"{PublishedJobRoleLabels.senior_care_worker}_emp": [54, 154],
        f"{PublishedJobRoleLabels.care_worker}_strt": [5, 105],
        f"{PublishedJobRoleLabels.care_worker}_stop": [5, 105],
        f"{PublishedJobRoleLabels.care_worker}_vacy": [5, 105],
        f"{PublishedJobRoleLabels.care_worker}_emp": [55, 155],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_strt": [6, 106],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_stop": [6, 106],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_vacy": [6, 106],
        f"{PublishedJobRoleLabels.community_support_and_outreach}_emp": [56, 156],
        f"{PublishedJobRoleLabels.occupational_therapist}_strt": [7, 107],
        f"{PublishedJobRoleLabels.occupational_therapist}_stop": [7, 107],
        f"{PublishedJobRoleLabels.occupational_therapist}_vacy": [7, 107],
        f"{PublishedJobRoleLabels.occupational_therapist}_emp": [57, 157],
        f"{PublishedJobRoleLabels.registered_nurse}_strt": [8, 108],
        f"{PublishedJobRoleLabels.registered_nurse}_stop": [8, 108],
        f"{PublishedJobRoleLabels.registered_nurse}_vacy": [8, 108],
        f"{PublishedJobRoleLabels.registered_nurse}_emp": [58, 158],
        f"{PublishedJobRoleLabels.allied_health_professional}_strt": [9, 109],
        f"{PublishedJobRoleLabels.allied_health_professional}_stop": [9, 109],
        f"{PublishedJobRoleLabels.allied_health_professional}_vacy": [9, 109],
        f"{PublishedJobRoleLabels.allied_health_professional}_emp": [59, 159],
        f"{PublishedJobRoleLabels.deputy_manager}_strt": [10, 110],
        f"{PublishedJobRoleLabels.deputy_manager}_stop": [10, 110],
        f"{PublishedJobRoleLabels.deputy_manager}_vacy": [10, 110],
        f"{PublishedJobRoleLabels.deputy_manager}_emp": [60, 160],
        f"{PublishedJobRoleLabels.support_worker}_strt": [11, 111],
        f"{PublishedJobRoleLabels.support_worker}_stop": [11, 111],
        f"{PublishedJobRoleLabels.support_worker}_vacy": [11, 111],
        f"{PublishedJobRoleLabels.support_worker}_emp": [61, 161],
        f"{PublishedJobRoleLabels.other_managers}_strt": [12, 112],
        f"{PublishedJobRoleLabels.other_managers}_stop": [12, 112],
        f"{PublishedJobRoleLabels.other_managers}_vacy": [12, 112],
        f"{PublishedJobRoleLabels.other_managers}_emp": [62, 162],
        f"{PublishedJobRoleLabels.other_regulated_professions}_strt": [13, 113],
        f"{PublishedJobRoleLabels.other_regulated_professions}_stop": [13, 113],
        f"{PublishedJobRoleLabels.other_regulated_professions}_vacy": [13, 113],
        f"{PublishedJobRoleLabels.other_regulated_professions}_emp": [63, 163],
        f"{PublishedJobRoleLabels.other_direct_care}_strt": [14, 114],
        f"{PublishedJobRoleLabels.other_direct_care}_stop": [14, 114],
        f"{PublishedJobRoleLabels.other_direct_care}_vacy": [14, 114],
        f"{PublishedJobRoleLabels.other_direct_care}_emp": [64, 164],
        f"{PublishedJobRoleLabels.other}_strt": [15, 115],
        f"{PublishedJobRoleLabels.other}_stop": [15, 115],
        f"{PublishedJobRoleLabels.other}_vacy": [15, 115],
        f"{PublishedJobRoleLabels.other}_emp": [65, 165],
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
        SLVCols.ascwds_workplace_employees: [
            51,
            52,
            53,
            54,
            55,
            56,
            57,
            58,
            59,
            60,
            61,
            62,
            63,
            64,
            65,
        ]
        + [151, 152, 153, 154, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164, 165],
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
            id="merges_emp_and_temp_suffixes_into_separate_other_columns",
            input_data={
                AWPClean.job_role_02_employees: 2,
                AWPClean.job_role_03_employees: 3,
                AWPClean.job_role_02_temporary: 20,
                AWPClean.job_role_03_temporary: 30,
            },
            expected_data={
                "jr1001emp": 5,
                "jr1001temp": 50,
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
