from dataclasses import dataclass
from datetime import date
from typing import Any

import pytest

from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.column_names.publication_columns import PublicationColumns as Pub
from utils.column_values.categorical_column_values import (
    PrimaryServiceType,
    PublishedJobGroupLabels,
    PublishedMainService,
    PublishedRegion,
)


@dataclass
class ReducedDataFilterTestCase:
    id: str
    today: date | None
    fy_start_month: int
    lookback_fy_years: int
    quarter_months: tuple[int, ...]
    input_data: list[date]
    expected: list[bool]
    cutoff_date: date | None = None

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


reduced_data_filter_test_cases = [
    ReducedDataFilterTestCase(
        id="default args",
        today=date(2024, 6, 15),
        fy_start_month=4,
        lookback_fy_years=2,
        quarter_months=(1, 4, 7, 10),
        input_data=[
            date(2021, 4, 1), # before monthly_start but quarterly rule matches -> included
            date(2021, 5, 1), # before monthly_start, non-quarter -> excluded
            date(2022, 3, 31), # before monthly_start and quarterly rule does not match -> excluded
            date(2022, 4, 1), # at boundary (monthly_start) -> included
            date(2023, 6, 1), # within range -> included
        ],
        expected=[True, False, False, True, True],
    ),
    ReducedDataFilterTestCase(
        id="non_default_args",
        today=date(2024, 6, 15),
        fy_start_month=1,
        lookback_fy_years=1,
        quarter_months=(3, 6, 9, 12),
        input_data=[
            date(2022, 1, 1), # before monthly_start, non-quarter -> excluded
            date(2022, 2, 1), # before monthly_start, non-quarter -> excluded
            date(2022, 12, 1), # before monthly_start but quarterly rule matches -> included
            date(2023, 3, 1), # before monthly_start and quarterly rule matches -> included
            date(2024, 6, 1), # within range -> included
        ],
        expected=[False, False, True, True, True],
    ),
    ReducedDataFilterTestCase(
        id="today_defaults_to_current_date",
        today=None,
        fy_start_month=4,
        lookback_fy_years=2,
        quarter_months=(1, 4, 7, 10),
        input_data=[
            date.today(),  # should be included as it's the current date
            date(2021, 4, 1), # before monthly_start but quarterly rule matches -> included
            date(2021, 5, 1), # before monthly_start, non-quarter -> excluded
        ],
        expected=[True, True, False],
    ),
    ReducedDataFilterTestCase(
        id="cutoff_date_excludes_rows_before_given_date",
        today=date(2024, 6, 15),
        fy_start_month=4,
        lookback_fy_years=2,
        quarter_months=(1, 4, 7, 10),
        cutoff_date=date(2020, 4, 1),
        input_data=[
            date(2019, 4, 1), # quarterly rule matches but before cutoff_date -> excluded
            date(2020, 3, 31), # immediately before cutoff date -> excluded
            date(2020, 4, 1), # at cutoff_date, quarterly rule matches -> included
            date(2021, 4, 1), # before monthly_start but quarterly rule matches -> included
            date(2022, 4, 1), # at boundary (monthly_start) -> included
            date(2023, 6, 1), # within range -> included
        ],
        expected=[False, False, True, True, True, True],
    ),
]  # fmt: skip

default_lookback_input_dates = [
    date(2024, 4, 1),  # before monthly_start, quarterly month -> included
    date(2024, 5, 1),  # before monthly_start, non-quarter -> excluded
    date(2025, 3, 1),  # before monthly_start, non-quarter -> excluded
    date(2025, 4, 1),  # at boundary (monthly_start) -> included
    date(2025, 5, 1),  # within range -> included
]
default_lookback_expected = [True, False, False, True, True]


@dataclass
class RetentionCutoffDateTestCase:
    id: str
    today: date
    expected: date

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


retention_cutoff_date_test_cases = [
    RetentionCutoffDateTestCase(
        id="before_april_uses_previous_financial_year",
        today=date(2026, 3, 31),
        expected=date(2019, 4, 1),
    ),
    RetentionCutoffDateTestCase(
        id="from_april_uses_current_financial_year",
        today=date(2026, 4, 1),
        expected=date(2020, 4, 1),
    ),
]


@dataclass
class HasConsistentServiceSinceDateTestCase:
    id: str
    from_date: date
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


_CH_NURSING = PrimaryServiceType.care_home_with_nursing
_CH_ONLY = PrimaryServiceType.care_home_only
_CH_NON_RES = PrimaryServiceType.non_residential

has_consistent_service_since_date_test_cases = [
    HasConsistentServiceSinceDateTestCase(
        id="true_when_always_a_care_home_in_the_window",
        from_date=date(2025, 4, 1),
        expected_data=[
            ("1-001", date(2025, 4, 1), _CH_NURSING, True),
            ("1-001", date(2026, 4, 1), _CH_ONLY, True),
        ],
    ),
    HasConsistentServiceSinceDateTestCase(
        id="true_when_never_a_care_home_in_the_window",
        from_date=date(2025, 4, 1),
        expected_data=[
            ("1-002", date(2025, 4, 1), _CH_NON_RES, True),
            ("1-002", date(2026, 4, 1), _CH_NON_RES, True),
        ],
    ),
    HasConsistentServiceSinceDateTestCase(
        id="false_when_care_home_status_changes_in_the_window",
        from_date=date(2025, 4, 1),
        expected_data=[
            ("1-003", date(2025, 4, 1), _CH_NURSING, False),
            ("1-003", date(2026, 4, 1), _CH_NON_RES, False),
        ],
    ),
    HasConsistentServiceSinceDateTestCase(
        id="ignores_a_status_change_before_the_window",
        from_date=date(2026, 4, 1),
        expected_data=[
            ("1-004", date(2025, 4, 1), _CH_NURSING, True),
            ("1-004", date(2026, 4, 1), _CH_NON_RES, True),
            ("1-004", date(2026, 5, 1), _CH_NON_RES, True),
        ],
    ),
    HasConsistentServiceSinceDateTestCase(
        id="ignores_a_null_service_type_in_the_window",
        from_date=date(2025, 4, 1),
        expected_data=[
            ("1-006", date(2025, 4, 1), _CH_ONLY, True),
            ("1-006", date(2026, 4, 1), None, True),
        ],
    ),
    HasConsistentServiceSinceDateTestCase(
        id="false_when_there_are_no_rows_in_the_window",
        from_date=date(2027, 4, 1),
        expected_data=[("1-005", date(2025, 4, 1), _CH_NURSING, False)],
    ),
]


@dataclass
class HasContinuousDataSinceDateTestCase:
    id: str
    column_name: str
    from_date: date
    column_alias: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


has_continuous_data_since_date_test_cases = [
    HasContinuousDataSinceDateTestCase(
        id="true_when_no_nulls_in_the_checked_column_since_cutoff",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 5.0, None, True),
            ("1-001", date(2022, 7, 1), 6.0, None, True),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="false_when_the_checked_column_has_a_null_since_cutoff",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-002", date(2021, 7, 1), None, 3.0, False),
            ("1-002", date(2022, 7, 1), 5.0, 4.0, False),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="false_for_location_with_no_rows_on_or_after_cutoff",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-003", date(2020, 7, 1), 5.0, 5.0, False),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="honours_the_column_name_argument",
        column_name=IndCQC.ct_non_res_care_workers_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-004", date(2021, 7, 1), None, 3.0, True),
            ("1-004", date(2022, 7, 1), None, 4.0, True),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="honours_a_non_default_column_alias",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2025, 4, 1),
        column_alias=Pub.ct_has_data_medium,
        expected_data=[
            ("1-005", date(2025, 4, 1), 5.0, None, True),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="false_for_location_missing_a_period_another_location_has",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-006", date(2021, 7, 1), 5.0, None, False),
            ("1-006", date(2022, 7, 1), 5.0, None, False),
            ("1-007", date(2021, 7, 1), 5.0, None, True),
            ("1-007", date(2022, 7, 1), 5.0, None, True),
            ("1-007", date(2023, 7, 1), 5.0, None, True),
        ],
    ),
    HasContinuousDataSinceDateTestCase(
        id="duplicate_rows_at_the_same_date_do_not_inflate_the_count",
        column_name=IndCQC.ct_care_home_total_employed_imputed,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_has_data_long,
        expected_data=[
            ("1-008", date(2021, 7, 1), None, None, True),
            ("1-008", date(2021, 7, 1), 5.0, None, True),
            ("1-008", date(2022, 7, 1), 6.0, None, True),
        ],
    ),
]


@dataclass
class AddDispersionFilterTestCase:
    id: str
    column_names: list[str]
    from_date: date
    column_alias: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


CT_EMPLOYED_COLUMNS = [
    IndCQC.ct_care_home_total_employed_imputed,
    IndCQC.ct_non_res_care_workers_employed_imputed,
]

add_dispersion_filter_test_cases = [
    AddDispersionFilterTestCase(
        id="false_only_for_the_location_swinging_beyond_two_standard_deviations",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 100.0, None, True),
            ("1-001", date(2022, 7, 1), 100.0, None, True),
            ("1-002", date(2021, 7, 1), 100.0, None, True),
            ("1-002", date(2022, 7, 1), 110.0, None, True),
            ("1-003", date(2021, 7, 1), 100.0, None, True),
            ("1-003", date(2022, 7, 1), 90.0, None, True),
            ("1-004", date(2021, 7, 1), 200.0, None, True),
            ("1-004", date(2022, 7, 1), 220.0, None, True),
            ("1-005", date(2021, 7, 1), 50.0, None, True),
            ("1-005", date(2022, 7, 1), 55.0, None, True),
            ("1-006", date(2021, 7, 1), 80.0, None, True),
            ("1-006", date(2022, 7, 1), 76.0, None, True),
            ("1-007", date(2021, 7, 1), 100.0, None, True),
            ("1-007", date(2022, 7, 1), 105.0, None, True),
            ("1-008", date(2021, 7, 1), 10.0, None, False),
            ("1-008", date(2022, 7, 1), 500.0, None, False),
        ],
    ),
    AddDispersionFilterTestCase(
        # 1-006's dispersion of 1.2 is outside the care home locations' own
        # boundaries, but inside the boundaries of the two columns pooled.
        id="scores_each_source_column_against_its_own_population_of_locations",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 100.0, None, True),
            ("1-001", date(2022, 7, 1), 100.0, None, True),
            ("1-002", date(2021, 7, 1), 100.0, None, True),
            ("1-002", date(2022, 7, 1), 100.0, None, True),
            ("1-003", date(2021, 7, 1), 100.0, None, True),
            ("1-003", date(2022, 7, 1), 100.0, None, True),
            ("1-004", date(2021, 7, 1), 100.0, None, True),
            ("1-004", date(2022, 7, 1), 100.0, None, True),
            ("1-005", date(2021, 7, 1), 100.0, None, True),
            ("1-005", date(2022, 7, 1), 100.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, False),
            ("1-006", date(2022, 7, 1), 40.0, None, False),
            ("1-007", date(2021, 7, 1), None, 10.0, True),
            ("1-007", date(2022, 7, 1), None, 10.0, True),
            ("1-008", date(2021, 7, 1), None, 10.0, True),
            ("1-008", date(2022, 7, 1), None, 20.0, True),
            ("1-009", date(2021, 7, 1), None, 10.0, True),
            ("1-009", date(2022, 7, 1), None, 30.0, True),
            ("1-010", date(2021, 7, 1), None, 10.0, True),
            ("1-010", date(2022, 7, 1), None, 40.0, True),
            ("1-011", date(2021, 7, 1), None, 10.0, True),
            ("1-011", date(2022, 7, 1), None, 60.0, True),
            ("1-012", date(2021, 7, 1), None, 10.0, True),
            ("1-012", date(2022, 7, 1), None, 100.0, True),
        ],
    ),
    AddDispersionFilterTestCase(
        # 1-006 repeats one import date over three job role rows. Averaged over
        # rows its dispersion would be 1.714 not 1.2, putting it outside the
        # boundaries the other five locations set.
        id="repeated_job_role_rows_do_not_bias_the_mean",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 10.0, None, True),
            ("1-001", date(2022, 7, 1), 40.0, None, True),
            ("1-002", date(2021, 7, 1), 10.0, None, True),
            ("1-002", date(2022, 7, 1), 40.0, None, True),
            ("1-003", date(2021, 7, 1), 10.0, None, True),
            ("1-003", date(2022, 7, 1), 40.0, None, True),
            ("1-004", date(2021, 7, 1), 10.0, None, True),
            ("1-004", date(2022, 7, 1), 40.0, None, True),
            ("1-005", date(2021, 7, 1), 10.0, None, True),
            ("1-005", date(2022, 7, 1), 40.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, True),
            ("1-006", date(2022, 7, 1), 40.0, None, True),
        ],
    ),
    AddDispersionFilterTestCase(
        id="false_for_a_location_with_no_data_in_the_window",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 10.0, None, True),
            ("1-001", date(2022, 7, 1), 40.0, None, True),
            ("1-002", date(2021, 7, 1), 10.0, None, True),
            ("1-002", date(2022, 7, 1), 40.0, None, True),
            ("1-003", date(2021, 7, 1), 10.0, None, True),
            ("1-003", date(2022, 7, 1), 40.0, None, True),
            ("1-004", date(2021, 7, 1), 10.0, None, True),
            ("1-004", date(2022, 7, 1), 40.0, None, True),
            ("1-005", date(2021, 7, 1), 10.0, None, True),
            ("1-005", date(2022, 7, 1), 40.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, True),
            ("1-006", date(2022, 7, 1), 40.0, None, True),
            ("1-007", date(2021, 7, 1), None, None, False),
            ("1-008", date(2020, 7, 1), 10.0, None, False),
            ("1-008", date(2020, 7, 1), 40.0, None, False),
        ],
    ),
    AddDispersionFilterTestCase(
        # 1-006 has only one import date in the window, so its trivial zero
        # dispersion must not be treated as evidence of stability - the flat
        # population here means it would otherwise land exactly on the
        # boundary and pass.
        id="false_for_a_location_with_only_one_import_date_in_the_window",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 100.0, None, True),
            ("1-001", date(2022, 7, 1), 100.0, None, True),
            ("1-002", date(2021, 7, 1), 100.0, None, True),
            ("1-002", date(2022, 7, 1), 100.0, None, True),
            ("1-003", date(2021, 7, 1), 100.0, None, True),
            ("1-003", date(2022, 7, 1), 100.0, None, True),
            ("1-004", date(2021, 7, 1), 100.0, None, True),
            ("1-004", date(2022, 7, 1), 100.0, None, True),
            ("1-005", date(2021, 7, 1), 100.0, None, True),
            ("1-005", date(2022, 7, 1), 100.0, None, True),
            ("1-006", date(2021, 7, 1), 50.0, None, False),
        ],
    ),
    AddDispersionFilterTestCase(
        # A zero mean gives an undefined dispersion, which must not propagate
        # into the boundaries and fail every other location.
        id="false_for_a_location_reporting_zero_at_every_import_date",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2021, 7, 1),
        column_alias=Pub.ct_dispersion_filter_long,
        expected_data=[
            ("1-001", date(2021, 7, 1), 10.0, None, True),
            ("1-001", date(2022, 7, 1), 40.0, None, True),
            ("1-002", date(2021, 7, 1), 10.0, None, True),
            ("1-002", date(2022, 7, 1), 40.0, None, True),
            ("1-003", date(2021, 7, 1), 10.0, None, True),
            ("1-003", date(2022, 7, 1), 40.0, None, True),
            ("1-004", date(2021, 7, 1), 10.0, None, True),
            ("1-004", date(2022, 7, 1), 40.0, None, True),
            ("1-005", date(2021, 7, 1), 10.0, None, True),
            ("1-005", date(2022, 7, 1), 40.0, None, True),
            ("1-006", date(2021, 7, 1), 10.0, None, True),
            ("1-006", date(2022, 7, 1), 40.0, None, True),
            ("1-007", date(2021, 7, 1), 0.0, None, False),
            ("1-007", date(2022, 7, 1), 0.0, None, False),
        ],
    ),
    AddDispersionFilterTestCase(
        # 1-006's spike is before from_date. Counting it would give a dispersion
        # of 2.25 and fail the location.
        id="ignores_import_dates_before_from_date",
        column_names=CT_EMPLOYED_COLUMNS,
        from_date=date(2025, 4, 1),
        column_alias=Pub.ct_dispersion_filter_medium,
        expected_data=[
            ("1-001", date(2024, 4, 1), 100.0, None, True),
            ("1-001", date(2025, 4, 1), 100.0, None, True),
            ("1-001", date(2026, 4, 1), 100.0, None, True),
            ("1-002", date(2024, 4, 1), 100.0, None, True),
            ("1-002", date(2025, 4, 1), 100.0, None, True),
            ("1-002", date(2026, 4, 1), 100.0, None, True),
            ("1-003", date(2024, 4, 1), 100.0, None, True),
            ("1-003", date(2025, 4, 1), 100.0, None, True),
            ("1-003", date(2026, 4, 1), 100.0, None, True),
            ("1-004", date(2024, 4, 1), 100.0, None, True),
            ("1-004", date(2025, 4, 1), 100.0, None, True),
            ("1-004", date(2026, 4, 1), 100.0, None, True),
            ("1-005", date(2024, 4, 1), 100.0, None, True),
            ("1-005", date(2025, 4, 1), 100.0, None, True),
            ("1-005", date(2026, 4, 1), 100.0, None, True),
            ("1-006", date(2024, 4, 1), 1000.0, None, True),
            ("1-006", date(2025, 4, 1), 100.0, None, True),
            ("1-006", date(2026, 4, 1), 100.0, None, True),
        ],
    ),
]


@dataclass
class AggregateToPublicationRowsTestCase:
    id: str
    input_data: list[Any]
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


_ALL_TRUE_FILTERS = (True,) * 9
_FAILS_CONSISTENT_SERVICE_FILTERS = (False,) * 3 + (True,) * 6
_NURSE_LONDON_CARE_HOME = ("Registered nurse", "London", "Care home service")

aggregate_to_publication_rows_test_cases = [
    AggregateToPublicationRowsTestCase(
        id="publication_columns_include_rows_that_assessment_columns_exclude",
        input_data=[
            (
                "1-001",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-002",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                20.0,
                8.0,
                *_FAILS_CONSISTENT_SERVICE_FILTERS,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                30.0,
                2,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                13.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # 1-003 passes the long term filters but fails medium and short term -
        # each term's assessment columns must reflect only its own filters.
        id="each_term_filters_independently_of_the_other_two",
        input_data=[
            (
                "1-003",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                True,  # consistent_service_long
                True,  # consistent_service_medium
                True,  # consistent_service_short
                True,  # ct_has_data_long
                False,  # ct_has_data_medium
                True,  # ct_has_data_short
                True,  # ct_dispersion_filter_long
                True,  # ct_dispersion_filter_medium
                False,  # ct_dispersion_filter_short
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                1,
                10.0,
                1,
                5.0,
                0.0,
                0,
                0.0,
                0.0,
                0,
                0.0,
                5.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # 1-010 changed service type inside the medium term window only - each
        # term uses its own consistent service flag.
        id="each_term_uses_its_own_consistent_service_flag",
        input_data=[
            (
                "1-010",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                True,  # consistent_service_long
                False,  # consistent_service_medium
                True,  # consistent_service_short
                *(True,) * 6,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                1,
                10.0,
                1,
                5.0,
                0.0,
                0,
                0.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # Both rows are the same location - locationid_count must
        # count distinct locations, not rows, and its location-level CT value
        # once, while filled posts still sum across both.
        id="counts_distinct_locations_not_rows",
        input_data=[
            (
                "1-004",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-004",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                15.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                25.0,
                1,
                25.0,
                1,
                5.0,
                25.0,
                1,
                5.0,
                25.0,
                1,
                5.0,
                5.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # Same location and identical on every column except the one grouping
        # key each row changes in turn - each row must stay its own output
        # row, proving the group_by is keyed on all four columns, not just
        # whichever one two rows happen to share.
        id="rows_are_kept_separate_when_any_single_grouping_key_differs",
        input_data=[
            (
                "1-005",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-005",
                date(2026, 4, 1),  # differs: import date
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-005",
                date(2025, 4, 1),
                "Care worker",  # differs: job role
                "London",
                "Care home service",
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-005",
                date(2025, 4, 1),
                "Registered nurse",
                "South West",  # differs: region
                "Care home service",
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-005",
                date(2025, 4, 1),
                "Registered nurse",
                "London",
                "Non-residential service",  # differs: service type
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                1,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
            (
                date(2026, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                1,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
            (
                date(2025, 4, 1),
                "Care worker",
                "London",
                "Care home service",
                10.0,
                1,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
            (
                date(2025, 4, 1),
                "Registered nurse",
                "South West",
                "Care home service",
                10.0,
                1,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
            (
                date(2025, 4, 1),
                "Registered nurse",
                "London",
                "Non-residential service",
                10.0,
                1,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                10.0,
                1,
                5.0,
                5.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # 1-007 has two rows (CT 5.0 each) and 1-008 has one (CT 3.0) - each
        # location's CT value counts once, so 5.0 + 3.0 rather than 5.0 + 5.0 + 3.0.
        id="ct_total_counts_each_location_once_across_multiple_locations",
        input_data=[
            (
                "1-007",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-007",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                15.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-008",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                20.0,
                3.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                45.0,
                2,
                45.0,
                2,
                8.0,
                45.0,
                2,
                8.0,
                45.0,
                2,
                8.0,
                8.0,
            ),
        ],
    ),
    AggregateToPublicationRowsTestCase(
        # Every row of 1-009 fails the consistent service filters, so it adds
        # nothing to any term's CT total however many rows it has.
        id="ct_total_is_zero_when_a_location_fails_the_filters_on_all_its_rows",
        input_data=[
            (
                "1-009",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                10.0,
                5.0,
                *_FAILS_CONSISTENT_SERVICE_FILTERS,
            ),
            (
                "1-009",
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                15.0,
                5.0,
                *_FAILS_CONSISTENT_SERVICE_FILTERS,
            ),
        ],
        expected_data=[
            (
                date(2025, 4, 1),
                *_NURSE_LONDON_CARE_HOME,
                25.0,
                1,
                0.0,
                0,
                0.0,
                0.0,
                0,
                0.0,
                0.0,
                0,
                0.0,
                5.0,
            ),
        ],
    ),
]


def _all_terms_metrics(
    filled_posts: float, locationid_count: int, ct_total_employed: float
) -> tuple:
    """Publication + long/medium/short assessment metrics and the unfiltered CT
    total, identical across all three terms since every input row's filters
    pass in these tests."""
    return (
        filled_posts,
        locationid_count,
        filled_posts,
        locationid_count,
        ct_total_employed,
        filled_posts,
        locationid_count,
        ct_total_employed,
        filled_posts,
        locationid_count,
        ct_total_employed,
        ct_total_employed,
    )


@dataclass
class AddRowsForPublicationGroupsTestCase:
    id: str
    input_data: list[Any]
    expected_row_count: int
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


_CARE_HOME_WITH_NURSING = PrimaryServiceType.care_home_with_nursing
_NON_RESIDENTIAL = PrimaryServiceType.non_residential
_DIRECT_CARE = PublishedJobGroupLabels.direct_care
_REGULATED_PROFESSIONS = PublishedJobGroupLabels.regulated_professions

add_rows_for_publication_groups_test_cases = [
    AddRowsForPublicationGroupsTestCase(
        # One location in the same job group in two import dates must give one
        # job group row per import date, not one row overall.
        id="adds_one_row_per_job_group_per_import_date_region_and_service_type",
        input_data=[
            (
                "4-001",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "4-001",
                date(2026, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                12.0,
                6.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 3 job role labels (1 job role, 1 job group and "All job roles") x 2
        # import dates x 2 regions (incl. England) x 3 service types (incl.
        # both rollups) = 36 rows; only the job group rows are spelled out.
        expected_row_count=36,
        expected_data=[
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(10.0, 1, 5.0),
            ),
            (
                date(2026, 4, 1),
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(12.0, 1, 6.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # A multi-job-role location counts once for "All job roles", not per role.
        id="all_job_roles_row_counts_a_multi_job_role_location_once_not_per_role",
        input_data=[
            (
                "1-001",
                date(2025, 4, 1),
                "Registered nurse",
                _REGULATED_PROFESSIONS,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "1-001",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                20.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 5 job role labels (2 job roles, 2 job groups and "All job roles") x
        # 2 regions (incl. England) x 3 service types (incl. both rollups) =
        # 30 rows; only the row that proves the count doesn't double is worth
        # spelling out.
        expected_row_count=30,
        expected_data=[
            (
                date(2025, 4, 1),
                PublishedJobGroupLabels.all_job_roles,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(30.0, 1, 5.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # "All CQC care homes" must exclude non-residential locations.
        id="all_cqc_care_homes_excludes_non_residential_locations",
        input_data=[
            (
                "2-001",
                date(2025, 4, 1),
                "Registered nurse",
                _REGULATED_PROFESSIONS,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "2-002",
                date(2025, 4, 1),
                "Registered nurse",
                _REGULATED_PROFESSIONS,
                "London",
                _NON_RESIDENTIAL,
                15.0,
                6.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 3 job role labels (1 job role, 1 job group and "All job roles") x 2
        # regions (incl. England) x 4 service types (both real, plus both
        # rollups) = 24 rows; only the pair that proves the inclusion/exclusion
        # split is worth spelling out.
        expected_row_count=24,
        expected_data=[
            (
                date(2025, 4, 1),
                "Registered nurse",
                "London",
                PublishedMainService.all_locations,
                *_all_terms_metrics(25.0, 2, 11.0),
            ),
            (
                date(2025, 4, 1),
                "Registered nurse",
                "London",
                PublishedMainService.all_care_homes,
                *_all_terms_metrics(10.0, 1, 5.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # England must sum two real regions once each, not double-count.
        id="england_row_sums_across_multiple_real_regions_without_double_counting",
        input_data=[
            (
                "3-001",
                date(2025, 4, 1),
                "Registered nurse",
                _REGULATED_PROFESSIONS,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "3-002",
                date(2025, 4, 1),
                "Registered nurse",
                _REGULATED_PROFESSIONS,
                "South West",
                _CARE_HOME_WITH_NURSING,
                12.0,
                6.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 3 job role labels (1 job role, 1 job group and "All job roles") x 3
        # regions (incl. England) x 3 service types (incl. both rollups) = 27
        # rows; only the England row that proves the two real regions are
        # summed once each is worth spelling out: 22/2/11 = London (10/1/5) +
        # South West (12/1/6).
        expected_row_count=27,
        expected_data=[
            (
                date(2025, 4, 1),
                "Registered nurse",
                PublishedRegion.england,
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(22.0, 2, 11.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # Each job group row is labelled with the job group's own value, not
        # the job role it came from.
        id="job_group_rows_use_existing_job_group_labels",
        input_data=[
            (
                "5-001",
                date(2025, 4, 1),
                "Care worker",
                PublishedJobGroupLabels.direct_care,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "5-001",
                date(2025, 4, 1),
                "Senior management",
                PublishedJobGroupLabels.managers,
                "London",
                _CARE_HOME_WITH_NURSING,
                20.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "5-001",
                date(2025, 4, 1),
                "Registered nurse",
                PublishedJobGroupLabels.regulated_professions,
                "London",
                _CARE_HOME_WITH_NURSING,
                30.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "5-001",
                date(2025, 4, 1),
                "Admin staff",
                PublishedJobGroupLabels.other,
                "London",
                _CARE_HOME_WITH_NURSING,
                40.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 9 job role labels (4 job roles, 4 job groups and "All job roles") x
        # 2 regions (incl. England) x 3 service types (incl. both rollups) =
        # 54 rows; only the four job group rows are spelled out.
        expected_row_count=54,
        expected_data=[
            (
                date(2025, 4, 1),
                PublishedJobGroupLabels.direct_care,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(10.0, 1, 5.0),
            ),
            (
                date(2025, 4, 1),
                PublishedJobGroupLabels.managers,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(20.0, 1, 5.0),
            ),
            (
                date(2025, 4, 1),
                PublishedJobGroupLabels.regulated_professions,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(30.0, 1, 5.0),
            ),
            (
                date(2025, 4, 1),
                PublishedJobGroupLabels.other,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(40.0, 1, 5.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # A location employing two roles in the same job group counts once for
        # that job group, with its CT total counted once and filled posts
        # summed across both roles.
        id="counts_location_once_when_it_has_several_roles_in_same_group",
        input_data=[
            (
                "6-001",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                20.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "6-001",
                date(2025, 4, 1),
                "Senior care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                30.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 4 job role labels (2 job roles, 1 job group and "All job roles") x 2
        # regions (incl. England) x 3 service types (incl. both rollups) = 24
        # rows; only the job group row proving the count doesn't double is
        # spelled out.
        expected_row_count=24,
        expected_data=[
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(50.0, 1, 5.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # Job group rows get the same service type and region rollups as job
        # roles: "All CQC locations", "All CQC care homes" and "England".
        id="job_group_rows_cascade_to_all_locations_all_care_homes_and_england",
        input_data=[
            (
                "7-001",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                10.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
            (
                "7-002",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "South West",
                _NON_RESIDENTIAL,
                15.0,
                6.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # Per job role label (1 job role, 1 job group and "All job roles"):
        # London x (care home with nursing, all locations, all care homes) = 3,
        # South West x (non-residential, all locations) = 2 (no care homes),
        # England x (both real, plus both rollups) = 4, so 9 rows x 3 labels =
        # 27 rows; only the job group rollup rows are spelled out.
        expected_row_count=27,
        expected_data=[
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                "London",
                PublishedMainService.all_care_homes,
                *_all_terms_metrics(10.0, 1, 5.0),
            ),
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                PublishedRegion.england,
                PublishedMainService.all_locations,
                *_all_terms_metrics(25.0, 2, 11.0),
            ),
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                PublishedRegion.england,
                PublishedMainService.all_care_homes,
                *_all_terms_metrics(10.0, 1, 5.0),
            ),
        ],
    ),
    AddRowsForPublicationGroupsTestCase(
        # Job groups with no job roles in the data get no rows.
        id="omits_job_group_rows_for_groups_absent_from_data",
        input_data=[
            (
                "8-001",
                date(2025, 4, 1),
                "Care worker",
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                20.0,
                5.0,
                *_ALL_TRUE_FILTERS,
            ),
        ],
        # 3 job role labels (1 job role, 1 job group and "All job roles") x 2
        # regions (incl. England) x 3 service types (incl. both rollups) = 18
        # rows; a row for any other job group would raise the count.
        expected_row_count=18,
        expected_data=[
            (
                date(2025, 4, 1),
                _DIRECT_CARE,
                "London",
                _CARE_HOME_WITH_NURSING,
                *_all_terms_metrics(20.0, 1, 5.0),
            ),
        ],
    ),
]


@dataclass
class CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase:
    id: str
    column_name: str
    from_date: date
    group_columns: list[str]
    column_alias: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


PERC_CHANGE_GROUP_COLUMNS = [
    IndCQC.main_job_role_clean_labelled,
    IndCQC.current_region,
    IndCQC.primary_service_type,
]
_CARE_WORKER_SOUTH_WEST_NON_RES = (
    "Care worker",
    "South West",
    "Non-residential service",
)

calc_perc_change_cumulative_from_given_period_onwards_test_cases = [
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="baseline_is_null_and_later_periods_are_measured_against_it",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, 400.0, None, 3.0),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="baseline_ignores_periods_before_from_date",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 50.0, None, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="a_null_value_after_the_baseline_stays_null",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, None, None, None),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="each_group_has_its_own_null_baseline",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
            (date(2026, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 50.0, None, None),
            (date(2027, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 75.0, None, 0.5),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="baseline_is_null_when_the_group_starts_after_from_date",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, 150.0, None, 0.5),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="null_for_every_period_when_none_are_in_the_window",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2023, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, None),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="null_when_the_baseline_period_is_zero",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 0.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 50.0, None, None),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="a_period_dropping_to_zero_is_a_full_decrease_not_a_null",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 0.0, None, -1.0),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        # No row at all for 2026-04-01 - the baseline stays anchored to the
        # first in-window period regardless of the gap.
        id="baseline_is_unaffected_by_a_missing_period",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        # Rows are deliberately out of date order within each group, so this
        # only passes if the baseline genuinely orders by import date rather
        # than relying on physical row order.
        id="groups_do_not_affect_each_other",
        column_name=Pub.filtered_long_ct_total_employed,
        from_date=date(2025, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_long_ct_cum_pct_change,
        expected_data=[
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, None, 1.0),
            (date(2027, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 25.0, None, -0.5),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, None, None),
            (date(2026, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 50.0, None, None),
        ],
    ),
    CalcPercChangeCumulativeFromGivenPeriodOnwardsTestCase(
        id="honours_the_column_name_from_date_and_alias_arguments",
        column_name=Pub.filtered_medium_ct_total_employed,
        from_date=date(2026, 4, 1),
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.filtered_medium_ct_cum_pct_change,
        expected_data=[
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, None, 40.0, None),
            (date(2027, 4, 1), *_NURSE_LONDON_CARE_HOME, None, 60.0, 0.5),
        ],
    ),
]


@dataclass
class CalcPercChangeFromPreviousAprilTestCase:
    id: str
    column_name: str
    group_columns: list[str]
    column_alias: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


calc_perc_change_from_previous_april_test_cases = [
    CalcPercChangeFromPreviousAprilTestCase(
        id="april_rows_are_compared_with_the_previous_april_across_quarterly_and_monthly_data",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, None),
            (date(2024, 7, 1), *_NURSE_LONDON_CARE_HOME, 150.0, 1, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, 1, 1.0),
            (date(2025, 5, 1), *_NURSE_LONDON_CARE_HOME, 250.0, 1, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, -0.5),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        id="first_april_in_the_group_has_no_change_to_report",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2024, 10, 1), *_NURSE_LONDON_CARE_HOME, 50.0, 1, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, None),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        # No row at all for 2025-04-01 - the comparison silently spans the gap
        # to the last present April rather than returning null.
        id="compares_with_the_last_present_april_when_one_is_missing",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, None),
            (date(2026, 4, 1), *_NURSE_LONDON_CARE_HOME, 150.0, 1, 0.5),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        id="null_when_the_previous_april_is_zero",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 0.0, 1, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 50.0, 1, None),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        id="an_april_dropping_to_zero_is_a_full_decrease_not_a_null",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 0.0, 1, -1.0),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        # Rows are deliberately out of date order within each group, so this
        # only passes if the window genuinely orders by import date.
        id="groups_do_not_affect_each_other",
        column_name=Pub.unfiltered_filled_posts,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_filled_posts_april_pct_change,
        expected_data=[
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 200.0, 1, 1.0),
            (date(2025, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 30.0, 1, 0.5),
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 1, None),
            (date(2024, 4, 1), *_CARE_WORKER_SOUTH_WEST_NON_RES, 20.0, 1, None),
        ],
    ),
    CalcPercChangeFromPreviousAprilTestCase(
        id="honours_the_column_name_and_alias_arguments",
        column_name=Pub.unfiltered_locationid_count,
        group_columns=PERC_CHANGE_GROUP_COLUMNS,
        column_alias=Pub.unfiltered_locationid_count_april_pct_change,
        expected_data=[
            (date(2024, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 10, None),
            (date(2025, 4, 1), *_NURSE_LONDON_CARE_HOME, 100.0, 15, 0.5),
        ],
    ),
]


_ALL_CQC_LOCATIONS = PublishedMainService.all_locations


@dataclass
class RoundToPublicationBandsTestCase:
    id: str
    column_name: str
    column_alias: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


round_to_publication_bands_test_cases = [
    RoundToPublicationBandsTestCase(
        id="value_below_ten_is_suppressed_as_null",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(5.0, None)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_ten_is_still_suppressed_as_null",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(9.99, None)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_ten_rounds_to_nearest_ten",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(10.0, 10.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_fifteen_still_in_the_nearest_ten_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(14.99, 10.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_fifteen_rounds_to_nearest_twenty_five",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(15.0, 25.0)],
    ),
    RoundToPublicationBandsTestCase(
        # An exact half-way tie (37.5 is equidistant from 25 and 50) rounds
        # away from zero to 50, not to the nearest even multiple (25) that
        # polars' own .round() would give.
        id="a_half_way_tie_rounds_away_from_zero_not_to_the_nearest_even_multiple",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(37.5, 50.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_five_hundred_still_in_the_nearest_twenty_five_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(499.99, 500.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_five_hundred_rounds_to_nearest_fifty",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(500.0, 500.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_one_thousand_still_in_the_nearest_fifty_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(999.99, 1000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_one_thousand_rounds_to_nearest_hundred",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(1000.0, 1000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_ten_thousand_still_in_the_nearest_hundred_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(9999.99, 10000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_ten_thousand_rounds_to_nearest_five_hundred",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(10000.0, 10000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_twenty_five_thousand_still_in_the_nearest_five_hundred_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(24999.99, 25000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_twenty_five_thousand_rounds_to_nearest_thousand",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(25000.0, 25000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_just_below_two_hundred_fifty_thousand_still_in_the_nearest_thousand_band",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(249999.99, 250000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_two_hundred_fifty_thousand_rounds_to_nearest_five_thousand",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(250000.0, 250000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_of_exactly_one_point_five_million_rounds_to_nearest_ten_thousand",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(1500000.0, 1500000.0)],
    ),
    RoundToPublicationBandsTestCase(
        id="value_above_one_point_five_million_rounds_to_nearest_ten_thousand",
        column_name=Pub.estimated_filled_posts,
        column_alias=Pub.estimated_filled_posts_rounded,
        expected_data=[(1999999.0, 2000000.0)],
    ),
]


@dataclass
class RoundPercentageTestCase:
    id: str
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


round_percentage_test_cases = [
    RoundPercentageTestCase(
        id="fraction_becomes_a_percentage_rounded_to_one_decimal_place",
        expected_data=[(0.0321, 3.2)],
    ),
    RoundPercentageTestCase(
        id="a_half_way_tie_rounds_away_from_zero",
        expected_data=[(0.0005, 0.1), (-0.0015, -0.2)],
    ),
    RoundPercentageTestCase(
        # 0.0015 * 100 / 0.1 is 1.4999999999999998 in floating point, not 1.5
        id="a_half_way_tie_hidden_by_float_division_noise_rounds_away_from_zero",
        expected_data=[(0.0015, 0.2), (0.0045, 0.5)],
    ),
    RoundPercentageTestCase(
        id="a_negative_value_that_rounds_to_zero_is_positive_zero",
        expected_data=[(-0.0001, 0.0)],
    ),
    RoundPercentageTestCase(
        id="null_stays_null",
        expected_data=[(None, None)],
    ),
]

percentage_as_rounded_fraction_test_cases = [
    RoundPercentageTestCase(
        id="fraction_is_rounded_to_one_decimal_place_of_a_percentage",
        expected_data=[(0.0321, 0.032), (0.0329, 0.033)],
    ),
    RoundPercentageTestCase(
        id="a_half_way_tie_rounds_away_from_zero",
        expected_data=[(0.0005, 0.001), (-0.0015, -0.002)],
    ),
    RoundPercentageTestCase(
        id="null_stays_null",
        expected_data=[(None, None)],
    ),
]

round_to_whole_number_test_cases = [
    RoundPercentageTestCase(
        id="value_is_rounded_to_the_nearest_whole_number",
        expected_data=[(1000.4, 1000), (1000.6, 1001)],
    ),
    RoundPercentageTestCase(
        id="a_half_way_tie_rounds_away_from_zero",
        expected_data=[(2.5, 3), (-2.5, -3)],
    ),
    RoundPercentageTestCase(
        id="null_stays_null",
        expected_data=[(None, None)],
    ),
]


@dataclass
class GetPublicationDateTestCase:
    id: str
    latest_import_date: date
    expected: date

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


get_publication_date_test_cases = [
    GetPublicationDateTestCase(
        id="returns_15th_of_the_import_date_month",
        latest_import_date=date(2026, 9, 1),
        expected=date(2026, 9, 15),
    ),
    GetPublicationDateTestCase(
        id="rolls_to_monday_when_15th_is_saturday",
        latest_import_date=date(2026, 8, 1),
        expected=date(2026, 8, 17),
    ),
    GetPublicationDateTestCase(
        id="rolls_to_monday_when_15th_is_sunday",
        latest_import_date=date(2026, 2, 1),
        expected=date(2026, 2, 16),
    ),
    GetPublicationDateTestCase(
        id="skips_consecutive_bank_holidays_when_15th_is_good_friday",
        latest_import_date=date(2022, 4, 1),
        expected=date(2022, 4, 19),
    ),
]


@dataclass
class FormatPublicationDateTestCase:
    id: str
    publication_date: date
    expected: str

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


format_publication_date_test_cases = [
    FormatPublicationDateTestCase(
        id="formats_date_as_month_ordinal_day_year",
        publication_date=date(2026, 9, 15),
        expected="September 15th 2026",
    ),
    FormatPublicationDateTestCase(
        id="uses_st_suffix_for_21st",
        publication_date=date(2026, 9, 21),
        expected="September 21st 2026",
    ),
    FormatPublicationDateTestCase(
        id="uses_th_suffix_for_teens",
        publication_date=date(2026, 9, 11),
        expected="September 11th 2026",
    ),
]


@dataclass
class PrepareTableForPublicationTestCase:
    id: str
    input_data: list[Any]
    expected_data: list[Any]

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


prepare_filled_posts_for_publication_test_cases = [
    PrepareTableForPublicationTestCase(
        id="publishes_rounded_posts_with_job_role",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                1200.0,
                30,
                0.1,
                0.2,
                0.3,
                0.4,
            ),
        ],
        expected_data=[
            (
                "Mar 2026",
                "London",
                _ALL_CQC_LOCATIONS,
                PublishedJobGroupLabels.all_job_roles,
                1200.0,
            ),
        ],
    ),
    PrepareTableForPublicationTestCase(
        id="suppressed_posts_render_as_s_not_zero",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                None,
                1,
                None,
                None,
                None,
                None,
            ),
        ],
        expected_data=[
            (
                "Mar 2026",
                "London",
                _ALL_CQC_LOCATIONS,
                PublishedJobGroupLabels.all_job_roles,
                "[s]",
            ),
        ],
    ),
    PrepareTableForPublicationTestCase(
        id="posts_at_10_or_above_stay_numeric",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                10.0,
                1,
                None,
                None,
                None,
                None,
            ),
        ],
        expected_data=[
            (
                "Mar 2026",
                "London",
                _ALL_CQC_LOCATIONS,
                PublishedJobGroupLabels.all_job_roles,
                10.0,
            ),
        ],
    ),
]

prepare_location_count_for_publication_test_cases = [
    PrepareTableForPublicationTestCase(
        id="publishes_period_region_service_and_location_count",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                1200.0,
                30,
                0.1,
                0.2,
                0.3,
                0.4,
            ),
        ],
        expected_data=[
            ("Mar 2026", "London", _ALL_CQC_LOCATIONS, 30),
        ],
    ),
]

prepare_perc_change_for_publication_test_cases = [
    PrepareTableForPublicationTestCase(
        id="null_percentage_change_renders_as_x",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                None,
                None,
                None,
                None,
                None,
                None,
            ),
        ],
        expected_data=[
            ("Mar 2026", "London", _ALL_CQC_LOCATIONS, "[x]", "[x]"),
        ],
    ),
    PrepareTableForPublicationTestCase(
        id="rounds_percentage_change_to_one_decimal_place",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                None,
                None,
                0.0321,
                -0.0049,
                None,
                None,
            ),
        ],
        expected_data=[
            ("Mar 2026", "London", _ALL_CQC_LOCATIONS, 0.032, -0.005),
        ],
    ),
    PrepareTableForPublicationTestCase(
        id="rounds_percentage_change_half_away_from_zero",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                None,
                None,
                0.0125,
                -0.0125,
                None,
                None,
            ),
        ],
        expected_data=[
            ("Mar 2026", "London", _ALL_CQC_LOCATIONS, 0.013, -0.013),
        ],
    ),
    PrepareTableForPublicationTestCase(
        id="non_null_percentage_change_stays_fraction",
        input_data=[
            (
                date(2026, 4, 1),
                "Mar 2026",
                "London",
                PublishedJobGroupLabels.all_job_roles,
                _ALL_CQC_LOCATIONS,
                None,
                None,
                0.032,
                -0.008,
                None,
                None,
            ),
        ],
        expected_data=[
            ("Mar 2026", "London", _ALL_CQC_LOCATIONS, 0.032, -0.008),
        ],
    ),
]


# Raw period dates are CQC import dates, one month ahead of their labels,
# so the latest here is 2026-09-01 (Aug 2026) and it publishes on 2026-09-15.
# Columns: period, label, region, job role, service, rounded posts, locations, then the
# filled posts April and cumulative change, and the location count April and
# cumulative change.
download_workbook_publication_data = [
    (
        date(2026, 8, 1),
        "Jul 2026",
        "England",
        PublishedJobGroupLabels.all_job_roles,
        _ALL_CQC_LOCATIONS,
        1230000.0,
        22000,
        None,
        0.0123,
        None,
        0.0201,
    ),
    (
        date(2026, 9, 1),
        "Aug 2026",
        "England",
        PublishedJobGroupLabels.all_job_roles,
        _ALL_CQC_LOCATIONS,
        1240000.0,
        22100,
        0.0321,
        0.0045,
        0.0654,
        0.0112,
    ),
    (
        date(2026, 9, 1),
        "Aug 2026",
        "London",
        PublishedJobGroupLabels.all_job_roles,
        _ALL_CQC_LOCATIONS,
        None,
        3,
        None,
        None,
        None,
        None,
    ),
    (
        date(2026, 9, 1),
        "Aug 2026",
        "England",
        "Care worker",
        _ALL_CQC_LOCATIONS,
        800000.0,
        22100,
        0.0111,
        0.0022,
        0.0654,
        0.0112,
    ),
]


@dataclass
class JobGroupFilledPostsTestCase:
    id: str
    rows: list[Any]
    expected: bool

    def as_pytest_param(self) -> pytest.param:
        return pytest.param(self, id=self.id)


def _filled_posts_row(
    job_role: str,
    filled_posts: float,
    region: str = "London",
    filtered_medium_filled_posts: float | None = None,
) -> tuple:
    """A row of the assessment data's four filled posts columns for one period and
    service type; every column holds filled_posts unless the medium filtered one is
    given."""
    if filtered_medium_filled_posts is None:
        filtered_medium_filled_posts = filled_posts
    return (
        date(2026, 4, 1),
        region,
        "Care home",
        job_role,
        filled_posts,
        filled_posts,
        filtered_medium_filled_posts,
        filled_posts,
    )


_MANAGERS = PublishedJobGroupLabels.managers
_ALL_JOB_ROLES = PublishedJobGroupLabels.all_job_roles

job_group_filled_posts_match_all_job_roles_test_cases = [
    JobGroupFilledPostsTestCase(
        # Job role rows are not compared, only job groups and "All job roles".
        id="passes_when_job_groups_sum_to_all_job_roles_whatever_the_job_role_rows",
        rows=[
            _filled_posts_row("Care worker", 99.0),
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 30.0),
        ],
        expected=True,
    ),
    JobGroupFilledPostsTestCase(
        id="fails_when_job_groups_differ_from_all_job_roles",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 31.0),
        ],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        # Only the filtered medium column differs, so every other column matches.
        id="fails_when_only_one_filtered_column_differs",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 30.0, filtered_medium_filled_posts=31.0),
        ],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        # 0.002 is 0.0067% of 30.
        id="passes_when_the_difference_is_within_tolerance",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 30.002),
        ],
        expected=True,
    ),
    JobGroupFilledPostsTestCase(
        # 0.004 is 0.013% of 30.
        id="fails_when_the_difference_is_just_over_tolerance",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 30.004),
        ],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        id="fails_when_all_job_roles_has_no_job_group_rows",
        rows=[_filled_posts_row(_ALL_JOB_ROLES, 30.0)],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        id="fails_when_job_groups_have_no_all_job_roles_row",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
        ],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        # London's groups sum to 30 against 40 and South West's to 40 against 30, so
        # the totals match overall but not within either region.
        id="fails_when_differences_cancel_out_across_regions",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 40.0),
            _filled_posts_row(_DIRECT_CARE, 15.0, region="South West"),
            _filled_posts_row(_MANAGERS, 25.0, region="South West"),
            _filled_posts_row(_ALL_JOB_ROLES, 30.0, region="South West"),
        ],
        expected=False,
    ),
    JobGroupFilledPostsTestCase(
        id="passes_when_every_region_matches",
        rows=[
            _filled_posts_row(_DIRECT_CARE, 10.0),
            _filled_posts_row(_MANAGERS, 20.0),
            _filled_posts_row(_ALL_JOB_ROLES, 30.0),
            _filled_posts_row(_DIRECT_CARE, 15.0, region="South West"),
            _filled_posts_row(_MANAGERS, 25.0, region="South West"),
            _filled_posts_row(_ALL_JOB_ROLES, 40.0, region="South West"),
        ],
        expected=True,
    ),
]
