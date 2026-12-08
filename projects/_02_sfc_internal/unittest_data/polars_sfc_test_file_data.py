from dataclasses import dataclass
from datetime import date

from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_values.categorical_column_values import (
    HasSuccessor,
    InAscwds,
    ParentsOrSinglesAndSubs,
    RegistrationStatus,
)


@dataclass
class ValidateMergeCoverageData:

    cqc_locations_rows = [
        (
            date(2024, 1, 1),
            "1-001",
            "1-001",
            "Name",
            "AB1 2CD",
            "Y",
            10,
            "2024",
            "01",
            "01",
        ),
        (
            date(2024, 1, 1),
            "1-002",
            "1-001",
            "Name",
            "EF3 4GH",
            "N",
            None,
            "2024",
            "01",
            "01",
        ),
        (
            date(2024, 2, 1),
            "1-001",
            "1-001",
            "Name",
            "AB1 2CD",
            "Y",
            10,
            "2024",
            "02",
            "01",
        ),
        (
            date(2024, 2, 1),
            "1-002",
            "1-001",
            "Name",
            "EF3 4GH",
            "N",
            None,
            "2024",
            "02",
            "01",
        ),
    ]

    merged_coverage_rows = [
        (
            "1-001",
            "Sunrise Care Home",
            date(2024, 1, 1),
            "Y",
            "1-001",
            "Health",
            date(2023, 12, 1),
            "Residential",
            date(2024, 1, 2),
            "AB1 2CD",
            "Good",
            "Region 1",
            "Urban",
            "51.5",
            "-0.1",
            "51.5",
            "-0.1",
            1,
            0.85,
            0.0,
            5,
            12,
            date(2024, 1, 1),
            "NMDS001",
            "Y",
            "Outstanding",
            "Sunrise Care Ltd",
            "Singles",
            0.0,
            date(2024, 1, 3),
            "2024",
            "01",
            "01",
        ),
        (
            "1-002",
            "Sunset Care Home",
            date(2024, 1, 1),
            "N",
            "1-001",
            "Social",
            date(2023, 12, 5),
            "Nursing",
            date(2024, 1, 3),
            "EF3 4GH",
            "Requires Improvement",
            "Region 2",
            "Rural",
            "52.5",
            "-1.9",
            "52.5",
            "-1.9",
            0,
            0.6,
            0.1,
            2,
            8,
            date(2024, 1, 2),
            "NMDS002",
            "N",
            "Good",
            "Sunset Care Ltd",
            "Parents",
            0.1,
            date(2024, 1, 4),
            "2024",
            "01",
            "01",
        ),
        (
            "1-003",
            "Maple Care Home",
            date(2024, 2, 1),
            "Y",
            "1-001",
            "Health",
            date(2024, 1, 1),
            "Residential",
            date(2024, 2, 2),
            "GH5 6JK",
            "Outstanding",
            "Region 3",
            "Urban",
            "53.4",
            "-2.2",
            "53.4",
            "-2.2",
            1,
            0.9,
            -0.05,
            6,
            15,
            date(2024, 2, 1),
            "NMDS003",
            "N",
            "Outstanding",
            "Maple Care Ltd",
            "Singles",
            -0.05,
            date(2024, 2, 3),
            "2024",
            "02",
            "01",
        ),
        (
            "1-004",
            "Oak Care Home",
            date(2024, 2, 1),
            "N",
            "1-001",
            "Social",
            date(2024, 1, 5),
            "Nursing",
            date(2024, 2, 3),
            "IJ7 8LM",
            "Requires Improvement",
            "Region 4",
            "Rural",
            "54.9",
            "-1.6",
            "54.9",
            "-1.6",
            0,
            0.7,
            0.05,
            3,
            9,
            date(2024, 2, 2),
            "NMDS004",
            "Y",
            "Good",
            "Oak Care Ltd",
            "Parents",
            0.05,
            date(2024, 2, 4),
            "2024",
            "02",
            "01",
        ),
    ]

    calculate_expected_size_rows = [
        ("loc 1", date(2024, 1, 1), "name", "AB1 2CD", "Y", "2024", "01", "01"),
        ("loc 1", date(2024, 1, 8), "name", "AB1 2CD", "Y", "2024", "01", "08"),
        ("loc 2", date(2024, 1, 1), "name", "AB1 2CD", "Y", "2024", "01", "01"),
    ]
    expected_row_count = 1


@dataclass
class MergeCoverageData:
    cqc_location_rows = [(date(2024, 4, 1),)]

    ascwds_workplace_rows = [("1-001",)]

    cqc_ratings_rows = [("Good",)]

    cqc_providers_rows = [("1",)]

    # (is_parent, parent_permission)
    deduped_merged_coverage_rows = [
        ("Yes", "Workplace has ownership"),  # is_parent - parent
        ("No", "Parent has ownership"),  # not parent, but parent has ownership - parent
        (
            "No",
            "Workplace has ownership",
        ),  # not parent, no ownership - singles_and_subs
    ]

    expected_parents_or_singles_and_subs = [
        ParentsOrSinglesAndSubs.parents,
        ParentsOrSinglesAndSubs.parents,
        ParentsOrSinglesAndSubs.singles_and_subs,
    ]

    # (establishment_id, workplace_last_active_date, purge_date)
    add_removed_by_purge_date_filter_flag_rows = [
        ("1-001", date(2024, 1, 1), date(2024, 6, 1)),  # active before purge - removed
        ("1-002", date(2024, 6, 1), date(2024, 1, 1)),  # active after purge - kept
    ]
    expected_removed_by_purge_date_filter_flags = [True, False]

    # (ascwds_workplace_import_date, location_id, master_update_date, establishment_id)
    deduplicate_ascwds_workplace_data_rows = [
        (date(2024, 4, 1), "1-001", date(2024, 3, 1), "100"),  # older update - dropped
        (date(2024, 4, 1), "1-001", date(2024, 3, 15), "101"),  # latest update - kept
        (date(2024, 4, 1), "1-002", date(2024, 3, 1), "102"),  # only row - kept
        (date(2024, 4, 1), "1-003", date(2024, 3, 1), "200"),  # update date tied with
        (
            date(2024, 4, 1),
            "1-003",
            date(2024, 3, 1),
            "199",
        ),  # row below - lower id wins
    ]
    expected_deduplicate_ascwds_workplace_data_establishment_ids = [
        "101",
        "102",
        "199",
    ]

    # cqc_location: (cqc_location_import_date, location_id)
    join_ascwds_data_cqc_location_rows = [(date(2024, 4, 1), "1-001")]
    # ascwds_workplace: (ascwds_workplace_import_date, location_id, establishment_id)
    join_ascwds_data_ascwds_workplace_rows = [
        (date(2024, 1, 1), "1-001", "100"),
        (date(2024, 3, 1), "1-001", "101"),  # closest import date on/before 2024-04-01
        (
            date(2024, 5, 1),
            "1-001",
            "102",
        ),  # after the CQC import date - not aligned to
    ]
    expected_join_ascwds_data_aligned_import_date = date(2024, 3, 1)
    expected_join_ascwds_data_establishment_id = "101"

    # (establishment_id, removed_by_purge_date_filter)
    add_flag_for_in_ascwds_rows = [
        ("100", False),  # has establishment, not removed - in ASC-WDS
        ("101", True),  # has establishment, removed - not in ASC-WDS
        (None, False),  # no establishment - not in ASC-WDS
    ]
    expected_in_ascwds_flags = [
        InAscwds.is_in_ascwds,
        InAscwds.not_in_ascwds,
        InAscwds.not_in_ascwds,
    ]

    # (cqc_location_import_date, name, postal_code, care_home, in_ascwds,
    #  imputed_registration_date, location_id)
    deduplicate_merged_coverage_data_rows = [
        (date(2024, 4, 1), "Name A", "AB1 2CD", "Y", 0, date(2024, 1, 1), "1-002"),
        (date(2024, 4, 1), "Name A", "AB1 2CD", "Y", 1, date(2024, 1, 1), "1-001"),
        (date(2024, 4, 1), "Name B", "EF3 4GH", "N", 1, date(2024, 2, 1), "1-003"),
        (date(2024, 4, 1), "Name B", "EF3 4GH", "N", 1, date(2024, 2, 1), "1-004"),
    ]
    expected_deduplicate_merged_coverage_data_location_ids = ["1-001", "1-003"]

    # coverage: (location_id,)
    join_latest_cqc_rating_coverage_rows = [("1-001",), ("1-002",)]
    # ratings: (location_id, overall_rating, latest_rating_flag, current_or_historic)
    join_latest_cqc_rating_ratings_rows = [
        ("1-001", "Good", 1, "Current"),  # latest current rating - kept
        ("1-001", "Requires improvement", 0, "Historic"),  # not latest - filtered out
        ("1-002", "Outstanding", 1, "Historic"),  # latest but historic - filtered out
    ]
    expected_join_latest_cqc_rating_overall_ratings = ["Good", None]

    # coverage: (location_id, provider_id)
    join_provider_name_coverage_rows = [("1-001", "P1"), ("1-002", "P2")]
    # providers: (provider_id, name, cqc_provider_import_date)
    join_provider_name_providers_rows = [
        ("P1", "Provider One Old Name", date(2024, 1, 1)),
        ("P1", "Provider One New Name", date(2024, 4, 1)),  # latest import date - kept
        ("P2", "Provider Two", date(2024, 2, 1)),
    ]
    expected_join_provider_names = ["Provider One New Name", "Provider Two"]

    # (cqc_location_import_date, location_id, is_parent, parent_permission)
    merged_coverage_with_two_import_dates_rows = [
        (
            date(2024, 3, 1),
            "1-001",
            "No",
            "Workplace has ownership",
        ),  # older month - excluded from reduced output
        (
            date(2024, 4, 1),
            "1-002",
            "No",
            "Workplace has ownership",
        ),  # latest month - kept in reduced output
    ]


@dataclass
class LmEngagementData:
    # (location_id, cqc_location_import_date, current_cssr, in_ascwds)
    orchestrator_input_rows = [
        ("loc 1", date(2024, 1, 1), "cssr 1", 1),
        ("loc 1", date(2024, 2, 1), "cssr 1", 1),
        # loc 1's cssr 1 rows duplicated into 2025 (still continuously in
        # ASC-WDS) to check new_registrations_ytd resets per year rather than
        # carrying 2024's cumulative total forward.
        ("loc 1", date(2025, 1, 1), "cssr 1", 1),
        ("loc 1", date(2025, 2, 1), "cssr 1", 1),
        ("loc 2", date(2024, 1, 1), "cssr 2", 0),
        ("loc 2", date(2024, 2, 1), "cssr 2", 1),
        ("loc 3", date(2024, 1, 1), "cssr 3", 1),
        ("loc 3", date(2024, 2, 1), "cssr 3", 0),
        ("loc 4", date(2024, 1, 1), "cssr 4", 0),
        ("loc 4", date(2024, 2, 1), "cssr 4", 1),
        ("loc 4", date(2024, 3, 1), "cssr 4", 1),
        ("loc 5", date(2024, 1, 1), "cssr 4", 0),
        ("loc 5", date(2024, 2, 1), "cssr 4", 1),
        ("loc 5", date(2024, 3, 1), "cssr 4", 1),
        ("loc 6", date(2024, 1, 1), "cssr 4", 0),
        ("loc 6", date(2024, 2, 1), "cssr 4", 1),
        ("loc 6", date(2024, 3, 1), "cssr 4", 1),
        # loc 7's rows are deliberately out of date order, to check the window
        # functions sort internally rather than relying on input row order.
        ("loc 7", date(2024, 2, 1), "cssr 4", 0),
        ("loc 7", date(2024, 1, 1), "cssr 4", 0),
        ("loc 7", date(2024, 3, 1), "cssr 4", 1),
    ]

    # orchestrator_input_rows plus a precomputed _year column.
    base_rows = [(*row, row[1].year) for row in orchestrator_input_rows]

    # (location_id, cqc_location_import_date, current_cssr, in_ascwds, _year,
    #  la_monthly_coverage)
    expected_la_coverage_rows = [
        ("loc 1", date(2024, 1, 1), "cssr 1", 1, 2024, 1.0),
        ("loc 1", date(2024, 2, 1), "cssr 1", 1, 2024, 1.0),
        ("loc 1", date(2025, 1, 1), "cssr 1", 1, 2025, 1.0),
        ("loc 1", date(2025, 2, 1), "cssr 1", 1, 2025, 1.0),
        ("loc 2", date(2024, 1, 1), "cssr 2", 0, 2024, 0.0),
        ("loc 2", date(2024, 2, 1), "cssr 2", 1, 2024, 1.0),
        ("loc 3", date(2024, 1, 1), "cssr 3", 1, 2024, 1.0),
        ("loc 3", date(2024, 2, 1), "cssr 3", 0, 2024, 0.0),
        ("loc 4", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0),
        ("loc 4", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75),
        ("loc 4", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0),
        ("loc 5", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0),
        ("loc 5", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75),
        ("loc 5", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0),
        ("loc 6", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0),
        ("loc 6", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75),
        ("loc 6", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0),
        ("loc 7", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0),
        ("loc 7", date(2024, 2, 1), "cssr 4", 0, 2024, 0.75),
        ("loc 7", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0),
    ]

    # ... plus coverage_monthly_change
    expected_coverage_change_rows = [
        ("loc 1", date(2024, 1, 1), "cssr 1", 1, 2024, 1.0, None),
        ("loc 1", date(2024, 2, 1), "cssr 1", 1, 2024, 1.0, 0.0),
        ("loc 1", date(2025, 1, 1), "cssr 1", 1, 2025, 1.0, 0.0),
        ("loc 1", date(2025, 2, 1), "cssr 1", 1, 2025, 1.0, 0.0),
        ("loc 2", date(2024, 1, 1), "cssr 2", 0, 2024, 0.0, None),
        ("loc 2", date(2024, 2, 1), "cssr 2", 1, 2024, 1.0, 1.0),
        ("loc 3", date(2024, 1, 1), "cssr 3", 1, 2024, 1.0, None),
        ("loc 3", date(2024, 2, 1), "cssr 3", 0, 2024, 0.0, -1.0),
        ("loc 4", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None),
        ("loc 4", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75),
        ("loc 4", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25),
        ("loc 5", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None),
        ("loc 5", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75),
        ("loc 5", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25),
        ("loc 6", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None),
        ("loc 6", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75),
        ("loc 6", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25),
        ("loc 7", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None),
        ("loc 7", date(2024, 2, 1), "cssr 4", 0, 2024, 0.75, 0.75),
        ("loc 7", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25),
    ]

    # ... plus in_ascwds_last_month, locations_monthly_change
    expected_locations_change_rows = [
        ("loc 1", date(2024, 1, 1), "cssr 1", 1, 2024, 1.0, None, 0, 1),
        ("loc 1", date(2024, 2, 1), "cssr 1", 1, 2024, 1.0, 0.0, 1, 0),
        ("loc 1", date(2025, 1, 1), "cssr 1", 1, 2025, 1.0, 0.0, 1, 0),
        ("loc 1", date(2025, 2, 1), "cssr 1", 1, 2025, 1.0, 0.0, 1, 0),
        ("loc 2", date(2024, 1, 1), "cssr 2", 0, 2024, 0.0, None, 0, 0),
        ("loc 2", date(2024, 2, 1), "cssr 2", 1, 2024, 1.0, 1.0, 0, 1),
        ("loc 3", date(2024, 1, 1), "cssr 3", 1, 2024, 1.0, None, 0, 1),
        ("loc 3", date(2024, 2, 1), "cssr 3", 0, 2024, 0.0, -1.0, 1, -1),
        ("loc 4", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0),
        ("loc 4", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 0, 3),
        ("loc 4", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1),
        ("loc 5", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0),
        ("loc 5", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 0, 3),
        ("loc 5", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1),
        ("loc 6", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0),
        ("loc 6", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 0, 3),
        ("loc 6", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1),
        ("loc 7", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0),
        ("loc 7", date(2024, 2, 1), "cssr 4", 0, 2024, 0.75, 0.75, 0, 3),
        ("loc 7", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 0, 1),
    ]

    # final shape: ... locations_monthly_change, new_registrations_monthly,
    # new_registrations_ytd (in_ascwds_last_month dropped)
    expected_final_rows = [
        ("loc 1", date(2024, 1, 1), "cssr 1", 1, 2024, 1.0, None, 1, 1, 1),
        ("loc 1", date(2024, 2, 1), "cssr 1", 1, 2024, 1.0, 0.0, 0, 0, 1),
        ("loc 1", date(2025, 1, 1), "cssr 1", 1, 2025, 1.0, 0.0, 0, 0, 0),
        ("loc 1", date(2025, 2, 1), "cssr 1", 1, 2025, 1.0, 0.0, 0, 0, 0),
        ("loc 2", date(2024, 1, 1), "cssr 2", 0, 2024, 0.0, None, 0, 0, 0),
        ("loc 2", date(2024, 2, 1), "cssr 2", 1, 2024, 1.0, 1.0, 1, 1, 1),
        ("loc 3", date(2024, 1, 1), "cssr 3", 1, 2024, 1.0, None, 1, 1, 1),
        ("loc 3", date(2024, 2, 1), "cssr 3", 0, 2024, 0.0, -1.0, -1, 0, 1),
        ("loc 4", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0, 0),
        ("loc 4", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 3, 3, 3),
        ("loc 4", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1, 4),
        ("loc 5", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0, 0),
        ("loc 5", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 3, 3, 3),
        ("loc 5", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1, 4),
        ("loc 6", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0, 0),
        ("loc 6", date(2024, 2, 1), "cssr 4", 1, 2024, 0.75, 0.75, 3, 3, 3),
        ("loc 6", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1, 4),
        ("loc 7", date(2024, 1, 1), "cssr 4", 0, 2024, 0.0, None, 0, 0, 0),
        ("loc 7", date(2024, 2, 1), "cssr 4", 0, 2024, 0.75, 0.75, 3, 3, 3),
        ("loc 7", date(2024, 3, 1), "cssr 4", 1, 2024, 1.0, 0.25, 1, 1, 4),
    ]


@dataclass
class ReconciliationData:
    # fmt: off
    # (import_date, establishment_id, nmds_id, is_parent, organisation_id, parent_permission,
    #  establishment_type, registration_type, location_id, main_service_id, establishment_name, region_id)
    ascwds_workplace_rows = [
        (date(2024, 4, 1), "100", "10", "No", "100", "Workplace has ownership", "Private sector", "CQC regulated", "1-001", "Care home services with nursing - CHN", "Est Name 00", "1"),  # single, CQC regulated, has location - included
        (date(2024, 4, 1), "101", "11", "No", "101", "Workplace has ownership", "Private sector", "Not regulated", None, "Care home services with nursing - CHN", "Est Name 01", "2"),  # not CQC regulated - excluded
        (date(2024, 4, 1), "102", "12", "No", "102", "Workplace has ownership", "Private sector", "CQC regulated", None, "Head office services", "Est Name 02", "3"),  # head office, no location - excluded
        (date(2024, 4, 1), "103", "13", "No", "103", "Workplace has ownership", "Private sector", "CQC regulated", None, "Domiciliary care services (Adults) - DCC", "Est Name 03", "4"),  # not head office, no location - included
        (date(2024, 4, 1), "104", "14", "No", "104", "Workplace has ownership", "Private sector", "CQC regulated", None, "Domiciliary care services (Adults) - DCC", "Est Name 04", "-1"),  # not head office, no location - included; region_id "-1" ("not known") sentinel
        (date(2024, 4, 1), "201", "20", "Yes", "201", "Workplace has ownership", "Private sector", "CQC regulated", "1-002", "Care home services with nursing - CHN", "Parent 01", "5"),  # parent account - included in parent lookup
        (date(2024, 4, 1), "202", "21", "No", "201", "Parent has ownership", "Private sector", "CQC regulated", "1-003", "Care home services with nursing - CHN", "Est Name 22", "6"),  # sub of a parent (by ownership) - classed as a parent-type row
        (date(2023, 1, 1), "999", "99", "No", "999", "Workplace has ownership", "Private sector", "CQC regulated", "1-999", "Care home services with nursing - CHN", "Old Import", "1"),  # older import date - excluded by max-import-date filter
    ]
    # fmt: on

    # ascwds_workplace_rows plus the purge-date columns main() drops before further processing.
    # fmt: off
    main_ascwds_workplace_rows = [
        (date(2024, 4, 1), "100", "10", "No", "100", "Workplace has ownership", "Private sector", "CQC regulated", "1-001", "Care home services with nursing - CHN", "Est Name 00", "1", date(2024, 4, 1), date(2022, 4, 1)),  # not purged
        (date(2024, 4, 1), "999", "98", "No", "999", "Workplace has ownership", "Private sector", "CQC regulated", "1-998", "Care home services with nursing - CHN", "Purged Est", "1", date(2020, 1, 1), date(2022, 4, 1)),  # purged - excluded before further processing
    ]
    # fmt: on

    main_cqc_location_rows = [
        (
            "1-001",
            date(2024, 4, 1),
            RegistrationStatus.deregistered,
            date(2024, 3, 15),
            HasSuccessor.has_successor,
        ),
    ]

    main_expected_single_and_subs_nmds_ids = ["10"]


@dataclass
class FlattenCQCRatings:
    def _current_ratings(location_id, key_question_ratings):
        return (
            location_id,
            "Registered",
            {
                "overall": {
                    "reportDate": "2024-01-01",
                    "rating": "Good",
                    "keyQuestionRatings": key_question_ratings,
                }
            },
        )

    def _kq(name, rating):
        return {"name": name, "rating": rating}

    # Distinct rating per key question shows each lands in its own column.
    # fmt: off
    _all_key_questions = [
        _kq("Safe", "safe_rating"),
        _kq("Well-led", "well_led_rating"),
        _kq("Caring", "caring_rating"),
        _kq("Responsive", "responsive_rating"),
        _kq("Effective", "effective_rating"),
    ]
    _all_key_questions_reordered = [
        _kq("Effective", "effective_rating"),
        _kq("Caring", "caring_rating"),
        _kq("Safe", "safe_rating"),
        _kq("Responsive", "responsive_rating"),
        _kq("Well-led", "well_led_rating"),
    ]
    _duplicate_name_key_questions = [
        _kq("Safe", "safe_rating"),
        _kq("Safe", "other_safe_rating"),
    ]
    _short_key_questions = [
        _kq("Well-led", "well_led_rating"),
        _kq("Safe", "safe_rating"),
    ]
    # fmt: on

    current_ratings_rows = [
        _current_ratings("1-001", _all_key_questions),
    ]

    current_ratings_duplicate_key_question_name_rows = [
        _current_ratings("1-001", _duplicate_name_key_questions),
    ]

    current_ratings_reordered_key_question_rows = [
        _current_ratings("1-001", _all_key_questions_reordered),
    ]

    expected_prepare_current_ratings_rows = [
        (
            "1-001",
            "Registered",
            date(2024, 1, 1),
            "Good",
            "safe_rating",
            "well_led_rating",
            "caring_rating",
            "responsive_rating",
            "effective_rating",
            "Current",
            "Pre SAF",
        ),
    ]

    current_ratings_short_key_question_list_rows = [
        _current_ratings("1-002", _short_key_questions),
    ]

    expected_prepare_current_ratings_short_key_question_list_rows = [
        (
            "1-002",
            "Registered",
            date(2024, 1, 1),
            "Good",
            "safe_rating",
            "well_led_rating",
            None,
            None,
            None,
            "Current",
            "Pre SAF",
        ),
    ]

    def _historic_entry(report_date, key_question_ratings):
        return {
            "reportDate": report_date,
            "overall": {"rating": "Good", "keyQuestionRatings": key_question_ratings},
        }

    historic_ratings_rows = [
        ("1-001", "Registered", [_historic_entry("2023-01-01", _all_key_questions)]),
    ]

    historic_ratings_duplicate_key_question_name_rows = [
        (
            "1-001",
            "Registered",
            [_historic_entry("2023-01-01", _duplicate_name_key_questions)],
        ),
    ]

    historic_ratings_reordered_key_question_rows = [
        (
            "1-001",
            "Registered",
            [_historic_entry("2023-01-01", _all_key_questions_reordered)],
        ),
    ]

    expected_prepare_historic_ratings_rows = [
        (
            "1-001",
            "Registered",
            date(2023, 1, 1),
            "Good",
            "safe_rating",
            "well_led_rating",
            "caring_rating",
            "responsive_rating",
            "effective_rating",
            "Historic",
            "Pre SAF",
        ),
    ]

    historic_ratings_duplicate_date_rows = [
        (
            "1-001",
            "Registered",
            [
                _historic_entry("2023-01-01", _short_key_questions),
                _historic_entry(
                    "2023-01-01",
                    [
                        _kq("Safe", "other_safe_rating"),
                        _kq("Well-led", "well_led_rating"),
                    ],
                ),
            ],
        ),
    ]

    expected_prepare_historic_ratings_duplicate_date_rows = [
        (
            "1-001",
            "Registered",
            date(2023, 1, 1),
            "Good",
            "safe_rating",
            "well_led_rating",
            None,
            None,
            None,
            "Historic",
            "Pre SAF",
        ),
        (
            "1-001",
            "Registered",
            date(2023, 1, 1),
            "Good",
            "other_safe_rating",
            "well_led_rating",
            None,
            None,
            None,
            "Historic",
            "Pre SAF",
        ),
    ]

    def _asg_kq(name, rating="Good"):
        return {"name": name, "rating": rating, "status": "Assessed"}

    def _asg_entry(published_datetime, assessment_plan_id, key_question_ratings):
        return {
            "assessmentPlanPublishedDateTime": published_datetime,
            "ratings": {
                "overall": [],
                "asgRatings": [
                    {
                        "assessmentPlanId": assessment_plan_id,
                        "title": "Care Home Assessment",
                        "assessmentDate": "2024-01-02",
                        "assessmentPlanStatus": "Assessed",
                        "name": "Care Homes",
                        "rating": "Good",
                        "status": "Current",
                        "keyQuestionRatings": key_question_ratings,
                    }
                ],
            },
        }

    prepare_assessment_ratings_rows = [
        (
            "1-001",
            "Registered",
            [
                _asg_entry(
                    "2024-01-01 00:00:00",
                    "AP1",
                    [
                        _asg_kq("Safe"),
                        _asg_kq("Well-led"),
                        _asg_kq("Caring"),
                        _asg_kq("Responsive"),
                        _asg_kq("Effective"),
                    ],
                )
            ],
        ),
    ]
    expected_prepare_assessment_ratings_data = {
        CQCL.location_id: ["1-001"],
        CQCL.registration_status: ["Registered"],
        CQCRatings.date: [date(2024, 1, 1)],
        CQCL.assessment_plan_id: ["AP1"],
        CQCL.title: ["Care Home Assessment"],
        CQCL.assessment_date: ["2024-01-02"],
        CQCL.assessment_plan_status: ["Assessed"],
        CQCL.dataset: ["SAF"],
        CQCL.name: ["Care Homes"],
        CQCRatings.current_or_historic: ["Current"],
        CQCRatings.overall_rating: ["Good"],
        CQCL.source_path: ["assessment.ratings.asg_ratings"],
        CQCRatings.safe_rating: ["Good"],
        CQCRatings.effective_rating: ["Good"],
        CQCRatings.caring_rating: ["Good"],
        CQCRatings.responsive_rating: ["Good"],
        CQCRatings.well_led_rating: ["Good"],
    }

    # "Safe" appears twice; the first in raw array order must win
    prepare_assessment_ratings_tiebreaker_rows = [
        (
            "1-001",
            "Registered",
            [
                _asg_entry(
                    "2024-02-01 00:00:00",
                    "AP2",
                    [
                        _asg_kq("Safe"),
                        _asg_kq("Safe", "Requires improvement"),
                        _asg_kq("Well-led"),
                        _asg_kq("Caring"),
                        _asg_kq("Responsive"),
                        _asg_kq("Effective"),
                    ],
                )
            ],
        ),
    ]
    expected_prepare_assessment_ratings_tiebreaker_data = {
        CQCL.location_id: ["1-001"],
        CQCL.registration_status: ["Registered"],
        CQCRatings.date: [date(2024, 2, 1)],
        CQCL.assessment_plan_id: ["AP2"],
        CQCL.title: ["Care Home Assessment"],
        CQCL.assessment_date: ["2024-01-02"],
        CQCL.assessment_plan_status: ["Assessed"],
        CQCL.dataset: ["SAF"],
        CQCL.name: ["Care Homes"],
        CQCRatings.current_or_historic: ["Current"],
        CQCRatings.overall_rating: ["Good"],
        CQCL.source_path: ["assessment.ratings.asg_ratings"],
        CQCRatings.safe_rating: ["Good"],
        CQCRatings.effective_rating: ["Good"],
        CQCRatings.caring_rating: ["Good"],
        CQCRatings.responsive_rating: ["Good"],
        CQCRatings.well_led_rating: ["Good"],
    }

    # 1-002 has null (not empty) keyQuestionRatings and must be dropped. 1-001 keeps
    # the output non-empty.
    prepare_assessment_ratings_null_key_question_ratings_rows = [
        *prepare_assessment_ratings_rows,
        (
            "1-002",
            "Registered",
            [
                {
                    "assessmentPlanPublishedDateTime": "2024-01-01 00:00:00",
                    "ratings": {
                        "overall": [
                            {
                                "rating": "Good",
                                "status": "Assessed",
                                "keyQuestionRatings": None,
                            }
                        ],
                        "asgRatings": [],
                    },
                }
            ],
        ),
    ]
    expected_prepare_assessment_ratings_null_key_question_ratings_data = (
        expected_prepare_assessment_ratings_data
    )

    prepare_assessment_ratings_overall_rows = [
        (
            "1-001",
            "Registered",
            [
                {
                    "assessmentPlanPublishedDateTime": "2024-01-01 00:00:00",
                    "ratings": {
                        "overall": [
                            {
                                "rating": "Good",
                                "status": "Assessed",
                                "keyQuestionRatings": [
                                    _asg_kq("Safe"),
                                    _asg_kq("Well-led"),
                                    _asg_kq("Caring"),
                                    _asg_kq("Responsive"),
                                    _asg_kq("Effective"),
                                ],
                            }
                        ],
                        "asgRatings": [],
                    },
                }
            ],
        ),
    ]
    prepare_assessment_ratings_unknown_key_question_rows = [
        (
            "1-001",
            "Registered",
            [
                _asg_entry(
                    "2024-01-01 00:00:00",
                    "AP1",
                    [
                        _asg_kq("Safe"),
                        _asg_kq("Well-led"),
                        _asg_kq("Caring"),
                        _asg_kq("Responsive"),
                        _asg_kq("Effective"),
                        _asg_kq("Unknown", "Inadequate"),
                    ],
                )
            ],
        ),
    ]
    expected_prepare_assessment_ratings_unknown_key_question_data = (
        expected_prepare_assessment_ratings_data
    )

    # Input column order: rating_sequence, reversed_rating_sequence, registration_status,
    # date, assessment_plan_id, title, assessment_date, assessment_plan_status, name,
    # source_path, dataset, latest_rating_flag, current_or_historic, overall/safe/
    # well_led/caring/responsive/effective ratings, five rating values, total, location_id.
    # fmt: off
    create_standard_ratings_dataset_rows = [
        (1, 1, "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15, "1-001"),
    ]
    expected_create_standard_ratings_dataset_rows = [
        ("1-001", "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15),
    ]

    # Rows 1 and 2 differ only in the dropped sequence columns; row 3 has a different safe rating.
    create_standard_ratings_dataset_duplicate_rows = [
        (1, 3, "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15, "1-001"),
        (2, 2, "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15, "1-001"),
        (3, 1, "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Requires improvement", "Good", "Good", "Good", "Good", 2, 3, 3, 3, 3, 14, "1-001"),
    ]
    expected_create_standard_ratings_dataset_duplicate_rows = [
        ("1-001", "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15),
        ("1-001", "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Requires improvement", "Good", "Good", "Good", "Good", 2, 3, 3, 3, 3, 14),
    ]

    # Both rows have nulls in the assessment columns and differ only in the dropped sequence columns.
    create_standard_ratings_dataset_null_rows = [
        (1, 2, "Registered", date(2024, 1, 1), None, None, None, None, None, None, "Pre SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15, "1-002"),
        (2, 1, "Registered", date(2024, 1, 1), None, None, None, None, None, None, "Pre SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15, "1-002"),
    ]
    expected_create_standard_ratings_dataset_null_rows = [
        ("1-002", "Registered", date(2024, 1, 1), None, None, None, None, None, None, "Pre SAF", 1, "Current", "Good", "Good", "Good", "Good", "Good", "Good", 3, 3, 3, 3, 3, 15),
    ]
    # fmt: on

    _short_location_id_hash = "b022a7e5cc45cf3dc578"  # sha256("1-123")[:20]
    _long_location_id_hash = "cf16d3a6b6648d845fda"  # sha256("1-12345678901")[:20]

    location_id_hash_short_rows = [("1-123",)]
    expected_location_id_hash_short_rows = [("1-123", _short_location_id_hash)]

    location_id_hash_long_rows = [("1-12345678901",)]
    expected_location_id_hash_long_rows = [("1-12345678901", _long_location_id_hash)]

    location_id_hash_repeated_rows = [("1-123",), ("1-123",)]
    expected_location_id_hash_repeated_rows = [
        ("1-123", _short_location_id_hash),
        ("1-123", _short_location_id_hash),
    ]

    location_id_hash_null_rows = [(None,), ("1-123",)]
    expected_location_id_hash_null_rows = [
        (None, None),
        ("1-123", _short_location_id_hash),
    ]

    location_id_hash_categorical_rows = [("1-123",)]
    expected_location_id_hash_categorical_rows = [("1-123", _short_location_id_hash)]

    location_id_hash_other_column_rows = [
        ("1-123", "Care Home Assessment"),
        ("1-12345678901", "Homecare Assessment"),
    ]
    expected_location_id_hash_other_column_rows = [
        ("1-123", "Care Home Assessment", _short_location_id_hash),
        ("1-12345678901", "Homecare Assessment", _long_location_id_hash),
    ]

    # Real labels, as the job raises on any label outside the known ratings.
    _main_key_questions = [
        _kq("Safe", "Outstanding"),
        _kq("Well-led", "Good"),
        _kq("Caring", "Requires improvement"),
        _kq("Responsive", "Inadequate"),
        _kq("Effective", "Good"),
    ]

    # fmt: off
    main_snapshot_rows = [
        ("1-001", "Registered", "Social Care Org"),
        ("1-002", "Registered", "Independent Healthcare Org"),  # not social care - excluded
        ("1-003", "Deregistered", "Social Care Org"),  # kept in ratings, not in benchmarks
    ]

    main_delta_rows = [
        ("1-001", "20240101", _current_ratings("1-001", _main_key_questions)[2], [_historic_entry("2023-01-01", _main_key_questions)], [_asg_entry("2024-01-01 00:00:00", "AP1", [_asg_kq("Safe")])]),
        ("1-001", "20230101", _current_ratings("1-001", _short_key_questions)[2], [], []),  # older import - excluded
        ("1-002", "20240101", _current_ratings("1-002", _main_key_questions)[2], [], []),
        ("1-003", "20240101", _current_ratings("1-003", _main_key_questions)[2], [], []),
    ]

    main_unknown_rating_delta_rows = [
        ("1-001", "20240101", _current_ratings("1-001", [_kq("Safe", "Excellent")])[2], [], []),
    ]

    main_ascwds_workplace_rows = [
        ("20240101", "2024", "01", "01", "100", "1-001"),
        ("20240101", "2024", "01", "01", "300", "1-003"),
    ]

    # Standard output has every location (including deregistered 1-003); benchmarks
    # only has current ratings of registered 1-001 that are in ASC-WDS.
    # fmt: off
    expected_main_standard_rows = [
        ("1-001", "Registered", date(2023, 1, 1), None, None, None, None, None, None, "Pre SAF", 0, "Historic", "Good", "Outstanding", "Good", "Requires improvement", "Inadequate", "Good", 4, 3, 2, 1, 3, 13, "3cdf1bbeade96b09f699"),
        ("1-001", "Registered", date(2024, 1, 1), "AP1", "Care Home Assessment", "2024-01-02", "Assessed", "Care Homes", "assessment.ratings.asg_ratings", "SAF", 1, "Current", "Good", "Good", None, None, None, None, 3, 0, 0, 0, 0, 3, "3cdf1bbeade96b09f699"),
        ("1-001", "Registered", date(2024, 1, 1), None, None, None, None, None, None, "Pre SAF", 0, "Current", "Good", "Outstanding", "Good", "Requires improvement", "Inadequate", "Good", 4, 3, 2, 1, 3, 13, "3cdf1bbeade96b09f699"),
        ("1-003", "Deregistered", date(2024, 1, 1), None, None, None, None, None, None, "Pre SAF", 1, "Current", "Good", "Outstanding", "Good", "Requires improvement", "Inadequate", "Good", 4, 3, 2, 1, 3, 13, "8ac02d9dcd1938ae962b"),
    ]
    # fmt: on

    expected_main_benchmark_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1)),
        ("1-001", "100", None, "Pre SAF", 1, "Good", date(2024, 1, 1)),
    ]
    # fmt: on

    def _formatted_ratings_row(
        location_id,
        ratings,
        registration_status="Registered",
        rating_date=date(2024, 1, 1),
    ):
        return (
            location_id,
            registration_status,
            rating_date,
            *ratings,
            "Current",
            "Pre SAF",
        )

    _valid_ratings = (
        "Outstanding",
        "Good",
        "Requires improvement",
        "Inadequate",
        "Good",
        "Good",
    )

    recode_unknown_codes_valid_ratings_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
    ]

    recode_unknown_codes_unknown_label_rows = [
        _formatted_ratings_row("1-001", ("Inspected but not rated",) * 6),
        _formatted_ratings_row("1-002", ("No published rating",) * 6),
        _formatted_ratings_row("1-003", ("Insufficient evidence to rate",) * 6),
        _formatted_ratings_row(
            "1-004", ("Evidence requirements partially / not yet scored",) * 6
        ),
        _formatted_ratings_row("1-005", ("No Approved Rating",) * 6),
        _formatted_ratings_row("1-006", ("",) * 6),
        _formatted_ratings_row("1-007", ("Regulations met",) * 6),
        _formatted_ratings_row("1-008", ("Not all regulations met",) * 6),
    ]
    expected_recode_unknown_codes_unknown_label_rows = [
        _formatted_ratings_row("1-001", (None,) * 6),
        _formatted_ratings_row("1-002", (None,) * 6),
        _formatted_ratings_row("1-003", (None,) * 6),
        _formatted_ratings_row("1-004", (None,) * 6),
        _formatted_ratings_row("1-005", (None,) * 6),
        _formatted_ratings_row("1-006", (None,) * 6),
        _formatted_ratings_row("1-007", (None,) * 6),
        _formatted_ratings_row("1-008", (None,) * 6),
    ]

    recode_unknown_codes_variant_rows = [
        _formatted_ratings_row(
            "1-001",
            (
                "OUTSTANDING",
                "  GOOD ",
                "Requires Improvement",
                "inadequate",
                "good",
                " Good",
            ),
        ),
    ]
    expected_recode_unknown_codes_variant_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
    ]

    # Unexpected labels are left for raise_on_unknown_ratings.
    recode_unknown_codes_unexpected_label_rows = [
        _formatted_ratings_row("1-001", ("Excellent",) * 6),
    ]

    recode_unknown_codes_null_ratings_rows = [
        _formatted_ratings_row("1-001", ("Good", None, None, None, None, None)),
    ]

    # Unknown labels outside the rating columns must survive.
    recode_unknown_codes_non_rating_columns_rows = [
        _formatted_ratings_row(
            "1-001",
            ("No published rating",) * 6,
            registration_status="No published rating",
        ),
    ]
    expected_recode_unknown_codes_non_rating_columns_rows = [
        _formatted_ratings_row(
            "1-001",
            (None,) * 6,
            registration_status="No published rating",
        ),
    ]

    # One populated rating column per row: each must keep its row.
    remove_blank_rows_one_rating_populated_rows = [
        _formatted_ratings_row("1-001", ("Good", None, None, None, None, None)),
        _formatted_ratings_row("1-002", (None, "Good", None, None, None, None)),
        _formatted_ratings_row("1-003", (None, None, "Good", None, None, None)),
        _formatted_ratings_row("1-004", (None, None, None, "Good", None, None)),
        _formatted_ratings_row("1-005", (None, None, None, None, "Good", None)),
        _formatted_ratings_row("1-006", (None, None, None, None, None, "Good")),
    ]

    # 1-002 has no ratings and must be removed. 1-001 keeps the output non-empty.
    remove_blank_rows_all_ratings_null_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
        _formatted_ratings_row("1-002", (None,) * 6),
    ]
    expected_remove_blank_rows_all_ratings_null_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
    ]

    remove_blank_rows_duplicate_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
        _formatted_ratings_row("1-001", _valid_ratings),
    ]
    expected_remove_blank_rows_duplicate_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
    ]

    remove_blank_rows_differing_rows = [
        _formatted_ratings_row("1-001", _valid_ratings, rating_date=date(2024, 1, 1)),
        _formatted_ratings_row("1-001", _valid_ratings, rating_date=date(2024, 2, 1)),
    ]

    def _numerical_ratings_row(location_id, ratings, values, total):
        return (location_id, *ratings, *values, total)

    add_numerical_ratings_rating_rows = [
        ("1-001", *(("Outstanding",) * 6)),
        ("1-002", *(("Good",) * 6)),
        ("1-003", *(("Requires improvement",) * 6)),
        ("1-004", *(("Inadequate",) * 6)),
    ]
    expected_add_numerical_ratings_rating_rows = [
        _numerical_ratings_row("1-001", ("Outstanding",) * 6, (4,) * 6, 20),
        _numerical_ratings_row("1-002", ("Good",) * 6, (3,) * 6, 15),
        _numerical_ratings_row("1-003", ("Requires improvement",) * 6, (2,) * 6, 10),
        _numerical_ratings_row("1-004", ("Inadequate",) * 6, (1,) * 6, 5),
    ]

    add_numerical_ratings_mixed_case_rows = [
        (
            "1-001",
            "OUTSTANDING",
            "good",
            "rEQUIRES improvement",
            "INADEQUATE",
            "Good",
            "Good",
        ),
    ]
    expected_add_numerical_ratings_mixed_case_rows = [
        _numerical_ratings_row(
            "1-001",
            (
                "OUTSTANDING",
                "good",
                "rEQUIRES improvement",
                "INADEQUATE",
                "Good",
                "Good",
            ),
            (4, 3, 2, 1, 3, 3),
            12,
        ),
    ]

    add_numerical_ratings_extra_spaces_rows = [
        ("1-001", *((" Requires   improvement ",) * 6)),
    ]
    expected_add_numerical_ratings_extra_spaces_rows = [
        _numerical_ratings_row(
            "1-001", (" Requires   improvement ",) * 6, (2,) * 6, 10
        ),
    ]

    raise_on_unknown_ratings_known_rows = [
        _formatted_ratings_row("1-001", _valid_ratings),
        _formatted_ratings_row("1-002", (None,) * 6),
    ]

    raise_on_unknown_ratings_unknown_rows = [
        _formatted_ratings_row("1-001", ("Excellent", "Good", None, None, None, None)),
        _formatted_ratings_row("1-002", (None, None, None, None, None, "Satisfactory")),
        _formatted_ratings_row("1-003", ("Excellent",) * 6),
    ]

    add_numerical_ratings_null_rows = [
        ("1-001", *((None,) * 6)),
    ]
    expected_add_numerical_ratings_null_rows = [
        _numerical_ratings_row("1-001", (None,) * 6, (0,) * 6, 0),
    ]

    add_numerical_ratings_unrecognised_rows = [
        ("1-001", *(("Excellent",) * 6)),
    ]
    expected_add_numerical_ratings_unrecognised_rows = [
        _numerical_ratings_row("1-001", ("Excellent",) * 6, (0,) * 6, 0),
    ]

    # Each column maps to its own value column. Overall (4) is left out of the total.
    add_numerical_ratings_total_rows = [
        (
            "1-001",
            "Outstanding",
            "Good",
            "Requires improvement",
            "Inadequate",
            "Good",
            "Outstanding",
        ),
    ]
    expected_add_numerical_ratings_total_rows = [
        _numerical_ratings_row(
            "1-001",
            (
                "Outstanding",
                "Good",
                "Requires improvement",
                "Inadequate",
                "Good",
                "Outstanding",
            ),
            (4, 3, 2, 1, 3, 4),
            13,
        ),
    ]

    # (location_id, rating_date, assessment_date, current_or_historic)
    add_latest_rating_flag_latest_date_rows = [
        ("1-001", date(2024, 1, 1), None, "Current"),
        ("1-001", date(2024, 3, 1), None, "Current"),
        ("1-001", date(2024, 2, 1), None, "Current"),
    ]
    expected_add_latest_rating_flag_latest_date_rows = [
        ("1-001", date(2024, 1, 1), None, "Current", 0),
        ("1-001", date(2024, 3, 1), None, "Current", 1),
        ("1-001", date(2024, 2, 1), None, "Current", 0),
    ]

    add_latest_rating_flag_two_locations_rows = [
        ("1-001", date(2024, 1, 1), None, "Current"),
        ("1-001", date(2024, 2, 1), None, "Current"),
        ("1-002", date(2023, 5, 1), None, "Current"),
        ("1-002", date(2022, 5, 1), None, "Current"),
    ]
    expected_add_latest_rating_flag_two_locations_rows = [
        ("1-001", date(2024, 1, 1), None, "Current", 0),
        ("1-001", date(2024, 2, 1), None, "Current", 1),
        ("1-002", date(2023, 5, 1), None, "Current", 1),
        ("1-002", date(2022, 5, 1), None, "Current", 0),
    ]

    add_latest_rating_flag_assessment_date_rows = [
        ("1-001", date(2024, 1, 1), "2024-01-05", "Current"),
        ("1-001", date(2024, 1, 1), "2024-02-05", "Current"),
    ]
    expected_add_latest_rating_flag_assessment_date_rows = [
        ("1-001", date(2024, 1, 1), "2024-01-05", "Current", 0),
        ("1-001", date(2024, 1, 1), "2024-02-05", "Current", 1),
    ]

    add_latest_rating_flag_null_assessment_date_rows = [
        ("1-001", date(2024, 1, 1), None, "Current"),
        ("1-001", date(2024, 1, 1), "2023-01-01", "Current"),
    ]
    expected_add_latest_rating_flag_null_assessment_date_rows = [
        ("1-001", date(2024, 1, 1), None, "Current", 0),
        ("1-001", date(2024, 1, 1), "2023-01-01", "Current", 1),
    ]

    add_latest_rating_flag_null_rating_date_rows = [
        (
            "1-001",
            None,
            "2025-01-01",
            "Current",
        ),
        ("1-001", date(2020, 1, 1), None, "Current"),
    ]
    expected_add_latest_rating_flag_null_rating_date_rows = [
        ("1-001", None, "2025-01-01", "Current", 0),
        ("1-001", date(2020, 1, 1), None, "Current", 1),
    ]

    add_latest_rating_flag_tied_rows = [
        ("1-001", date(2024, 1, 1), "2024-01-02", "Current"),
        ("1-001", date(2024, 1, 1), "2024-01-02", "Historic"),
        ("1-001", date(2024, 1, 1), "2024-01-02", None),
    ]

    # Historic sorts ahead of Current on the extra column, so only the explicit
    # current_or_historic ordering can make Current win.
    add_latest_rating_flag_current_tie_rows = [
        ("1-001", date(2024, 1, 1), "2024-01-02", "Good", "Historic"),
        ("1-001", date(2024, 1, 1), "2024-01-02", "Outstanding", "Current"),
    ]
    expected_add_latest_rating_flag_current_tie_rows = [
        ("1-001", date(2024, 1, 1), "2024-01-02", "Outstanding", "Current", 1),
        ("1-001", date(2024, 1, 1), "2024-01-02", "Good", "Historic", 0),
    ]

    # 1-001 sits between the two 1-002 rows.
    add_latest_rating_flag_non_adjacent_rows = [
        ("1-002", date(2024, 1, 1), None, "Historic"),
        ("1-001", date(2024, 1, 1), None, "Historic"),
        ("1-002", date(2024, 4, 1), None, "Current"),
    ]
    expected_add_latest_rating_flag_non_adjacent_rows = [
        ("1-002", date(2024, 1, 1), None, "Historic", 0),
        ("1-001", date(2024, 1, 1), None, "Historic", 1),
        ("1-002", date(2024, 4, 1), None, "Current", 1),
    ]

    expected_add_good_and_outstanding_flag_good_rows = [("1-001", "Good", 3, 1)]

    expected_add_good_and_outstanding_flag_below_good_rows = [
        ("1-001", "Outstanding", 4, 0),
        ("1-001", "Requires improvement", 2, 0),
    ]

    # Rows of the two locations alternate to show each location is flagged on its own.
    expected_add_good_and_outstanding_flag_two_locations_rows = [
        ("1-001", "Outstanding", 4, 1),
        ("1-002", "Outstanding", 4, 0),
        ("1-001", "Good", 3, 1),
        ("1-002", "Requires improvement", 2, 0),
    ]

    # Null-rated rows have value 0 and are ignored when taking the minimum.
    expected_add_good_and_outstanding_flag_all_null_rated_rows = [
        ("1-001", None, 0, 0),
        ("1-001", None, 0, 0),
    ]
    expected_add_good_and_outstanding_flag_null_and_good_rows = [
        ("1-001", "Good", 3, 1),
        ("1-001", None, 0, 1),
    ]
    expected_add_good_and_outstanding_flag_null_and_below_good_rows = [
        ("1-001", "Requires improvement", 2, 0),
        ("1-001", None, 0, 0),
    ]

    join_establishment_ids_matching_ratings_rows = [("1-001", "Good")]
    join_establishment_ids_matching_ascwds_rows = [("1-001", "100", "20240101")]
    expected_join_establishment_ids_matching_rows = [("1-001", "Good", "100")]

    join_establishment_ids_unmatched_ratings_rows = [
        ("1-001", "Good"),
        ("1-002", "Good"),
    ]
    join_establishment_ids_unmatched_ascwds_rows = [("1-001", "100", "20240101")]
    expected_join_establishment_ids_unmatched_rows = [
        ("1-001", "Good", "100"),
        ("1-002", "Good", None),
    ]

    # Input column order: location_id, establishment_id, name, dataset, flag,
    # overall_rating, date, safe_rating (dropped from the output).
    # fmt: off
    create_benchmark_ratings_dataset_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1), "Good"),
    ]
    expected_create_benchmark_ratings_dataset_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1)),
    ]

    create_benchmark_ratings_dataset_null_establishment_id_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1), "Good"),
        ("1-002", None, "Care Homes", "SAF", 1, "Good", date(2024, 1, 1), "Good"),
    ]
    expected_create_benchmark_ratings_dataset_null_establishment_id_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1)),
    ]

    create_benchmark_ratings_dataset_null_overall_rating_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1), "Good"),
        ("1-002", "200", "Care Homes", "SAF", 0, None, date(2024, 1, 1), "Good"),
    ]
    expected_create_benchmark_ratings_dataset_null_overall_rating_rows = [
        ("1-001", "100", "Care Homes", "SAF", 1, "Good", date(2024, 1, 1)),
    ]
    # fmt: on
