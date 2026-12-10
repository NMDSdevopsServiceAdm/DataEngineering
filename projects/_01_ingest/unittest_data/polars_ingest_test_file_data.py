from dataclasses import dataclass
from datetime import date
from typing import Any, Optional

from utils.column_names.cleaned_data_files.ascwds_worker_cleaned import (
    AscwdsWorkerCleanedColumns as AWKClean,
)
from utils.column_names.cleaned_data_files.ascwds_workplace_cleaned import (
    AscwdsWorkplaceCleanedColumns as AWPClean,
)
from utils.column_names.cleaned_data_files.ons_cleaned import (
    OnsCleanedColumns as ONSClean,
)
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_names.raw_data_files.ons_columns import (
    OnsPostcodeDirectoryColumns as ONS,
)
from utils.column_values.categorical_column_values import (
    RUI,
    CareHome,
    ContemporaryCSSR,
    Dormancy,
    HasSuccessor,
    LocationType,
    PrimaryServiceType,
    PrimaryServiceTypeSecondLevel,
    Region,
    RegistrationStatus,
    RelatedLocation,
    Sector,
    Services,
    Specialisms,
)
from utils.column_values.categorical_column_values import (
    SpecialistGeneralistOther as SpecGenOther,
)
from utils.column_values.ascwds_labelled_vocab import (
    EmploymentStatusLabels,
    MainJobRoleLabels,
)


@dataclass
class FlattenUtilsData:
    flatten_struct_fields_empty_struct_row = [
        ("1-001", "20250101", None, None),
    ]
    expected_flatten_struct_fields_empty_struct_row = [
        ("1-001", "20250101", None, None, None, None),
    ]

    field_1 = "field_1"
    field_2 = "field_2"
    flatten_struct_fields_populated_struct_row = [
        (
            "1-001",
            "20250101",
            [
                {field_1: "s1f1a1", field_2: "s1f2a1"},
                {field_1: "s1f1a2", field_2: "s1f2a2"},
            ],
            [{field_1: "s2f1a", field_2: "s2f2a"}],
        ),
        (
            "1-002",
            "20250101",
            [{field_1: "s1f1x", field_2: "s1f2y"}, {field_1: None, field_2: None}],
            [
                {field_1: "s2f1x1", field_2: "s2f2y1"},
                {field_1: "s2f1x2", field_2: "s2f2y2"},
            ],
        ),
    ]
    expected_flatten_struct_fields_populated_struct_row = [
        (
            "1-001",
            "20250101",
            [
                {field_1: "s1f1a1", field_2: "s1f2a1"},
                {field_1: "s1f1a2", field_2: "s1f2a2"},
            ],
            [{field_1: "s2f1a", field_2: "s2f2a"}],
            ["s1f1a1", "s1f1a2"],
            ["s2f2a"],
        ),
        (
            "1-002",
            "20250101",
            [{field_1: "s1f1x", field_2: "s1f2y"}, {field_1: None, field_2: None}],
            [
                {field_1: "s2f1x1", field_2: "s2f2y1"},
                {field_1: "s2f1x2", field_2: "s2f2y2"},
            ],
            ["s1f1x", None],
            ["s2f2y1", "s2f2y2"],
        ),
    ]


@dataclass
class ConvertDeltaToFullUtilsData:
    load_latest_snapshot = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20250101, 20250201, 20250201, 20250301),
    ]
    load_latest_snapshot_existing_dates = [20250101, 20250201]
    expected_load_latest_snapshot = [
        ("1-001", "1-002"),
        (20250201, 20250201),
    ]

    create_full_snapshot_full_lf = [
        ("1-001", "1-002", "1-003"),
        ("Y", "Y", "Y"),
        (1, 2, 3),
        (20250101, 20250101, 20250101),
    ]
    create_full_snapshot_delta_lf = [
        ("1-002", "1-004"),
        ("Y", "N"),
        (4, None),
        (20250201, 20250201),
    ]
    expected_create_full_snapshot_lf = [
        ("1-001", "1-002", "1-003", "1-004"),
        ("Y", "Y", "Y", "N"),
        (1, 4, 3, None),
        (20250101, 20250201, 20250101, 20250201),
    ]

    apply_partitions = [
        ("1-001", "1-002", "1-003", "1-004"),
        (2025, 2025, 2025, 2025),
        (2, 2, 2, 3),
        (1, 1, 1, 2),
        (20250201, 20250201, 20250201, 20250302),
    ]
    apply_partitions_import_date_int = 20250302
    apply_partitions_import_date_str = "20250302"
    expected_apply_partitions = [
        ("1-001", "1-002", "1-003", "1-004"),
        (2025, 2025, 2025, 2025),
        (3, 3, 3, 3),
        (2, 2, 2, 2),
        (20250302, 20250302, 20250302, 20250302),
    ]


@dataclass
class ExtractRegisteredManagerNamesData:
    explode_contacts_information_when_single_contact = [
        ("1-001",),
        (20240101,),
        (CareHome.care_home,),
        (
            [
                {
                    CQCL.name: "Activity 1",
                    CQCL.code: "A1",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
        ),
    ]
    expected_explode_contacts_information_when_single_contact = [
        ("1-001",),
        (20240101,),
        (
            {
                CQCL.name: "Activity 1",
                CQCL.code: "A1",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
        ),
        (
            {
                CQCL.person_family_name: "Surname",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]

    explode_contacts_information_when_multiple_activities = [
        ("1-001", "1-002"),
        (20240101, 20240101),
        (CareHome.care_home, CareHome.not_care_home),
        (
            [
                {
                    CQCL.name: "Activity 1a",
                    CQCL.code: "A1a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_1a",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
                {
                    CQCL.name: "Activity 1b",
                    CQCL.code: "A1b",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_1b",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
            [
                {
                    CQCL.name: "Activity 2a",
                    CQCL.code: "A2a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
                {
                    CQCL.name: "Activity 2b",
                    CQCL.code: "A2b",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
        ),
    ]
    expected_explode_contacts_information_when_multiple_activities = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240101, 20240101, 20240101),
        (
            {
                CQCL.name: "Activity 1a",
                CQCL.code: "A1a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1a",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 1b",
                CQCL.code: "A1b",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1b",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2a",
                CQCL.code: "A2a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2b",
                CQCL.code: "A2b",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
        ),
        (
            {
                CQCL.person_family_name: "Surname_1a",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_1b",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]

    explode_contacts_information_when_multiple_contacts_per_activity = [
        ("1-001", "1-002"),
        (20240101, 20240101),
        (CareHome.care_home, CareHome.not_care_home),
        (
            [
                {
                    CQCL.name: "Activity 1",
                    CQCL.code: "A1",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_1a",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                        {
                            CQCL.person_family_name: "Surname_1b",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
            [
                {
                    CQCL.name: "Activity 2a",
                    CQCL.code: "A2a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
        ),
    ]
    expected_explode_contacts_information_when_multiple_contacts_per_activity = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240101, 20240101, 20240101),
        (
            {
                CQCL.name: "Activity 1",
                CQCL.code: "A1",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1a",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_1b",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 1",
                CQCL.code: "A1",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1a",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_1b",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2a",
                CQCL.code: "A2a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2a",
                CQCL.code: "A2a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
        ),
        (
            {
                CQCL.person_family_name: "Surname_1a",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_1b",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]

    explode_contacts_information_when_multiple_activities_and_multple_contacts_per_activity = [
        ("1-001", "1-002"),
        (20240101, 20240101),
        (CareHome.care_home, CareHome.not_care_home),
        (
            [
                {
                    CQCL.name: "Activity 1a",
                    CQCL.code: "A1a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_1a",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
                {
                    CQCL.name: "Activity 1b",
                    CQCL.code: "A1b",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_1b",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
            [
                {
                    CQCL.name: "Activity 2a",
                    CQCL.code: "A2a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                        {
                            CQCL.person_family_name: "Surname_2",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
            ],
        ),
    ]
    expected_explode_contacts_information_when_multiple_activities_and_multple_contacts_per_activity = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240101, 20240101, 20240101),
        (
            {
                CQCL.name: "Activity 1a",
                CQCL.code: "A1a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1a",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 1b",
                CQCL.code: "A1b",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_1b",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2a",
                CQCL.code: "A2a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
            {
                CQCL.name: "Activity 2a",
                CQCL.code: "A2a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                    {
                        CQCL.person_family_name: "Surname_2",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
        ),
        (
            {
                CQCL.person_family_name: "Surname_1a",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_1b",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname_2",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]

    explode_contacts_information_when_contains_empty_contacts = [
        ("1-001", "1-002"),
        (20240101, 20240101),
        (CareHome.care_home, CareHome.not_care_home),
        (
            [
                {
                    CQCL.name: "Activity 1a",
                    CQCL.code: "A1a",
                    CQCL.contacts: [
                        {
                            CQCL.person_family_name: "Surname",
                            CQCL.person_given_name: "Name",
                            CQCL.person_roles: ["Registered Manager"],
                            CQCL.person_title: "M",
                        },
                    ],
                },
                {CQCL.name: "Activity 1b", CQCL.code: "A1b", CQCL.contacts: []},
            ],
            [
                {CQCL.name: "Activity 2", CQCL.code: "A2", CQCL.contacts: []},
            ],
        ),
    ]
    expected_explode_contacts_information_when_contains_empty_contacts = [
        ("1-001",),
        (20240101,),
        (
            {
                CQCL.name: "Activity 1a",
                CQCL.code: "A1a",
                CQCL.contacts: [
                    {
                        CQCL.person_family_name: "Surname",
                        CQCL.person_given_name: "Name",
                        CQCL.person_roles: ["Registered Manager"],
                        CQCL.person_title: "M",
                    },
                ],
            },
        ),
        (
            {
                CQCL.person_family_name: "Surname",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]

    select_and_create_full_name_when_given_and_family_name_both_populated = [
        ("1-001",),
        (20240101,),
        (CareHome.care_home,),
        (
            {
                CQCL.person_family_name: "Surname",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]
    expected_select_and_create_full_name_when_given_and_family_name_both_populated = [
        ("1-001",),
        (20240101,),
        ("Name Surname",),
    ]

    select_and_create_full_name_when_given_or_family_name_or_null = [
        ("1-001", "1-002", "1-003"),
        (20240101, 20240101, 20240101),
        (CareHome.care_home, CareHome.care_home, CareHome.care_home),
        (
            {
                CQCL.person_family_name: None,
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname",
                CQCL.person_given_name: None,
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
            {
                CQCL.person_family_name: "Surname",
                CQCL.person_given_name: "Name",
                CQCL.person_roles: ["Registered Manager"],
                CQCL.person_title: "M",
            },
        ),
    ]
    expected_select_and_create_full_name_when_given_or_family_name_or_null = [
        ("1-003",),
        (20240101,),
        ("Name Surname",),
    ]

    select_and_create_full_name_without_contact = [
        ("1-001",),
        (20240101,),
        (CareHome.care_home,),
        (None,),
    ]

    add_registered_manager_names_full_lf = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
        ),
    ]

    registered_manager_names_without_duplicates = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            "Name Surname_1",
            "Name Surname_2",
            "Name Surname_3",
            "Name Surname_4",
        ),
    ]
    expected_add_registered_manager_names_without_duplicates = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
        ),
        (
            ["Name Surname_1"],
            ["Name Surname_2"],
            ["Name Surname_3"],
            ["Name Surname_4"],
        ),
    ]

    registered_manager_names_with_duplicates = [
        ("1-001", "1-001", "1-001", "1-002", "1-002", "1-002"),
        (20240101, 20240201, 20240201, 20240101, 20240101, 20240201),
        (
            "Name Surname_1",
            "Name Surname_1",
            "Name Surname_1",
            "Name Surname_2",
            "Name Surname_2",
            "Name Surname_2",
        ),
    ]
    expected_add_registered_manager_names_with_duplicates = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
        ),
        (
            ["Name Surname_1"],
            ["Name Surname_1"],
            ["Name Surname_2"],
            ["Name Surname_2"],
        ),
    ]

    registered_manager_names_with_locations_with_multiple_managers = [
        ("1-001", "1-001", "1-001", "1-002", "1-002", "1-002", "1-002", "1-002"),
        (
            20240101,
            20240201,
            20240201,
            20240101,
            20240101,
            20240201,
            20240201,
            20240201,
        ),
        (
            "Name Surname_1",
            "Name Surname_2",
            "Name Surname_1",
            "Name Surname_3",
            "Name Surname_1",
            "Name Surname_2",
            "Name Surname_3",
            "Name Surname_1",
        ),
    ]
    expected_registered_manager_names_with_locations_with_multiple_managers = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
        ),
        (
            ["Name Surname_1"],
            ["Name Surname_1", "Name Surname_2"],
            ["Name Surname_1", "Name Surname_3"],
            ["Name Surname_1", "Name Surname_2", "Name Surname_3"],
        ),
    ]

    registered_manager_names_with_locations_without_contact_names = [
        ("1-001",),
        (20240101,),
        ("Name Surname",),
    ]
    expected_registered_manager_names_with_locations_without_contact_names = [
        ("1-001", "1-001", "1-002", "1-002"),
        (20240101, 20240201, 20240101, 20240201),
        (
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
            CareHome.care_home,
        ),
        (["Name Surname"], None, None, None),
    ]


@dataclass
class LocationsCleanUtilsData:
    # fmt: off
    save_latest_full_snapshot_rows  = [
        ("1-001", "1-901", date(2025, 1, 1), RegistrationStatus.registered, None, LocationType.social_care_identifier, ["HSCA Successor"]),
        ("1-001", "1-901", date(2025, 1, 1), RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, ["HSCA Successor"]),
        ("1-001", "1-901", date(2025, 2, 1), RegistrationStatus.registered, None, LocationType.social_care_identifier, None),
        ("1-002", "1-901", date(2025, 2, 1), RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, ["HSCA Successor", "HSCA Predecessor"]),
        ("1-003", "1-901", date(2025, 2, 1), RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, ["HSCA Predecessor"]),
        ("1-004", "1-901", date(2025, 2, 1), RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, []),
        ("1-005", "1-901", date(2025, 2, 1), RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, None),
    ]
    expected_save_latest_full_snapshot_rows = [
        (date(2025, 2, 1), "1-001", RegistrationStatus.registered, None, LocationType.social_care_identifier, HasSuccessor.no_successor),
        (date(2025, 2, 1), "1-002", RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, HasSuccessor.has_successor),
        (date(2025, 2, 1), "1-003", RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, HasSuccessor.no_successor),
        (date(2025, 2, 1), "1-004", RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, HasSuccessor.no_successor),
        (date(2025, 2, 1), "1-005", RegistrationStatus.deregistered, date(2025, 1, 1), LocationType.social_care_identifier, HasSuccessor.no_successor),
    ]
    # fmt: on

    clean_provider_id_column_rows = [
        ("1-001", "1-001"),
        ("1-123456789", "1-123"),
        ("20240101", "20240201"),
    ]

    long_provider_id_column_rows = [
        ("1-001",),
        ("1-223456789 1-223456789",),
        ("20240101",),
    ]
    expected_long_provider_id_column_rows = [
        ("1-001",),
        (None,),
        ("20240101",),
    ]

    impute_missing_values_single_col_rows = [
        ("1-001", "1-001", "1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 3, 1), date(2024, 4, 1)),
        (None, None, "Prov ID", None),
        (None, None, None, None),
    ]
    expected_impute_missing_values_single_col_rows = [
        ("1-001", "1-001", "1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 3, 1), date(2024, 4, 1)),
        ("Prov ID", "Prov ID", "Prov ID", "Prov ID"),
        (None, None, None, None),
    ]

    impute_missing_values_multiple_cols_rows = [
        ("1-001", "1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 3, 1)),
        (None, "Prov ID", None),
        (
            ["Service 1", "Service 2"],
            None,
            None,
        ),
    ]
    expected_impute_missing_values_multiple_cols_rows = [
        ("1-001", "1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 3, 1)),
        ("Prov ID", "Prov ID", "Prov ID"),
        (
            ["Service 1", "Service 2"],
            ["Service 1", "Service 2"],
            ["Service 1", "Service 2"],
        ),
    ]

    impute_missing_values_imputation_partitions_rows = [
        ("1-001", "1-001", "1-002", "1-002"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 1, 1), date(2024, 2, 1)),
        (None, "1-101", "1-102", None),
        (None, None, None, None),
    ]
    expected_impute_missing_values_imputation_partitions_rows = [
        ("1-001", "1-001", "1-002", "1-002"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 1, 1), date(2024, 2, 1)),
        ("1-101", "1-101", "1-102", "1-102"),
        (None, None, None, None),
    ]

    impute_missing_values_out_of_order_dates_rows = [
        ("1-001", "1-001", "1-001", "1-001"),
        (date(2024, 3, 1), date(2024, 2, 1), date(2024, 4, 1), date(2024, 1, 1)),
        ("1-103", "1-102", None, None),
        (None, None, None, None),
    ]
    expected_impute_missing_values_out_of_order_dates_rows = [
        ("1-001", "1-001", "1-001", "1-001"),
        (date(2024, 3, 1), date(2024, 2, 1), date(2024, 4, 1), date(2024, 1, 1)),
        ("1-103", "1-102", "1-103", "1-102"),
        (None, None, None, None),
    ]

    impute_missing_values_fully_null_rows = [
        ("1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1)),
        (None, None),
        (None, None),
    ]
    expected_impute_missing_values_fully_null_rows = [
        ("1-001", "1-001"),
        (date(2024, 1, 1), date(2024, 2, 1)),
        (None, None),
        (None, None),
    ]

    impute_missing_values_multiple_partitions_and_missing_data_rows = [
        ("1-001", "1-001", "1-002", "1-002"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 2, 1), date(2024, 1, 1)),
        ("1-101", None, None, "1-102"),
        (None, ["Service 1", "Service 2"], None, None),
    ]
    expected_impute_missing_values_multiple_partitions_and_missing_data_rows = [
        ("1-001", "1-001", "1-002", "1-002"),
        (date(2024, 1, 1), date(2024, 2, 1), date(2024, 2, 1), date(2024, 1, 1)),
        ("1-101", "1-101", "1-102", "1-102"),
        (["Service 1", "Service 2"], ["Service 1", "Service 2"], None, None),
    ]

    impute_missing_values_overwrites_empty_lists_rows = [
        ("1-001", "1-001", "1-001", "1-001", "1-001"),
        (
            date(2024, 1, 1),
            date(2024, 2, 1),
            date(2024, 3, 1),
            date(2024, 4, 1),
            date(2024, 5, 1),
        ),
        ("1-101", "1-101", "1-101", "1-101", "1-101"),
        ([], ["Service 1"], [], ["Service 2"], None),
    ]
    expected_impute_missing_values_overwrites_empty_lists_rows = [
        ("1-001", "1-001", "1-001", "1-001", "1-001"),
        (
            date(2024, 1, 1),
            date(2024, 2, 1),
            date(2024, 3, 1),
            date(2024, 4, 1),
            date(2024, 5, 1),
        ),
        ("1-101", "1-101", "1-101", "1-101", "1-101"),
        (["Service 1"], ["Service 1"], ["Service 1"], ["Service 2"], ["Service 2"]),
    ]

    assign_cqc_sector = [
        ("1-001", "1-002"),
        ("1-0001", "1-0002"),
    ]
    expected_assign_cqc_sector_local_authority = [
        ("1-001", "1-002"),
        ("1-0001", "1-0002"),
        (Sector.local_authority, Sector.local_authority),
    ]
    expected_assign_cqc_sector_independent = [
        ("1-001", "1-002"),
        ("1-0001", "1-0002"),
        (Sector.independent, Sector.independent),
    ]

    # fmt: off
    primary_service_type_rows = [
        ("1-001", "1-0001", [Services.domiciliary_care_service,],),
        ("1-002", "1-0002", [Services.care_home_service_with_nursing,],),
        ("1-003", "1-0003", [Services.care_home_service_without_nursing,],),
        ("1-004", "1-0004", [Services.care_home_service_with_nursing, Services.care_home_service_without_nursing,],),
        ("1-005", "1-0005", [Services.care_home_service_without_nursing, "Fake service",],),
        ("1-006", "1-0006", [Services.care_home_service_with_nursing, Services.domiciliary_care_service,],),
        ("1-007", "1-0007", [Services.care_home_service_without_nursing, Services.care_home_service_with_nursing,],),
        ("1-008", "1-0008", [Services.care_home_service_without_nursing, Services.domiciliary_care_service,],),
        ("1-009", "1-0009", [Services.domiciliary_care_service, Services.care_home_service_without_nursing,],),
        ("1-010", "1-0010", [Services.domiciliary_care_service, Services.care_home_service_with_nursing,],),
    ]
    expected_primary_service_type_rows = [
        ("1-001", "1-0001", [Services.domiciliary_care_service,], PrimaryServiceType.non_residential,),
        ("1-002", "1-0002", [Services.care_home_service_with_nursing,], PrimaryServiceType.care_home_with_nursing,),
        ("1-003", "1-0003", [Services.care_home_service_without_nursing,], PrimaryServiceType.care_home_only,),
        ("1-004", "1-0004", [Services.care_home_service_with_nursing, Services.care_home_service_without_nursing,], PrimaryServiceType.care_home_with_nursing,),
        ("1-005", "1-0005", [Services.care_home_service_without_nursing, "Fake service",], PrimaryServiceType.care_home_only,),
        ("1-006", "1-0006", [Services.care_home_service_with_nursing, Services.domiciliary_care_service,], PrimaryServiceType.care_home_with_nursing,),
        ("1-007", "1-0007", [Services.care_home_service_without_nursing, Services.care_home_service_with_nursing,], PrimaryServiceType.care_home_with_nursing,),
        ("1-008", "1-0008", [Services.care_home_service_without_nursing, Services.domiciliary_care_service,], PrimaryServiceType.care_home_only,),
        ("1-009", "1-0009", [Services.domiciliary_care_service, Services.care_home_service_without_nursing,], PrimaryServiceType.care_home_only,),
        ("1-010", "1-0010", [Services.domiciliary_care_service, Services.care_home_service_with_nursing,], PrimaryServiceType.care_home_with_nursing,),
    ]

    realign_carehome_column_rows = [
        ("1-001", CareHome.care_home, PrimaryServiceType.care_home_only,),
        ("1-002", CareHome.not_care_home, PrimaryServiceType.care_home_only,),
        ("1-003", CareHome.care_home, PrimaryServiceType.care_home_with_nursing,),
        ("1-004", CareHome.not_care_home, PrimaryServiceType.care_home_with_nursing,),
        ("1-005", CareHome.care_home, PrimaryServiceType.non_residential,),
        ("1-006", CareHome.not_care_home, PrimaryServiceType.non_residential,),
    ]
    expected_realign_carehome_column_rows = [
        ("1-001", CareHome.care_home, PrimaryServiceType.care_home_only,),
        ("1-002", CareHome.care_home, PrimaryServiceType.care_home_only,),
        ("1-003", CareHome.care_home, PrimaryServiceType.care_home_with_nursing,),
        ("1-004", CareHome.care_home, PrimaryServiceType.care_home_with_nursing,),
        ("1-005", CareHome.not_care_home, PrimaryServiceType.non_residential,),
        ("1-006", CareHome.not_care_home, PrimaryServiceType.non_residential,),
    ]


    add_related_location_column_rows = [
        ("1-001", "1-002", "1-003", "1-004"),
        (None, [], ["HSCA Predecessor",], ["HSCA Predecessor", "Anything else"],),
    ]
    expected_add_related_location_column_rows = add_related_location_column_rows + [
        (
            RelatedLocation.no_related_location,
            RelatedLocation.no_related_location,
            RelatedLocation.has_related_location,
            RelatedLocation.has_related_location,
        ),
    ]
    # fmt: on

    expected_clean_and_impute_registration_date_when_reg_date_before_or_equal_to_import_date_rows = [
        ("1-001", "1-002"),
        (date(2025, 1, 1), date(2025, 1, 1)),
        (date(2025, 1, 1), date(2025, 1, 2)),
        (date(2025, 1, 1), date(2025, 1, 1)),
    ]
    expected_clean_and_impute_registration_date_when_reg_date_null_rows = [
        ("1-001",),
        (None,),
        (date(2025, 1, 1),),
        (date(2025, 1, 1),),
    ]
    expected_clean_and_impute_registration_date_when_reg_date_after_import_date_and_only_one_reg_date_rows = [
        ("1-001",),
        (date(2025, 1, 2),),
        (date(2025, 1, 1),),
        (date(2025, 1, 1),),
    ]
    expected_clean_and_impute_registration_date_when_reg_date_after_import_date_and_has_other_acceptable_reg_date_rows = [
        ("1-001", "1-001"),
        (date(2025, 1, 5), date(2025, 1, 1)),
        (date(2025, 1, 4), date(2025, 1, 3)),
        (date(2025, 1, 1), date(2025, 1, 1)),
    ]
    expected_clean_and_impute_registration_date_when_reg_date_after_import_date_and_import_date_out_of_order_rows = [
        ("1-001", "1-001"),
        (date(2025, 1, 5), date(2025, 1, 6)),
        (date(2025, 1, 4), date(2025, 1, 3)),
        (date(2025, 1, 3), date(2025, 1, 3)),
    ]
    # fmt: off
    clean_and_impute_registration_date_when_given_mixed_scenarios_rows = [
        ("1-001", "1-002", "1-002", "1-003", "1-003"),
        (
            date(2025, 1, 10), # registration date after import date, no other import dates.
            date(2025, 1, 10), # registration date after import date, has other import dates.
            date(2025, 1, 10), # registration date after import date, has other import dates.
            date(2025, 1, 1), # registration date before import date.
            date(2025, 1, 1) # registration date same as import date.
        ),
        (
            date(2025, 1, 2),
            date(2025, 1, 2),
            date(2025, 1, 11),
            date(2025, 1, 2),
            date(2025, 1, 1)
        ),
    ]
    expected_clean_and_impute_registration_date_when_given_mixed_scenarios_rows = (
        clean_and_impute_registration_date_when_given_mixed_scenarios_rows
        + [
            (
                date(2025, 1, 2),
                date(2025, 1, 2),
                date(2025, 1, 2),
                date(2025, 1, 1),
                date(2025, 1, 1)
            )
        ]
    )
    # fmt: on

    test_list_of_specialisms = [
        Specialisms.dementia,
        Specialisms.learning_disabilities,
        Specialisms.mental_health,
    ]
    classify_specialisms_rows = [
        ("1-001", "1-002", "1-003"),
        (
            [Specialisms.dementia],
            [Specialisms.dementia, Specialisms.learning_disabilities],
            [Specialisms.adults_over_65],
        ),
    ]
    expected_classify_specialisms_rows = [
        ("1-001", "1-002", "1-003"),
        (
            [Specialisms.dementia],
            [Specialisms.dementia, Specialisms.learning_disabilities],
            [Specialisms.adults_over_65],
        ),
        (SpecGenOther.specialist, SpecGenOther.generalist, SpecGenOther.other),
        (SpecGenOther.other, SpecGenOther.generalist, SpecGenOther.other),
        (SpecGenOther.other, SpecGenOther.other, SpecGenOther.other),
    ]

    remove_specialist_colleges_rows = [
        ("1-001", "1-002", "1-003", "1-004", "1-005"),
        (
            [Services.care_home_service_with_nursing],
            [
                Services.care_home_service_with_nursing,
                Services.domiciliary_care_service,
            ],
            [
                Services.care_home_service_with_nursing,
                Services.specialist_college_service,
            ],
            None,
            [Services.specialist_college_service],
        ),
    ]
    expected_remove_specialist_colleges_rows = [
        ("1-001", "1-002", "1-003", "1-004"),
        (
            [Services.care_home_service_with_nursing],
            [
                Services.care_home_service_with_nursing,
                Services.domiciliary_care_service,
            ],
            [
                Services.care_home_service_with_nursing,
                Services.specialist_college_service,
            ],
            None,
        ),
    ]

    allocate_primary_service_type_second_level_rows = [
        (
            "1-001",
            "1-002",
            "1-003",
            "1-004",
            "1-005",
            "1-006",
            "1-007",
            "1-008",
            "1-009",
        ),
        (
            [
                "Some other service type",
                "Shared Lives",
            ],
            [
                "Care home service with nursing",
                "Shared Lives",
            ],
            [
                "Care home service without nursing",
                "Care home service with nursing",
            ],
            [
                "Domiciliary care service",
                "Care home service without nursing",
            ],
            [
                "Community health care services - Nurses Agency only",
                "Domiciliary care service",
            ],
            [
                "Residential substance misuse treatment and/or rehabilitation service",
                "Extra Care housing services",
            ],
            [
                "Hospice services",
                "Residential substance misuse treatment and/or rehabilitation service",
            ],
            [
                "Rehabilitation services",
                "Acute services with overnight beds",
            ],
            [
                "Some other service type",
                "Rehabilitation services",
            ],
        ),
    ]
    expected_allocate_primary_service_type_second_level_rows = (
        allocate_primary_service_type_second_level_rows
        + [
            (
                PrimaryServiceTypeSecondLevel.shared_lives,
                PrimaryServiceTypeSecondLevel.shared_lives,
                PrimaryServiceTypeSecondLevel.care_home_with_nursing,
                PrimaryServiceTypeSecondLevel.care_home_only,
                PrimaryServiceTypeSecondLevel.non_residential,
                PrimaryServiceTypeSecondLevel.non_residential,
                PrimaryServiceTypeSecondLevel.other_residential,
                PrimaryServiceTypeSecondLevel.other_residential,
                PrimaryServiceTypeSecondLevel.other_non_residential,
            )
        ]
    )


@dataclass
class PostcodeMatcherTest:
    locations_where_all_match_rows = [
        ("1-001", "1-001", "1-002", "1-002", "1-002", "1-003", "1-004"),
        (
            date(2020, 1, 1),
            date(2025, 1, 1),
            date(2020, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
        ),
        ("name 1", "name 1", "name 2", "name 2", "name 2", "name 3", "name 4"),
        (
            "1 road name",
            "1 road name",
            "2 road name",
            "2 road name",
            "2 road name",
            "3 road name",
            "4 road name",
        ),
        ("AA1 1aa", "AA1 1aa", "AA1 ZAA", "AA1 2AA", "AA1 3AA", "TF7 3QH", "AA1 4ZZ"),
    ]
    locations_with_unmatched_postcode_rows = [
        ("1-001", "1-001", "1-005"),
        (date(2020, 1, 1), date(2025, 1, 1), date(2025, 1, 1)),
        ("name 1", "name 1", "name 5"),
        ("1 road name", "1 road name", "5 road name"),
        ("AA1 1aa", "AA1 1aa", "AA2 5XX"),
    ]
    postcodes_rows = [
        (
            "AA11AA",
            "AA12AA",
            "AA13AA",
            "AA11AA",
            "AA12AA",
            "AA13AA",
            "AA14AA",
            "TF74EH",
        ),
        (
            date(2020, 1, 1),
            date(2020, 1, 1),
            date(2020, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
        ),
        (
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
            "CSSR 1",
        ),
        (
            None,
            None,
            None,
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
        ),
        (
            "CSSR 1",
            "CSSR 2",
            "CSSR 3",
            "CSSR 1",
            "CSSR 2",
            "CSSR 3",
            "CSSR 4",
            "CSSR 5",
        ),
        (
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
            "SubICB 1",
        ),
    ]

    clean_postcode_column_rows = [
        ("aA11Aa", "AA1 2AA", "aA1 3aA"),
    ]
    expected_clean_postcode_column_when_drop_is_false_rows = [
        ("aA11Aa", "AA1 2AA", "aA1 3aA"),
        ("AA11AA", "AA12AA", "AA13AA"),
    ]
    expected_clean_postcode_column_when_drop_is_true_rows = [
        ("AA11AA", "AA12AA", "AA13AA")
    ]

    join_postcode_data_locations_rows = [
        ("1-001", "1-001", "1-002", "1-002"),
        (date(2020, 1, 1), date(2025, 1, 1), date(2020, 1, 1), date(2025, 1, 1)),
        ("AA11AA", "AA11AA", "AA1ZAA", "AA12AA"),
    ]
    join_postcode_data_postcodes_rows = [
        ("AA11AA", "AA12AA", "AA11AA", "AA12AA"),
        (date(2020, 1, 1), date(2020, 1, 1), date(2025, 1, 1), date(2025, 1, 1)),
        ("CSSR 1", "CSSR 2", "CSSR 1", "CSSR 2"),
    ]
    expected_join_postcode_data_matched_rows = [
        ("1-001", "1-001", "1-002"),
        (date(2020, 1, 1), date(2025, 1, 1), date(2025, 1, 1)),
        ("AA11AA", "AA11AA", "AA12AA"),
        ("CSSR 1", "CSSR 1", "CSSR 2"),
    ]
    expected_join_postcode_data_unmatched_rows = [
        ("1-002",),
        (date(2020, 1, 1),),
        ("AA1ZAA",),
    ]

    first_successful_postcode_unmatched_rows = [
        ("1-001", "1-003", "1-004"),
        (date(2023, 1, 1), date(2025, 1, 1), date(2023, 1, 1)),
        ("AA10AA", "AA13AA", "AA12AA"),
    ]

    first_successful_postcode_matched_rows = [
        ("1-001", "1-001", "1-002", "1-004"),
        (date(2024, 1, 1), date(2025, 1, 1), date(2025, 1, 1), date(2022, 1, 1)),
        ("AA11AB", "AA11AA", "AA12AA", "AA13AA"),
        ("CSSR 2", "CSSR 1", "CSSR 1", "CSSR 1"),
    ]
    expected_get_first_successful_postcode_match_rows = [
        ("1-001", "1-003", "1-004"),
        (date(2023, 1, 1), date(2025, 1, 1), date(2023, 1, 1)),
        ("AA11AB", "AA13AA", "AA13AA"),
    ]

    amend_invalid_postcodes_rows = [
        ("1-001", "1-002", "1-003"),
        ("CH52LY", "AB12CD", None),
    ]
    expected_amend_invalid_postcodes_rows = [
        # 1. amended as per invalid postcode dictionary, 2. not in dictionary, doesn't change, 3. null values should remain as null
        ("1-001", "1-002", "1-003"),
        ("CH16HU", "AB12CD", None),
    ]

    postcode_corrections_dict = {
        "CH52LY": "CH16HU",  # Welsh postcode, replaced with nearest English postcode
        "TF73QH": "TF74EH",  # Incorrectly entered and no other postcodes exist starting 'TF7 3'
    }

    truncate_postcode_rows = [
        ("AA11AA", "AA11AB", "AB1CD", "B1CD"),
        (date(2023, 1, 1), date(2023, 1, 1), date(2023, 1, 1), date(2023, 1, 1)),
    ]
    expected_truncate_postcode_rows = [
        ("AA11AA", "AA11AB", "AB1CD", "B1CD"),
        (date(2023, 1, 1), date(2023, 1, 1), date(2023, 1, 1), date(2023, 1, 1)),
        ("AA11", "AA11", "AB1", "B1"),
    ]

    create_truncated_postcode_df_rows = [
        ("AB12CD", "AB12CE", "AB12CF", "AB12CG", "AB12CG", "AB13CD"),
        (
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
            date(2025, 1, 1),
        ),
        ("LA_1", "LA_2", "LA_2", "LA_3", "LA_4", "LA_3"),
        ("ICB_1", "ICB_2", "ICB_2", "ICB_1", "ICB_1", "ICB_3"),
        ("LA_1", "LA_2", "LA_2", "LA_1", "LA_1", "LA_3"),
        ("ICB_1", "ICB_2", "ICB_2", "ICB_1", "ICB_1", "ICB_3"),
    ]
    expected_create_truncated_postcode_df_rows = [
        (date(2025, 1, 1), "LA_2", "ICB_2", "LA_2", "ICB_2", "AB12"),
        (date(2025, 1, 1), "LA_3", "ICB_3", "LA_3", "ICB_3", "AB13"),
    ]

    raise_error_if_unmatched_rows = [
        ("1-001",),
        (date(2025, 1, 1),),
        ("name 1",),
        ("1 road name",),
        ("AB1 2CD",),
    ]


@dataclass
class ValidateCqcLocations4FullCleanTest:
    validation_rows = [
        ("1-001",),
        ("20250101",),
        (date(2025, 1, 1),),
        ("name",),
        (LocationType.social_care_identifier,),
        (date(2024, 1, 1),),
        (RegistrationStatus.registered,),
        ("1-0001",),
        (PrimaryServiceType.non_residential,),
        (PrimaryServiceTypeSecondLevel.non_residential,),
        (CareHome.care_home,),
        (Sector.independent,),
        (RelatedLocation.has_related_location,),
        (SpecGenOther.generalist,),
        (SpecGenOther.generalist,),
        (SpecGenOther.generalist,),
        (Dormancy.not_dormant),
        (10,),
        (date(2025, 3, 1),),
        (ContemporaryCSSR.barking_and_dagenham,),
        (Region.london,),
        (date(2025, 3, 1),),
        (ContemporaryCSSR.barking_and_dagenham,),
        (Region.london,),
        (RUI.urban_major,),
        (
            [
                Services.care_home_service_with_nursing,
                Services.care_home_service_without_nursing,
            ],
        ),
        (
            [
                "Accommodation for persons who require nursing or personal care",
            ],
        ),
        (["Name Surname"],),
        (
            [
                Specialisms.dementia,
                Specialisms.eating_disorders,
            ],
        ),
        ("AB12CD",),
        ("E38000006",),
        ("QMJ",),
        ("London",),
        (51.5,),
        (-0.1,),
        (50.0,),
        ("E01000001",),
        ("E02000001",),
        ("Urban major conurbation",),
        ("E01000001",),
        ("E02000001",),
        ("Barking and Dagenham",),
        ("E38000006",),
        ("QMJ",),
        ("London",),
        (51.5,),
        (-0.1,),
        (50.0,),
        ("E01000001",),
        ("E02000001",),
        ("Urban major conurbation",),
        ("E01000001",),
        ("E02000001",),
        ("Barking and Dagenham",),
        ("AB1 2CD",),
    ]


@dataclass
class ValidateCqcLocations4FullLatestSnapshotTest:
    validation_rows = [
        ("1-001",),
        (date(2025, 1, 1),),
        (RegistrationStatus.registered,),
        (date(2024, 1, 1),),
        (HasSuccessor.has_successor,),
    ]


@dataclass
class CleanWorkplaceUtilsTestCase:
    id: str
    expected_data: list[Any]


@dataclass
class NullSlvJobRolesTestCase:
    id: str
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class PurgedLfsTestCase:
    id: str
    test_data: list[Any]
    expected_workplace_data: Optional[list[Any]]
    expected_recon_data: Optional[list[Any]]


BASE_ROW = {
    AWPClean.organisation_id: "org-001",
    AWPClean.period: "2023-04",
    AWPClean.establishment_id: "1",
    AWPClean.establishment_id_from_nmds: "E001",
    AWPClean.parent_id: "100",
    AWPClean.nmds_id: "N001",
    AWPClean.establishment_created_date: date(2020, 1, 1),
    AWPClean.establishment_updated_date: date(2023, 1, 1),
    AWPClean.master_update_date: date(2023, 4, 1),
    AWPClean.last_logged_in: date(2023, 4, 1),
    AWPClean.la_permission: "1",
    AWPClean.is_bulk_uploader: "0",
    AWPClean.is_parent: "0",
    AWPClean.parent_permission: "1",
    AWPClean.registration_type: "1",
    AWPClean.provider_id: "PR-001",
    AWPClean.location_id: "LOC-001",
    AWPClean.establishment_type: "1",
    AWPClean.establishment_name: "Sunnyside Care Home",
    AWPClean.address: "1 Example Street",
    AWPClean.postcode: "M1 1AA",
    AWPClean.region_id: "5",
    AWPClean.total_staff: "20",
    AWPClean.worker_records: "18",
    AWPClean.total_starters: "2",
    AWPClean.total_leavers: "1",
    AWPClean.total_vacancies: "3",
    AWPClean.main_service_id: "10",
    AWPClean.version: "1.0",
    AWPClean.import_date: date(2023, 4, 15),
}


def make_apply_data_corrections_test_row(**overrides: Any) -> tuple:
    """Build a full row tuple (in COLUMNS_TO_IMPORT order) from the baseline,
    with specific columns overridden for a given test case."""
    row = {**BASE_ROW, **overrides}
    return tuple(row[col] for col in BASE_ROW.keys())


@dataclass
class ApplyDataCorrectionsTestCase:
    id: str
    test_data: list[Any]
    expected_data: Optional[list[Any]]


@dataclass
class MergeLegacyJobRoleColumnsTestCase:
    id: str
    mapping: dict[str, list[str]]
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class NullDuplicateEstablishmentNumericDataTestCase:
    id: str
    input_data: dict[str, Any]
    still_matching_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class FindStillMatchingDuplicateEstablishmentsTestCase:
    id: str
    input_data: dict[str, Any]
    expected_data: dict[str, Any]


@dataclass
class TestCleanAscwdsWorkplaceUtilsData:
    purge_date_test_cases = [
        CleanWorkplaceUtilsTestCase(
            id="subtracts_correct_months",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2024, 5, 1), "No", date(2024, 4, 1), date(2024, 5, 1), date(2022, 6, 1))
            ], # fmt: skip
        ),
    ]

    data_last_amended_date_test_cases = [
        CleanWorkplaceUtilsTestCase(
            id="uses_org_max_for_parent",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2020, 1, 1), "Yes", date(2024, 4, 1), date(2024, 5, 1), date(2024, 5, 1))
            ], # fmt: skip
        ),
        CleanWorkplaceUtilsTestCase(
            id="uses_own_date_for_non_parent",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2024, 3, 1), "No", date(2024, 4, 1), date(2024, 5, 1), date(2024, 3, 1))
            ], # fmt: skip
        ),
    ]

    workplace_last_active_date_test_cases = [
        CleanWorkplaceUtilsTestCase(
            id="uses_data_last_amended_date",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2024, 3, 1), "No", date(2024, 1, 1), date(2024, 5, 1), date(2024, 5, 1), date(2024, 5, 1))
            ], # fmt: skip
        ),
        CleanWorkplaceUtilsTestCase(
            id="uses_last_logged_in_date_when_more_recent",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2020, 1, 1), "No", date(2024, 4, 1), date(2020, 1, 1), date(2020, 1, 1), date(2024, 4, 1))
            ], # fmt: skip
        ),
    ]

    create_clean_main_service_id_column_test_cases = [
        CleanWorkplaceUtilsTestCase(
            id="fills_null_with_previous_value",
            expected_data=[
                ("1001", date(2024, 1, 1), "1", "1"),
                ("1001", date(2024, 2, 1), None, "1"),
                ("1001", date(2024, 3, 1), None, "1"),
            ],
        ),
        CleanWorkplaceUtilsTestCase(
            id="fills_leading_null_with_next_value",
            expected_data=[
                ("1001", date(2024, 1, 1), None, "2"),
                ("1001", date(2024, 2, 1), "2", "2"),
            ],
        ),
        CleanWorkplaceUtilsTestCase(
            id="fills_from_same_establishment_only",
            expected_data=[
                ("1001", date(2024, 1, 1), "1", "1"),
                ("1002", date(2024, 1, 1), "2", "2"),
                ("1002", date(2024, 2, 1), None, "2"),
            ],
        ),
        CleanWorkplaceUtilsTestCase(
            id="keeps_known_values_unchanged",
            expected_data=[
                ("1001", date(2024, 1, 1), "1", "1"),
                ("1001", date(2024, 2, 1), "2", "2"),
            ],
        ),
        CleanWorkplaceUtilsTestCase(
            id="keeps_null_when_never_known",
            expected_data=[
                ("1001", date(2024, 1, 1), None, None),
                ("1001", date(2024, 2, 1), None, None),
            ],
        ),
    ]

    add_master_update_date_org_test_cases = [
        CleanWorkplaceUtilsTestCase(
            id="org_max_is_maximum_within_org_and_import_date",
            expected_data=[
                ("org1", date(2024, 6, 1), date(2024, 1, 1), "No", date(2024, 1, 1), date(2024, 5, 1)),
                ("org1", date(2024, 6, 1), date(2024, 5, 1), "No", date(2024, 1, 1), date(2024, 5, 1)),
                ("org2", date(2024, 6, 1), date(2024, 3, 1), "No", date(2024, 1, 1), date(2024, 3, 1)),
            ], # fmt: skip
        ),
        CleanWorkplaceUtilsTestCase(
            id="org_max_is_scoped_per_import_date",
            expected_data=[
                ("org1", date(2024, 1, 1), date(2024, 1, 1), "No", date(2024, 1, 1), date(2024, 1, 1)),
                ("org1", date(2024, 6, 1), date(2024, 5, 1), "No", date(2024, 1, 1), date(2024, 5, 1)),
            ], # fmt: skip
        ),
        CleanWorkplaceUtilsTestCase(
            id="returns_null_when_update_date_is_null",
            expected_data=[
                ("org1", date(2024, 6, 1), None, "No", date(2024, 1, 1), None)
            ], # fmt: skip
        ),
    ]

    expected_create_purge_date_columns_rows = {
        AWPClean.organisation_id: "org1",
        AWPClean.ascwds_workplace_import_date: date(2024, 6, 1),
        AWPClean.master_update_date: date(2024, 4, 1),
        AWPClean.is_parent: "Yes",
        AWPClean.last_logged_in_date: date(2024, 5, 1),
        AWPClean.master_update_date_org: date(2024, 4, 1),
        AWPClean.purge_date: date(2022, 6, 1),
        AWPClean.data_last_amended_date: date(2024, 4, 1),
        AWPClean.workplace_last_active_date: date(2024, 5, 1),
    }

    apply_data_corrections_test_cases = [
        ApplyDataCorrectionsTestCase(
            id="empty_string_converted_to_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.location_id: ""}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.location_id: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="whitespace_only_string_converted_to_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.location_id: " "}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.location_id: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="non_empty_string_unchanged",
            test_data=[
                make_apply_data_corrections_test_row(),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="null_string_remains_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.postcode: None}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.postcode: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="parent_permission_converted_to_null_when_value_is_3",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: "3"}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="parent_permission_non_legacy_value_unchanged",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: "2"}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: "2"}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="parent_permission_empty_string_converted_to_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: ""}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="parent_permission_whitespace_only_converted_to_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: "   "}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="parent_permission_already_null_remains_null",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: None}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.parent_permission: None}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="multiple_rows_mixed_corrections",
            test_data=[
                make_apply_data_corrections_test_row(**{AWPClean.establishment_name: "", AWPClean.parent_permission: "3"}),
                make_apply_data_corrections_test_row(**{AWPClean.address: "  ", AWPClean.parent_permission: "2"}),
                make_apply_data_corrections_test_row(**{AWPClean.postcode: "", AWPClean.parent_permission: None}),
                make_apply_data_corrections_test_row(**{AWPClean.la_permission: "1", AWPClean.parent_permission: "1"}),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{AWPClean.establishment_name: None, AWPClean.parent_permission: None}),
                make_apply_data_corrections_test_row(**{AWPClean.address: None, AWPClean.parent_permission: "2"}),
                make_apply_data_corrections_test_row(**{AWPClean.postcode: None, AWPClean.parent_permission: None}),
                make_apply_data_corrections_test_row(**{AWPClean.la_permission: "1", AWPClean.parent_permission: "1"}),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="multiple_string_columns_cleaned_in_same_row",
            test_data=[
                make_apply_data_corrections_test_row(**{
                    AWPClean.establishment_name: "",
                    AWPClean.address: "   ",
                    AWPClean.postcode: "M1 1AA",
                }),
            ],
            expected_data=[
                make_apply_data_corrections_test_row(**{
                    AWPClean.establishment_name: None,
                    AWPClean.address: None,
                    AWPClean.postcode: "M1 1AA",
                }),
            ], # fmt: skip
        ),
        ApplyDataCorrectionsTestCase(
            id="empty_dataframe_are_unchanged",
            test_data=[],
            expected_data=[], # fmt: skip
        ),
    ]

    merge_legacy_job_role_columns_test_cases = [
        MergeLegacyJobRoleColumnsTestCase(
            id="merges_one_role_to_one_role",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: 2,
            },
            expected_data={
                AWPClean.job_role_01_employees: 3,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="merges_many_roles_to_one_role",
            mapping={"01": ["02", "03"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: 2,
                AWPClean.job_role_03_employees: 3,
            },
            expected_data={
                AWPClean.job_role_01_employees: 6,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="ignores_null_values_in_sum",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: None,
            },
            expected_data={
                AWPClean.job_role_01_employees: 1,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="returns_null_when_all_roles_are_null",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: None,
                AWPClean.job_role_02_employees: None,
            },
            expected_data={
                AWPClean.job_role_01_employees: None,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="ignores_roles_in_mapping_but_not_in_input_data",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
            },
            expected_data={
                AWPClean.job_role_01_employees: 1,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="creates_target_role_when_missing",
            mapping={"99": ["01", "02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: 2,
            },
            expected_data={
                "jr99emp": 3,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="merges_all_matching_suffixes",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: 2,
                AWPClean.job_role_01_starters: 3,
                AWPClean.job_role_02_starters: 4,
            },
            expected_data={
                AWPClean.job_role_01_employees: 3,
                AWPClean.job_role_01_starters: 7,
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="handles_extra_columns_in_input_data",
            mapping={"01": ["02"]},
            input_data={
                AWPClean.job_role_01_employees: 1,
                AWPClean.job_role_02_employees: 2,
                "not_a_job_role_column": "A",
            },
            expected_data={
                AWPClean.job_role_01_employees: 3,
                "not_a_job_role_column": "A",
            },
        ),
        MergeLegacyJobRoleColumnsTestCase(
            id="handles_job_roles_with_same_characters",
            mapping={"101": ["10"]},
            input_data={
                AWPClean.job_role_10_employees: 10,
            },
            expected_data={
                "jr101emp": 10,
            },
        ),
    ]

    exclude_test_accounts_filter_input_data = {
        AWPClean.organisation_id: [
            "305",  # test account
            "123",
            "1234",
            "28470",  # test account
        ],
        AWPClean.establishment_id: ["1", "2", "3", "4"],
    }
    expected_exclude_test_accounts_filter_data = {
        AWPClean.organisation_id: ["123", "1234"],
        AWPClean.establishment_id: ["2", "3"],
    }

    null_duplicate_establishment_numeric_data_test_cases = [
        NullDuplicateEstablishmentNumericDataTestCase(
            id="nulls_numeric_columns_when_row_is_flagged_as_still_matching",
            input_data={
                AWPClean.establishment_id: ["48904", "1"],  # 48904 is a known duplicate
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: [10, 10],
                AWPClean.worker_records: [8, 8],
                AWPClean.total_starters: ["1", "1"],
                AWPClean.total_leavers: ["2", "2"],
                AWPClean.total_vacancies: ["3", "3"],
            },
            still_matching_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "1"],
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: [None, 10],
                AWPClean.worker_records: [None, 8],
                AWPClean.total_starters: [None, "1"],
                AWPClean.total_leavers: [None, "2"],
                AWPClean.total_vacancies: [None, "3"],
            },
        ),
        NullDuplicateEstablishmentNumericDataTestCase(
            id="does_not_null_numeric_columns_when_establishment_id_is_not_flagged",
            input_data={
                AWPClean.establishment_id: ["1", "2"],
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: [10, 5],
                AWPClean.worker_records: [8, 4],
                AWPClean.total_starters: ["1", "0"],
                AWPClean.total_leavers: ["2", "1"],
                AWPClean.total_vacancies: ["3", "2"],
            },
            still_matching_data={
                AWPClean.establishment_id: [],
                AWPClean.import_date: [],
            },
            expected_data={
                AWPClean.establishment_id: ["1", "2"],
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: [10, 5],
                AWPClean.worker_records: [8, 4],
                AWPClean.total_starters: ["1", "0"],
                AWPClean.total_leavers: ["2", "1"],
                AWPClean.total_vacancies: ["3", "2"],
            },
        ),
        NullDuplicateEstablishmentNumericDataTestCase(
            id="does_not_null_known_duplicate_when_its_group_has_diverged",
            # 48904 has diverged. Others still duplicates.
            input_data={
                AWPClean.establishment_id: ["48904", "49966", "49967"],
                AWPClean.import_date: ["20260101"] * 3,
                AWPClean.total_staff: [10, 11, 11],
            },
            still_matching_data={
                AWPClean.establishment_id: ["49966", "49967"],
                AWPClean.import_date: ["20260101"] * 2,
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "49966", "49967"],
                AWPClean.import_date: ["20260101"] * 3,
                AWPClean.total_staff: [10, None, None],
            },
        ),
        NullDuplicateEstablishmentNumericDataTestCase(
            id="retains_non_numeric_columns_for_nulled_rows",
            input_data={
                AWPClean.establishment_id: ["48904"],  # 48904 is a known duplicate
                AWPClean.import_date: ["20260101"],
                AWPClean.establishment_name: ["Some Care Home"],
                AWPClean.total_staff: [10],
            },
            still_matching_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
                AWPClean.establishment_name: ["Some Care Home"],
                AWPClean.total_staff: [None],
            },
        ),
        NullDuplicateEstablishmentNumericDataTestCase(
            id="nulls_slv_job_role_columns_but_not_employees_for_flagged_rows",
            input_data={
                AWPClean.establishment_id: ["48904", "1"],  # 48904 is a known duplicate
                AWPClean.import_date: ["20260101", "20260101"],
                "jr01emp": [5, 5],
                "jr01strt": [1, 1],
            },
            still_matching_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "1"],
                AWPClean.import_date: ["20260101", "20260101"],
                "jr01emp": [5, 5],  # not an SLV column, left untouched
                "jr01strt": [None, 1],
            },
        ),
        NullDuplicateEstablishmentNumericDataTestCase(
            id="does_not_error_when_job_role_columns_are_not_present_in_the_frame",
            input_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
                AWPClean.total_staff: [10],
            },
            still_matching_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904"],
                AWPClean.import_date: ["20260101"],
                AWPClean.total_staff: [None],
            },
        ),
    ]

    null_duplicate_establishment_numeric_data_row_count_input_data = {
        AWPClean.establishment_id: ["48904", "1", "50640"],  # 2 known duplicates
        AWPClean.import_date: ["20260101", "20260101", "20260101"],
        AWPClean.total_staff: [10, 5, 20],
    }
    null_duplicate_establishment_numeric_data_row_count_still_matching_data = {
        AWPClean.establishment_id: ["48904", "50640"],
        AWPClean.import_date: ["20260101", "20260101"],
    }

    recheck_duplicate_establishments_test_cases = [
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="returns_group_members_when_content_is_identical_for_the_import_date",
            input_data={
                AWPClean.establishment_id: ["48904", "49966"],  # both in group A
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: ["10", "10"],
                AWPClean.worker_records: ["8", "8"],
                AWPClean.total_starters: ["1", "1"],
                AWPClean.total_leavers: ["2", "2"],
                AWPClean.total_vacancies: ["3", "3"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "49966"],
                AWPClean.import_date: ["20260101", "20260101"],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="does_not_return_group_members_when_content_diverges_for_the_import_date",
            input_data={
                AWPClean.establishment_id: ["48904", "49966"],  # both in group A
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: ["10", "99"],
                AWPClean.worker_records: ["8", "8"],
                AWPClean.total_starters: ["1", "1"],
                AWPClean.total_leavers: ["2", "2"],
                AWPClean.total_vacancies: ["3", "3"],
            },
            expected_data={
                AWPClean.establishment_id: [],
                AWPClean.import_date: [],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="returns_group_members_when_all_content_is_null_or_zero",
            input_data={
                AWPClean.establishment_id: ["48904", "49966"],  # both in group A
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: ["0", "0"],
                AWPClean.worker_records: [None, None],
                AWPClean.total_starters: ["0", "0"],
                AWPClean.total_leavers: [None, None],
                AWPClean.total_vacancies: ["0", "0"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "49966"],
                AWPClean.import_date: ["20260101", "20260101"],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="does_not_return_the_single_present_group_member_when_others_are_not_in_the_import",
            input_data={
                AWPClean.establishment_id: ["48904"],  # only member of group A present
                AWPClean.import_date: ["20260101"],
                AWPClean.total_staff: ["10"],
                AWPClean.worker_records: ["8"],
                AWPClean.total_starters: ["1"],
                AWPClean.total_leavers: ["2"],
                AWPClean.total_vacancies: ["3"],
            },
            expected_data={
                AWPClean.establishment_id: [],
                AWPClean.import_date: [],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="returns_only_the_group_members_still_sharing_content_when_one_has_diverged",
            input_data={
                # 48904, 49966, 49967 still identical; 49968 has diverged
                AWPClean.establishment_id: ["48904", "49966", "49967", "49968"],
                AWPClean.import_date: ["20260101"] * 4,
                AWPClean.total_staff: ["10", "10", "10", "99"],
                AWPClean.worker_records: ["8", "8", "8", "8"],
                AWPClean.total_starters: ["1", "1", "1", "1"],
                AWPClean.total_leavers: ["2", "2", "2", "2"],
                AWPClean.total_vacancies: ["3", "3", "3", "3"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "49966", "49967"],
                AWPClean.import_date: ["20260101", "20260101", "20260101"],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="evaluates_each_import_date_independently_for_the_same_group",
            input_data={
                AWPClean.establishment_id: ["48904", "49966", "48904", "49966"],
                AWPClean.import_date: [
                    "20260101",
                    "20260101",
                    "20260201",
                    "20260201",
                ],
                AWPClean.total_staff: ["10", "10", "10", "99"],
                AWPClean.worker_records: ["8", "8", "8", "8"],
                AWPClean.total_starters: ["1", "1", "1", "1"],
                AWPClean.total_leavers: ["2", "2", "2", "2"],
                AWPClean.total_vacancies: ["3", "3", "3", "3"],
            },
            expected_data={
                AWPClean.establishment_id: ["48904", "49966"],
                AWPClean.import_date: ["20260101", "20260101"],
            },
        ),
        FindStillMatchingDuplicateEstablishmentsTestCase(
            id="does_not_return_establishment_ids_outside_any_known_group",
            input_data={
                AWPClean.establishment_id: ["1", "2"],
                AWPClean.import_date: ["20260101", "20260101"],
                AWPClean.total_staff: ["10", "10"],
                AWPClean.worker_records: ["8", "8"],
                AWPClean.total_starters: ["1", "1"],
                AWPClean.total_leavers: ["2", "2"],
                AWPClean.total_vacancies: ["3", "3"],
            },
            expected_data={
                AWPClean.establishment_id: [],
                AWPClean.import_date: [],
            },
        ),
    ]

    recode_slv_job_roles_to_zero_test_cases = [
        NullSlvJobRolesTestCase(
            id="recodes_minus_one_to_zero_when_total_known",
            input_data={
                AWPClean.total_starters: [0, 3],
                AWPClean.total_leavers: [0, 3],
                AWPClean.total_vacancies: [0, 3],
                AWPClean.job_role_01_starters: [-1, -1],
                AWPClean.job_role_01_leavers: [-1, -1],
                AWPClean.job_role_01_vacancies: [-1, -1],
            },
            expected_data={
                AWPClean.total_starters: [0, 3],
                AWPClean.total_leavers: [0, 3],
                AWPClean.total_vacancies: [0, 3],
                AWPClean.job_role_01_starters: [0, 0],
                AWPClean.job_role_01_leavers: [0, 0],
                AWPClean.job_role_01_vacancies: [0, 0],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_minus_one_when_total_is_null_or_negative",
            input_data={
                AWPClean.total_starters: [None, -1, -2],
                AWPClean.job_role_01_starters: [-1, -1, -1],
            },
            expected_data={
                AWPClean.total_starters: [None, -1, -2],
                AWPClean.job_role_01_starters: [-1, -1, -1],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_job_role_values_other_than_minus_one_or_null",
            input_data={
                AWPClean.total_leavers: [5, 5],
                AWPClean.job_role_01_leavers: [0, 2],
            },
            expected_data={
                AWPClean.total_leavers: [5, 5],
                AWPClean.job_role_01_leavers: [0, 2],
            },
        ),
        NullSlvJobRolesTestCase(
            id="recodes_null_to_zero_when_total_is_zero_or_more",
            input_data={
                AWPClean.total_leavers: [0, 5],
                AWPClean.job_role_01_leavers: [None, None],
            },
            expected_data={
                AWPClean.total_leavers: [0, 5],
                AWPClean.job_role_01_leavers: [0, 0],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_null_when_total_is_null_or_negative",
            input_data={
                AWPClean.total_leavers: [None, -1],
                AWPClean.job_role_01_leavers: [None, None],
            },
            expected_data={
                AWPClean.total_leavers: [None, -1],
                AWPClean.job_role_01_leavers: [None, None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="only_recodes_job_roles_of_the_measure_with_known_total",
            input_data={
                AWPClean.total_starters: [2],
                AWPClean.total_leavers: [-1],
                AWPClean.job_role_01_starters: [-1],
                AWPClean.job_role_01_leavers: [-1],
            },
            expected_data={
                AWPClean.total_starters: [2],
                AWPClean.total_leavers: [-1],
                AWPClean.job_role_01_starters: [0],
                AWPClean.job_role_01_leavers: [-1],
            },
        ),
    ]

    null_slv_job_roles_when_not_known_test_cases = [
        NullSlvJobRolesTestCase(
            id="nulls_job_roles_when_total_is_negative",
            input_data={
                AWPClean.total_starters: [-1, -2],
                AWPClean.total_leavers: [-1, -2],
                AWPClean.total_vacancies: [-1, -2],
                AWPClean.job_role_01_starters: [1, 2],
                AWPClean.job_role_01_leavers: [1, 2],
                AWPClean.job_role_01_vacancies: [1, 2],
            },
            expected_data={
                AWPClean.total_starters: [-1, -2],
                AWPClean.total_leavers: [-1, -2],
                AWPClean.total_vacancies: [-1, -2],
                AWPClean.job_role_01_starters: [None, None],
                AWPClean.job_role_01_leavers: [None, None],
                AWPClean.job_role_01_vacancies: [None, None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="nulls_job_roles_when_total_is_999",
            input_data={
                AWPClean.total_starters: [999],
                AWPClean.total_leavers: [999],
                AWPClean.total_vacancies: [999],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_01_leavers: [1],
                AWPClean.job_role_01_vacancies: [1],
            },
            expected_data={
                AWPClean.total_starters: [999],
                AWPClean.total_leavers: [999],
                AWPClean.total_vacancies: [999],
                AWPClean.job_role_01_starters: [None],
                AWPClean.job_role_01_leavers: [None],
                AWPClean.job_role_01_vacancies: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_job_roles_when_total_is_zero_null_or_known",
            input_data={
                AWPClean.total_starters: [0, None, 5],
                AWPClean.total_leavers: [0, None, 5],
                AWPClean.total_vacancies: [0, None, 5],
                AWPClean.job_role_01_starters: [0, 1, 2],
                AWPClean.job_role_01_leavers: [0, 1, 2],
                AWPClean.job_role_01_vacancies: [0, 1, 2],
            },
            expected_data={
                AWPClean.total_starters: [0, None, 5],
                AWPClean.total_leavers: [0, None, 5],
                AWPClean.total_vacancies: [0, None, 5],
                AWPClean.job_role_01_starters: [0, 1, 2],
                AWPClean.job_role_01_leavers: [0, 1, 2],
                AWPClean.job_role_01_vacancies: [0, 1, 2],
            },
        ),
        NullSlvJobRolesTestCase(
            id="only_nulls_job_roles_of_the_measure_with_unknown_total",
            input_data={
                AWPClean.total_starters: [-1],
                AWPClean.total_leavers: [3],
                AWPClean.total_vacancies: [3],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_01_leavers: [2],
                AWPClean.job_role_01_vacancies: [3],
                AWPClean.job_role_01_employees: [4],
            },
            expected_data={
                AWPClean.total_starters: [-1],
                AWPClean.total_leavers: [3],
                AWPClean.total_vacancies: [3],
                AWPClean.job_role_01_starters: [None],
                AWPClean.job_role_01_leavers: [2],
                AWPClean.job_role_01_vacancies: [3],
                AWPClean.job_role_01_employees: [4],
            },
        ),
        NullSlvJobRolesTestCase(
            id="only_nulls_leavers_job_roles_when_only_total_leavers_is_999",
            input_data={
                AWPClean.total_starters: [3],
                AWPClean.total_leavers: [999],
                AWPClean.total_vacancies: [3],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_01_leavers: [2],
                AWPClean.job_role_01_vacancies: [3],
            },
            expected_data={
                AWPClean.total_starters: [3],
                AWPClean.total_leavers: [999],
                AWPClean.total_vacancies: [3],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_01_leavers: [None],
                AWPClean.job_role_01_vacancies: [3],
            },
        ),
        NullSlvJobRolesTestCase(
            id="nulls_measure_when_one_job_role_is_999_and_total_is_known",
            input_data={
                AWPClean.total_vacancies: [1004],
                AWPClean.job_role_01_vacancies: [999],
                AWPClean.job_role_02_vacancies: [5],
            },
            expected_data={
                AWPClean.total_vacancies: [1004],
                AWPClean.job_role_01_vacancies: [None],
                AWPClean.job_role_02_vacancies: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_job_roles_when_a_job_role_is_a_multiple_of_999_but_not_999",
            input_data={
                AWPClean.total_starters: [2000],
                AWPClean.job_role_01_starters: [1998],
                AWPClean.job_role_02_starters: [2],
            },
            expected_data={
                AWPClean.total_starters: [2000],
                AWPClean.job_role_01_starters: [1998],
                AWPClean.job_role_02_starters: [2],
            },
        ),
        NullSlvJobRolesTestCase(
            id="nulls_measure_when_one_job_role_is_negative",
            input_data={
                AWPClean.total_leavers: [4],
                AWPClean.job_role_01_leavers: [-1],
                AWPClean.job_role_02_leavers: [4],
            },
            expected_data={
                AWPClean.total_leavers: [4],
                AWPClean.job_role_01_leavers: [None],
                AWPClean.job_role_02_leavers: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="only_nulls_measure_with_unknown_job_role",
            input_data={
                AWPClean.total_starters: [3],
                AWPClean.total_vacancies: [1004],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_02_starters: [2],
                AWPClean.job_role_01_vacancies: [999],
                AWPClean.job_role_02_vacancies: [5],
            },
            expected_data={
                AWPClean.total_starters: [3],
                AWPClean.total_vacancies: [1004],
                AWPClean.job_role_01_starters: [1],
                AWPClean.job_role_02_starters: [2],
                AWPClean.job_role_01_vacancies: [None],
                AWPClean.job_role_02_vacancies: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="nulls_measure_when_total_is_null_and_one_job_role_is_not_known",
            input_data={
                AWPClean.total_vacancies: [None],
                AWPClean.job_role_01_vacancies: [999],
                AWPClean.job_role_02_vacancies: [5],
            },
            expected_data={
                AWPClean.total_vacancies: [None],
                AWPClean.job_role_01_vacancies: [None],
                AWPClean.job_role_02_vacancies: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_job_roles_when_total_is_null_and_job_roles_are_known",
            input_data={
                AWPClean.total_vacancies: [None],
                AWPClean.job_role_01_vacancies: [0],
                AWPClean.job_role_02_vacancies: [5],
            },
            expected_data={
                AWPClean.total_vacancies: [None],
                AWPClean.job_role_01_vacancies: [0],
                AWPClean.job_role_02_vacancies: [5],
            },
        ),
        NullSlvJobRolesTestCase(
            id="nulls_measure_when_total_is_zero_and_one_job_role_is_negative",
            input_data={
                AWPClean.total_starters: [0],
                AWPClean.job_role_01_starters: [-1],
                AWPClean.job_role_02_starters: [0],
            },
            expected_data={
                AWPClean.total_starters: [0],
                AWPClean.job_role_01_starters: [None],
                AWPClean.job_role_02_starters: [None],
            },
        ),
        NullSlvJobRolesTestCase(
            id="only_nulls_leavers_when_only_a_leavers_job_role_is_not_known",
            input_data={
                AWPClean.total_leavers: [1004],
                AWPClean.total_vacancies: [5],
                AWPClean.job_role_01_leavers: [999],
                AWPClean.job_role_02_leavers: [5],
                AWPClean.job_role_01_vacancies: [2],
                AWPClean.job_role_02_vacancies: [3],
            },
            expected_data={
                AWPClean.total_leavers: [1004],
                AWPClean.total_vacancies: [5],
                AWPClean.job_role_01_leavers: [None],
                AWPClean.job_role_02_leavers: [None],
                AWPClean.job_role_01_vacancies: [2],
                AWPClean.job_role_02_vacancies: [3],
            },
        ),
        NullSlvJobRolesTestCase(
            id="keeps_job_roles_when_all_job_roles_are_zero_null_or_known",
            input_data={
                AWPClean.total_starters: [3],
                AWPClean.job_role_01_starters: [0],
                AWPClean.job_role_02_starters: [None],
                AWPClean.job_role_03_starters: [3],
            },
            expected_data={
                AWPClean.total_starters: [3],
                AWPClean.job_role_01_starters: [0],
                AWPClean.job_role_02_starters: [None],
                AWPClean.job_role_03_starters: [3],
            },
        ),
    ]


@dataclass
class RemoveWorkersWithoutWorkplacesTestCase:
    id: str
    worker_data: list[Any]
    workplace_data: list[Any]
    expected_data: list[Any]


@dataclass
class RemapMainjridCodesTestCase:
    id: str
    input_data: list[Any]
    expected_data: list[Any]


@dataclass
class ImputeNotKnownJobRolesTestCase:
    id: str
    input_data: list[Any]
    expected_data: list[Any]


@dataclass
class CreateCleanMainJobRoleColumnTestCase:
    id: str
    input_data: list[Any]
    labels_data: list[Any]
    expected_data: list[Any]


@dataclass
class CreateCleanEmploymentStatusColumnTestCase:
    id: str
    input_data: list[Any]
    labels_data: list[Any]
    expected_data: list[Any]


@dataclass
class TestCleanAscwdsWorkerUtilsData:
    remove_workers_without_workplaces_test_cases = [
        RemoveWorkersWithoutWorkplacesTestCase(
            id="removes_workers_without_matching_workplace",
            worker_data=[
                ("1-000000001", "101", "100", "1", "20200101"),
                ("1-000000002", "102", "101", "1", "20200101"),
                ("1-000000004", "104", "103", "1", "20190101"),
                ("1-000000005", "104", "104", "2", "19000101"),  # wrong import_date for establishment 104
                ("1-000000006", "inv", "105", "3", "20200101"),  # establishment not in workplace data
            ], # fmt: skip
            workplace_data=[
                ("1-000000001", "101", "20200101"),
                ("1-000000002", "102", "20200101"),
                ("1-000000004", "104", "20190101"),
            ], # fmt: skip
            expected_data=[
                ("1-000000001", "101", "100", "1", "20200101"),
                ("1-000000002", "102", "101", "1", "20200101"),
                ("1-000000004", "104", "103", "1", "20190101"),
            ], # fmt: skip
        ),
        RemoveWorkersWithoutWorkplacesTestCase(
            id="keeps_workers_with_matching_workplace",
            worker_data=[
                ("1-000000001", "101", "100", "1", "20200101"),
                ("1-000000002", "102", "101", "1", "20200101"),
            ], # fmt: skip
            workplace_data=[
                ("1-000000001", "101", "20200101"),
                ("1-000000002", "102", "20200101"),
            ], # fmt: skip
            expected_data=[
                ("1-000000001", "101", "100", "1", "20200101"),
                ("1-000000002", "102", "101", "1", "20200101"),
            ], # fmt: skip
        ),
    ]

    remap_mainjrid_codes_test_cases = [
        RemapMainjridCodesTestCase(
            id="maps_legacy_codes_to_current_codes",
            input_data=[
                ("1000", "41"),
                ("1001", "22"),
            ],
            expected_data=[
                ("1000", "40"),
                ("1001", "27"),
            ],
        ),
        RemapMainjridCodesTestCase(
            id="does_not_change_unmapped_codes",
            input_data=[
                ("1002", "25"),
                ("1003", "40"),
            ],
            expected_data=[
                ("1002", "25"),
                ("1003", "40"),
            ],
        ),
    ]

    impute_not_known_job_roles_test_cases = [
        ImputeNotKnownJobRolesTestCase(
            id="fills_with_next_known_value_when_before_first_known_value",
            input_data=[
                ("1001", date(2024, 1, 1), "-1"),
                ("1001", date(2024, 3, 1), "8"),
                ("1002", date(2024, 1, 1), "-1"),
                ("1002", date(2024, 6, 1), "7"),
            ],
            expected_data=[
                ("1001", date(2024, 1, 1), "8"),
                ("1001", date(2024, 3, 1), "8"),
                ("1002", date(2024, 1, 1), "7"),
                ("1002", date(2024, 6, 1), "7"),
            ],
        ),
        ImputeNotKnownJobRolesTestCase(
            id="fills_with_previous_known_value_when_after_known_value",
            input_data=[
                ("1001", date(2024, 3, 1), "8"),
                ("1001", date(2024, 4, 1), "-1"),
                ("1002", date(2024, 3, 1), "7"),
                ("1002", date(2024, 8, 1), "-1"),
            ],
            expected_data=[
                ("1001", date(2024, 3, 1), "8"),
                ("1001", date(2024, 4, 1), "8"),
                ("1002", date(2024, 3, 1), "7"),
                ("1002", date(2024, 8, 1), "7"),
            ],
        ),
        ImputeNotKnownJobRolesTestCase(
            id="fills_with_previous_known_value_when_between_known_values",
            input_data=[
                ("1001", date(2024, 3, 1), "8"),
                ("1001", date(2024, 4, 1), "-1"),
                ("1001", date(2024, 5, 1), "-1"),
                ("1001", date(2024, 6, 1), "7"),
            ],
            expected_data=[
                ("1001", date(2024, 3, 1), "8"),
                ("1001", date(2024, 4, 1), "8"),
                ("1001", date(2024, 5, 1), "8"),
                ("1001", date(2024, 6, 1), "7"),
            ],
        ),
        ImputeNotKnownJobRolesTestCase(
            id="keeps_not_known_when_job_role_never_known",
            input_data=[
                ("1001", date(2024, 1, 1), "-1"),
            ],
            expected_data=[
                ("1001", date(2024, 1, 1), "-1"),
            ],
        ),
    ]

    create_clean_main_job_role_column_case = CreateCleanMainJobRoleColumnTestCase(
        id="remaps_imputes_filters_and_labels_job_roles",
        input_data=[
            ("101", date(2024, 1, 1), "-1"),
            ("101", date(2025, 1, 1), "1"),
            ("102", date(2025, 1, 1), "-1"),  # never known - filtered out
            ("103", date(2024, 1, 1), "3"),
            ("103", date(2025, 1, 1), "4"),
            ("141", date(2025, 1, 1), "41"),  # legacy code, remapped to "40"
        ],
        labels_data=[
            (AWKClean.main_job_role_clean, "1", MainJobRoleLabels.senior_management),
            (AWKClean.main_job_role_clean, "3", MainJobRoleLabels.first_line_manager),
            (AWKClean.main_job_role_clean, "4", MainJobRoleLabels.registered_manager),
            (AWKClean.main_job_role_clean, "40", MainJobRoleLabels.care_coordinator),
        ],
        expected_data=[
            ("101", date(2024, 1, 1), "-1", "1", MainJobRoleLabels.senior_management),
            ("101", date(2025, 1, 1), "1", "1", MainJobRoleLabels.senior_management),
            ("103", date(2024, 1, 1), "3", "3", MainJobRoleLabels.first_line_manager),
            ("103", date(2025, 1, 1), "4", "4", MainJobRoleLabels.registered_manager),
            ("141", date(2025, 1, 1), "41", "40", MainJobRoleLabels.care_coordinator),
        ],
    )

    create_clean_employment_status_column_case = (
        CreateCleanEmploymentStatusColumnTestCase(
            id="labels_known_codes",
            input_data=[
                ("101", "190"),
                ("102", "191"),
                ("103", "192"),
                ("104", "193"),
                ("106", "196"),
            ],
            labels_data=[
                (
                    AWKClean.employment_status_clean,
                    "190",
                    EmploymentStatusLabels.permanent,
                ),
                (
                    AWKClean.employment_status_clean,
                    "191",
                    EmploymentStatusLabels.temporary,
                ),
                (
                    AWKClean.employment_status_clean,
                    "192",
                    EmploymentStatusLabels.bank_or_pool,
                ),
                (
                    AWKClean.employment_status_clean,
                    "193",
                    EmploymentStatusLabels.agency,
                ),
                (AWKClean.employment_status_clean, "196", EmploymentStatusLabels.other),
            ],
            expected_data=[
                ("101", "190", "190", EmploymentStatusLabels.permanent),
                ("102", "191", "191", EmploymentStatusLabels.temporary),
                ("103", "192", "192", EmploymentStatusLabels.bank_or_pool),
                ("104", "193", "193", EmploymentStatusLabels.agency),
                ("106", "196", "196", EmploymentStatusLabels.other),
            ],
        )
    )


@dataclass
class IngestOnsDataTest:
    expected_reads_source_csv_with_no_type_inference = {
        ONS.postcode: ["SW1A 1AA", "SW1A 1AA", "CT1 2AB"],
        ONS.cssr: ["Westminster", "Westminster", "Kent"],
        ONS.region: ["London", "London", "South East"],
        ONS.sub_icb: ["North West London Sub ICB", "North West London Sub ICB", "Kent and Medway Sub ICB"],
        ONS.icb: ["NHS North West London ICB", "NHS North West London ICB", "NHS Kent and Medway ICB"],
        ONS.icb_region: ["London", "London", "South East"],
        ONS.lower_super_output_area_2021: ["E01000001", "E01000001", "E01008678"],
        ONS.middle_super_output_area_2021: ["E02000001", "E02000001", "E02001938"],
        ONS.rural_urban_indicator_2011: ["3", "3", "1"],
        ONS.month: ["05", "05", "09"],  # leading zeros preserved: no type inference
        ONS.import_date: ["20260101", "20260115", "20260101"],
    }  # fmt: skip


@dataclass
class CleanOnsDataTest:
    # Non-distinguishing geography columns share a placeholder value.
    prepare_ons_data_rows = {
        ONSClean.postcode: ["AB10AA", "AB10AB", "AB10AA", "AB10AB", "AB10AC"],
        ONSClean.contemporary_ons_import_date: [date(2022, 1, 1)] * 2 + [date(2023, 1, 1)] * 3,
        ONSClean.cssr: ["value"] * 5,
        ONSClean.region: ["value"] * 5,
        ONSClean.sub_icb: ["value"] * 5,
        ONSClean.icb: ["value"] * 5,
        ONSClean.icb_region: ["value"] * 5,
        ONSClean.latitude: ["value"] * 5,
        ONSClean.longitude: ["value"] * 5,
        ONSClean.imd_score: ["value"] * 5,
        ONSClean.lower_super_output_area_2011: ["value"] * 5,
        ONSClean.middle_super_output_area_2011: ["value"] * 5,
        ONSClean.rural_urban_indicator_2011: ["value"] * 5,
        ONSClean.rural_urban_indicator_2021: [None, None, "6", "6", "6"],
        ONSClean.lower_super_output_area_2021: ["value"] * 5,
        ONSClean.middle_super_output_area_2021: ["value"] * 5,
        ONSClean.parliamentary_constituency: ["value"] * 5,
    }  # fmt: skip

    expected_prepare_contemporary_ons_data = {
        ONSClean.postcode: ["AB10AA", "AB10AB", "AB10AA", "AB10AB", "AB10AC"],
        ONSClean.contemporary_ons_import_date: [date(2022, 1, 1)] * 2 + [date(2023, 1, 1)] * 3,
        ONSClean.contemporary_cssr: ["value"] * 5,
        ONSClean.contemporary_region: ["value"] * 5,
        ONSClean.contemporary_sub_icb: ["value"] * 5,
        ONSClean.contemporary_icb: ["value"] * 5,
        ONSClean.contemporary_icb_region: ["value"] * 5,
        ONSClean.contemporary_latitude: ["value"] * 5,
        ONSClean.contemporary_longitude: ["value"] * 5,
        ONSClean.contemporary_imd_score: ["value"] * 5,
        ONSClean.contemporary_lsoa11: ["value"] * 5,
        ONSClean.contemporary_msoa11: ["value"] * 5,
        ONSClean.contemporary_rural_urban_ind_11: ["value"] * 5,
        ONSClean.contemporary_lsoa21: ["value"] * 5,
        ONSClean.contemporary_msoa21: ["value"] * 5,
        ONSClean.contemporary_constituency: ["value"] * 5,
    }  # fmt: skip

    expected_prepare_current_ons_data = {
        ONSClean.postcode: ["AB10AA", "AB10AB", "AB10AC"],
        ONSClean.current_ons_import_date: [date(2023, 1, 1)] * 3,
        ONSClean.current_cssr: ["value"] * 3,
        ONSClean.current_region: ["value"] * 3,
        ONSClean.current_sub_icb: ["value"] * 3,
        ONSClean.current_icb: ["value"] * 3,
        ONSClean.current_icb_region: ["value"] * 3,
        ONSClean.current_latitude: ["value"] * 3,
        ONSClean.current_longitude: ["value"] * 3,
        ONSClean.current_imd_score: ["value"] * 3,
        ONSClean.current_lsoa11: ["value"] * 3,
        ONSClean.current_msoa11: ["value"] * 3,
        ONSClean.current_rural_urban_ind_11: ["value"] * 3,
        ONSClean.current_rural_urban_ind_21: ["6"] * 3,
        ONSClean.current_lsoa21: ["value"] * 3,
        ONSClean.current_msoa21: ["value"] * 3,
        ONSClean.current_constituency: ["value"] * 3,
    }  # fmt: skip
