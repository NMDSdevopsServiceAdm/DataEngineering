SUPPRESSED_LABEL: str = "[s]"
NOT_PUBLISHED_LABEL: str = "[x]"

TABLE_TITLES: dict[str, str] = {
    "T0": "Estimated number of filled posts by period, region, main service and job group and role",
    "T1": "Percentage change of estimated filled posts by period, region, main service and job group and role",
    "T2": "Count of CQC locations by period, region and main service",
    "T3": "Percentage change of CQC-regulated locations by period, region and main service",
}
T0_TITLE: str = f"Table 0. {TABLE_TITLES['T0']}"
T1_TITLE: str = f"Table 1. {TABLE_TITLES['T1']}"
T2_TITLE: str = f"Table 2. {TABLE_TITLES['T2']}"
T3_TITLE: str = f"Table 3. {TABLE_TITLES['T3']}"
