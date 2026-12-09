from dataclasses import dataclass

from utils.column_names.cleaned_data_files.cqc_location_cleaned import (
    CqcLocationCleanedColumns as CQCLCLean,
)
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings


@dataclass
class Validation:
    check: str = "check"
    check_level: str = "check_level"
    check_status: str = "check_status"
    constraint: str = "constraint"
    constraint_status: str = "constraint_status"
    constraint_message: str = "constraint_message"
    location_id_length: str = CQCLCLean.location_id + "_length"
    provider_id_length: str = CQCLCLean.provider_id + "_length"
    location_id_hash_length: str = CQCRatings.location_id_hash + "_length"
    latest_rating_flag_count: str = "latest_rating_flag_count"
    total_job_role_records: str = "total_job_role_records"
