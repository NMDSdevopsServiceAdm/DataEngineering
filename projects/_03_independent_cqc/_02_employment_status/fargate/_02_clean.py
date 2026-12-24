import projects._03_independent_cqc._02_employment_status.fargate.utils.clean_utils as cUtils
from polars_utils import utils


def main(
    merged_data_source: str,
    cleaned_data_destination: str,
) -> None:
    """
    Cleans the merged employment status data.

    Nulls counts, recording why in ascwds_emp_stat_filtering_rule, for: stale
    workplaces; workplace-months with too few records for their estimated filled
    posts; orgs with too few permanent/temporary or too many "other" staff;
    workplaces with unstable employee share; and workplace-months with a low
    employee share relative to their workplace's median. Then adds percentage
    shares.

    Args:
        merged_data_source (str): path to the merged data
        cleaned_data_destination (str): destination for cleaned output
    """
    lf = utils.scan_parquet(merged_data_source)

    lf = cUtils.deduplicate_employment_status_counts(lf)
    lf = cUtils.create_clean_count_columns(lf)
    lf = cUtils.null_counts_for_low_coverage(lf)
    lf = cUtils.null_counts_for_low_org_ratio(lf)
    lf = cUtils.null_counts_for_high_org_other_share(lf)
    workplace_month_lf = cUtils.calculate_workplace_month_employee_share(lf)
    lf = cUtils.null_counts_for_workplaces_with_unstable_employee_share(
        lf, workplace_month_lf
    )
    lf = cUtils.null_counts_for_low_employee_share_months(lf, workplace_month_lf)
    lf = cUtils.create_employment_status_pct_columns(lf)

    utils.sink_to_parquet(
        lazy_df=lf,
        output_path=cleaned_data_destination,
    )


if __name__ == "__main__":
    args = utils.get_args(
        (
            "--merged_data_source",
            "Source s3 directory for merged data",
        ),
        (
            "--cleaned_data_destination",
            "Destination s3 directory for cleaned data",
        ),
    )
    main(
        merged_data_source=args.merged_data_source,
        cleaned_data_destination=args.cleaned_data_destination,
    )
