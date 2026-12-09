import hashlib

import polars as pl

from polars_utils import utils as polars_utils
from utils.column_names.cqc_ratings_columns import CQCRatingsColumns as CQCRatings
from utils.column_names.raw_data_files.ascwds_workplace_columns import (
    AscwdsWorkplaceColumns as AWP,
)
from utils.column_names.raw_data_files.ascwds_workplace_columns import (
    PartitionKeys as Keys,
)
from utils.column_names.raw_data_files.cqc_location_api_columns import (
    NewCqcLocationApiColumns as CQCL,
)
from utils.column_values.categorical_column_values import (
    CQCCurrentOrHistoricValues,
    CQCRatingsDatasetValues,
    CQCRatingsValues,
)

# .explode() behaivour to drop empty and null lists.
DROP_EMPTY_AND_NULL = {"empty_as_null": False, "keep_nulls": False}

KEY_QUESTION_ALIASES = {
    CQCL.safe: CQCRatings.safe_rating,
    CQCL.well_led: CQCRatings.well_led_rating,
    CQCL.caring: CQCRatings.caring_rating,
    CQCL.responsive: CQCRatings.responsive_rating,
    CQCL.effective: CQCRatings.effective_rating,
}

# Row position after exploding, so the first entry per key question wins deterministically.
EXPLODE_ORDER = "explode_order_index"

ASSESSMENT_KEY_QUESTIONS = [
    CQCL.safe,
    CQCL.effective,
    CQCL.caring,
    CQCL.responsive,
    CQCL.well_led,
]

ASSESSMENT_GRAIN_COLUMNS = [
    CQCL.location_id,
    CQCL.registration_status,
    CQCL.assessment_plan_published_datetime,
    CQCL.assessment_plan_id,
    CQCL.title,
    CQCL.assessment_date,
    CQCL.assessment_plan_status,
    CQCL.dataset,
    CQCL.name,
    CQCL.status,
    CQCL.rating,
    CQCL.source_path,
]

OVERALL_SOURCE_PATH = "assessment.ratings.overall"
ASG_SOURCE_PATH = "assessment.ratings.asg_ratings"

# Normalised (lowercase, single-spaced) label -> canonical label.
KNOWN_RATINGS = {
    rating.lower(): rating
    for rating in (
        CQCRatingsValues.outstanding,
        CQCRatingsValues.good,
        CQCRatingsValues.requires_improvement,
        CQCRatingsValues.inadequate,
    )
}

RATING_COLUMNS = [
    CQCRatings.overall_rating,
    CQCRatings.safe_rating,
    CQCRatings.well_led_rating,
    CQCRatings.caring_rating,
    CQCRatings.responsive_rating,
    CQCRatings.effective_rating,
]


def keep_latest_per_key(lf: pl.LazyFrame, key_col: str, order_col: str) -> pl.LazyFrame:
    """
    Retains only the latest row for each unique key, based on a specified ordering column.

    Finds the highest `order_col` value per key from those two columns alone, then
    semi-joins back to the full frame. This avoids sorting every row (including wide
    nested columns) just to discard all but one per key. A final `unique` on the key
    guarantees one row per key if the highest `order_col` value is tied.

    Args:
        lf (pl.LazyFrame): The input LazyFrame.
        key_col (str): The column name to partition by (e.g. 'location_id').
        order_col (str): The column name used to determine the latest row (e.g.
            'import_date').

    Returns:
        pl.LazyFrame: A LazyFrame containing only the latest row per key.
    """
    latest_lf = lf.group_by(key_col).agg(pl.col(order_col).max())
    return lf.join(latest_lf, on=[key_col, order_col], how="semi").unique(
        subset=[key_col]
    )


def filter_to_first_import_of_most_recent_month(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Filters a LazyFrame down to the earliest import date within the most recent year/month.

    Args:
        lf (pl.LazyFrame): Input LazyFrame with year, month and day partition columns.

    Returns:
        pl.LazyFrame: LazyFrame filtered to the first day imported in the latest month.
    """
    lf = polars_utils.filter_to_maximum_value_in_column(lf, Keys.year)
    lf = polars_utils.filter_to_maximum_value_in_column(lf, Keys.month)
    return lf.filter(pl.col(Keys.day) == pl.col(Keys.day).min())


def raise_on_duplicate_key_question_names(key_question_ratings: pl.Expr) -> pl.Expr:
    """
    Passes through a `keyQuestionRatings` list, raising a ValueError if any list
    repeats a name.

    Selecting by name keeps only the first match, so a repeated name would silently
    drop a rating. The check is part of the lazy plan, so the error is raised when the
    pipeline is collected rather than forcing an earlier collect.

    Args:
        key_question_ratings (pl.Expr): Expression for a `keyQuestionRatings` list of
            name/rating structs.

    Returns:
        pl.Expr: The unchanged `key_question_ratings` expression.
    """

    def _check(series: pl.Series) -> pl.Series:
        names = series.list.eval(pl.element().struct.field(CQCL.name))
        if (names.list.n_unique() != names.list.len()).any():
            raise ValueError("Duplicate key question names found in a ratings list.")
        return series

    return key_question_ratings.map_batches(_check, is_elementwise=True)


def get_key_question_rating_exprs(key_question_ratings: pl.Expr) -> list[pl.Expr]:
    """
    Builds one rating expression per key question, selected by name.

    Selecting by name means the result doesn't depend on list order. A key question
    missing from the list gives null. Raises a ValueError if any list repeats a name.

    Args:
        key_question_ratings (pl.Expr): Expression for a `keyQuestionRatings` list of
            name/rating structs.

    Returns:
        list[pl.Expr]: Rating expressions aliased to the key question rating columns.
    """
    key_question_ratings = raise_on_duplicate_key_question_names(key_question_ratings)

    return [
        key_question_ratings.list.eval(
            pl.element().filter(pl.element().struct.field(CQCL.name) == name)
        )
        .list.first()
        .struct.field(CQCL.rating)
        .alias(alias)
        for name, alias in KEY_QUESTION_ALIASES.items()
    ]


def prepare_current_ratings(cqc_location_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Flattens the current ratings struct into one row per location.

    Args:
        cqc_location_lf (pl.LazyFrame): Raw CQC location data.

    Returns:
        pl.LazyFrame: Flattened current ratings with `date` as a Date, flagged as
            current and Pre SAF.
    """
    overall = pl.col(CQCL.current_ratings).struct.field(CQCL.overall)

    return cqc_location_lf.select(
        CQCL.location_id,
        CQCL.registration_status,
        overall.struct.field(CQCL.report_date).str.to_date().alias(CQCRatings.date),
        overall.struct.field(CQCL.rating).alias(CQCRatings.overall_rating),
        *get_key_question_rating_exprs(overall.struct.field(CQCL.key_question_ratings)),
        pl.lit(CQCCurrentOrHistoricValues.current).alias(
            CQCRatings.current_or_historic
        ),
        pl.lit(CQCRatingsDatasetValues.pre_saf).alias(CQCL.dataset),
    )


def prepare_historic_ratings(cqc_location_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Flattens the historic ratings list into one row per location historic rating entry.

    Explodes `historicRatings`. Every entry stays its own row, so entries sharing a
    location and report date are kept rather than collapsed. This avoids a pivot, so
    the whole function stays lazy.

    Args:
        cqc_location_lf (pl.LazyFrame): Raw CQC location data.

    Returns:
        pl.LazyFrame: Flattened historic ratings with `date` as a Date, flagged as
            historic and Pre SAF.
    """
    key_question_ratings = (
        pl.col(CQCL.historic_ratings)
        .struct.field(CQCL.overall)
        .struct.field(CQCL.key_question_ratings)
    )

    return (
        cqc_location_lf.select(
            CQCL.location_id,
            CQCL.registration_status,
            CQCL.historic_ratings,
        )
        .explode(CQCL.historic_ratings, **DROP_EMPTY_AND_NULL)
        .select(
            CQCL.location_id,
            CQCL.registration_status,
            pl.col(CQCL.historic_ratings)
            .struct.field(CQCL.report_date)
            .str.to_date()
            .alias(CQCRatings.date),
            pl.col(CQCL.historic_ratings)
            .struct.field(CQCL.overall)
            .struct.field(CQCL.rating)
            .alias(CQCRatings.overall_rating),
            *get_key_question_rating_exprs(key_question_ratings),
            pl.lit(CQCCurrentOrHistoricValues.historic).alias(
                CQCRatings.current_or_historic
            ),
            pl.lit(CQCRatingsDatasetValues.pre_saf).alias(CQCL.dataset),
        )
    )


def extract_assessment_base(cqc_location_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Explodes `assessment` to one row per location per assessment plan.

    Args:
        cqc_location_lf (pl.LazyFrame): Raw CQC location data.

    Returns:
        pl.LazyFrame: Assessment plans with the nested ratings struct left unflattened.
    """
    return (
        cqc_location_lf.select(
            CQCL.location_id,
            CQCL.registration_status,
            CQCL.assessment,
        )
        .explode(CQCL.assessment, **DROP_EMPTY_AND_NULL)
        .select(
            CQCL.location_id,
            CQCL.registration_status,
            pl.col(CQCL.assessment).struct.field(
                CQCL.assessment_plan_published_datetime
            ),
            pl.col(CQCL.assessment)
            .struct.field(CQCL.ratings)
            .alias(CQCL.assessments_ratings),
        )
    )


def extract_key_question_ratings(
    assessment_lf: pl.LazyFrame, ratings_field: str, source_path: str
) -> pl.LazyFrame:
    """
    Flattens one assessment ratings list to one row per key question.

    Serves both the `overall` and `asgRatings` lists. Fields present in only one list
    (e.g. `assessment_plan_id`) are null-filled when the two are concatenated.

    Args:
        assessment_lf (pl.LazyFrame): Output of `extract_assessment_base`.
        ratings_field (str): List within the ratings struct to flatten
            (`CQCL.overall` or `CQCL.asg_ratings`).
        source_path (str): Value for the `source_path` column.

    Returns:
        pl.LazyFrame: One row per assessment plan and key question, with an
            `EXPLODE_ORDER` column holding raw array order.
    """
    return (
        assessment_lf.select(
            CQCL.location_id,
            CQCL.registration_status,
            CQCL.assessment_plan_published_datetime,
            pl.col(CQCL.assessments_ratings).struct.field(ratings_field),
        )
        .explode(ratings_field, **DROP_EMPTY_AND_NULL)
        .unnest(ratings_field)
        .explode(CQCL.key_question_ratings, **DROP_EMPTY_AND_NULL)
        .with_columns(
            pl.col(CQCL.key_question_ratings)
            .struct.field(CQCL.name)
            .alias(CQCL.key_question_name),
            pl.col(CQCL.key_question_ratings)
            .struct.field(CQCL.rating)
            .alias(CQCL.key_question_rating),
            pl.lit(CQCRatingsDatasetValues.saf).alias(CQCL.dataset),
            pl.lit(source_path).alias(CQCL.source_path),
        )
        .drop(CQCL.key_question_ratings)
        .with_row_index(EXPLODE_ORDER)
    )


def prepare_assessment_ratings(cqc_location_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Flattens ASG assessment ratings to one row per assessment plan.

    The feed doesn't guarantee one entry per key question, so the first in raw array
    order (`EXPLODE_ORDER`) is kept. Ratings are aggregated per key question column,
    not pivoted, so the plan stays lazy. Only the five key questions are kept. Column
    names and types match the current and historic ratings.

    Collects one count to check `overall` ratings are unpopulated, raising a
    ValueError if not. `overall` rows are therefore not included in the output.

    Args:
        cqc_location_lf (pl.LazyFrame): Raw CQC location data.

    Returns:
        pl.LazyFrame: One row per assessment plan, with `date` as a Date and a column
            per key question rating.
    """
    assessment_lf = extract_assessment_base(cqc_location_lf)
    overall_lf = extract_key_question_ratings(
        assessment_lf, CQCL.overall, OVERALL_SOURCE_PATH
    )
    raise_error_when_assessment_lf_contains_overall_data(overall_lf)
    asg_lf = extract_key_question_ratings(
        assessment_lf, CQCL.asg_ratings, ASG_SOURCE_PATH
    )

    is_key_question = {
        name: pl.col(CQCL.key_question_name) == name
        for name in ASSESSMENT_KEY_QUESTIONS
    }

    return (
        asg_lf.group_by(ASSESSMENT_GRAIN_COLUMNS)
        .agg(
            pl.col(CQCL.key_question_rating)
            .filter(is_key_question[name])
            .sort_by(pl.col(EXPLODE_ORDER).filter(is_key_question[name]))
            .first()
            .alias(name)
            for name in ASSESSMENT_KEY_QUESTIONS
        )
        .with_columns(
            pl.col(CQCL.assessment_plan_published_datetime)
            .str.to_datetime("%Y-%m-%d %H:%M:%S")
            .dt.date()
            .alias(CQCRatings.date)
        )
        .drop(CQCL.assessment_plan_published_datetime)
        .rename(
            {
                CQCL.status: CQCRatings.current_or_historic,
                CQCL.rating: CQCRatings.overall_rating,
                **KEY_QUESTION_ALIASES,
            }
        )
    )


def raise_error_when_assessment_lf_contains_overall_data(
    assessment_ratings_lf: pl.LazyFrame,
) -> None:
    """
    Raises an error if any assessment overall rating is populated.

    CQC publish an `overall` object within `assessment`, but it isn't populated for
    social care locations (checked 15/09/2025). Social care overall ratings come from
    the service-level `asgRatings` object instead. If `overall` is populated, the
    flattening of assessments needs refactoring.

    Collects one count: memory stays small, but it is an extra full pass over the
    assessments.

    Args:
        assessment_ratings_lf (pl.LazyFrame): Overall ratings from
            `extract_key_question_ratings`.

    Raises:
        ValueError: If any `overall` row has a rating.
    """
    populated_overall_count = (
        assessment_ratings_lf.filter(pl.col(CQCL.rating).is_not_null())
        .select(pl.len())
        .collect()
        .item()
    )

    if populated_overall_count > 0:
        raise ValueError(
            f"The overall object within the assessments column contains {populated_overall_count} values for social care locations."
        )


def normalise_rating_label(label: pl.Expr) -> pl.Expr:
    """
    Trims, collapses repeated spaces and lowercases a rating label.

    Args:
        label (pl.Expr): String rating label expression.

    Returns:
        pl.Expr: The normalised label, for matching against `KNOWN_RATINGS`.
    """
    return label.str.strip_chars().str.replace_all(r"\s+", " ").str.to_lowercase()


def recode_unknown_codes_to_null(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Standardises known ratings and sets listed unknown labels to null.

    Known ratings match ignoring case and extra spaces and are output in canonical
    form. Unlisted labels are kept, for `raise_on_unknown_ratings` to catch. Only the
    overall and key question rating columns change.

    Args:
        lf (pl.LazyFrame): CQC ratings with the overall and key question rating
            columns.

    Returns:
        pl.LazyFrame: The input with ratings standardised and unknown labels null.
    """
    unknown_labels = [
        "inspected but not rated",
        "no published rating",
        "insufficient evidence to rate",
        "evidence requirements partially / not yet scored",
        "no approved rating",
        "regulations met",
        "not all regulations met",
        "",
    ]

    rating = pl.col(RATING_COLUMNS)
    normalised_rating = normalise_rating_label(rating)

    return lf.with_columns(
        pl.when(~normalised_rating.is_in(unknown_labels)).then(
            normalised_rating.replace_strict(
                KNOWN_RATINGS, default=rating, return_dtype=pl.String
            )
        )
    )


def raise_on_unknown_ratings(lf: pl.LazyFrame) -> None:
    """
    Raises if any rating column holds a non-null value outside the known ratings.

    Only the distinct offending values are collected, a tiny result.

    Args:
        lf (pl.LazyFrame): CQC ratings with the overall and key question rating
            columns.

    Raises:
        ValueError: If a rating column holds a value not in `KNOWN_RATINGS`.
    """
    unknown_ratings = (
        lf.select(RATING_COLUMNS)
        .unpivot(value_name=CQCL.rating)
        .filter(
            pl.col(CQCL.rating).is_not_null()
            & ~pl.col(CQCL.rating).is_in(list(KNOWN_RATINGS.values()))
        )
        .select(pl.col(CQCL.rating).unique().sort())
        .collect()
        .get_column(CQCL.rating)
        .to_list()
    )

    if unknown_ratings:
        raise ValueError(f"Rating columns contain unknown labels: {unknown_ratings}")


def remove_blank_and_duplicate_rows(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Removes rows with no ratings, then removes duplicate rows.

    A row has no ratings when the overall and all key question rating columns are
    null. Duplicates are matched on every column, which is cheap at this dataset's
    size.

    Args:
        lf (pl.LazyFrame): CQC ratings with the overall and key question rating
            columns.

    Returns:
        pl.LazyFrame: The input without blank or duplicate rows, in no set order.
    """
    return lf.filter(pl.any_horizontal(pl.col(RATING_COLUMNS).is_not_null())).unique()


def add_latest_rating_flag_column(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Flags the latest rating per location as 1, otherwise 0.

    Latest is the newest `rating_date`, then `assessment_date`, nulls last. Ties on
    both go to "Current" over "Historic". Rows still tied are ordered by the remaining
    columns so exactly one row per location is flagged whatever the input order; this
    isn't a business rule. Sorting on every remaining column is cheap at this
    dataset's size (about 100k rows).

    Sorts by location and newest first, so the output row order is not the input
    order. The sort and `.over()` aren't covered by the streaming engine.

    Args:
        lf (pl.LazyFrame): CQC ratings with `location_id`, `rating_date`,
            `assessment_date` and `current_or_historic` columns. `assessment_date` is
            compared as a string, so it must be ISO format.

    Returns:
        pl.LazyFrame: The input with a `latest_rating_flag` Int32 column.
    """
    tie_break_columns = [
        column
        for column in lf.collect_schema().names()
        if column
        not in (
            CQCL.location_id,
            CQCRatings.date,
            CQCL.assessment_date,
            CQCRatings.current_or_historic,
        )
    ]

    return lf.sort(
        [
            CQCL.location_id,
            CQCRatings.date,
            CQCL.assessment_date,
            pl.col(CQCRatings.current_or_historic)
            == CQCCurrentOrHistoricValues.current,
            *tie_break_columns,
        ],
        descending=[False, True, True, True, *[False] * len(tie_break_columns)],
        nulls_last=True,
    ).with_columns(
        (pl.int_range(pl.len()).over(CQCL.location_id) == 0)
        .cast(pl.Int32)
        .alias(CQCRatings.latest_rating_flag)
    )


def add_numerical_ratings(lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds a numerical value for each rating column and a total of the key questions.

    Ratings match ignoring case and extra spaces: Outstanding 4, Good 3, Requires
    improvement 2, Inadequate 1. Null or unrecognised ratings are 0. The total sums
    the five key question values, excluding overall.

    Args:
        lf (pl.LazyFrame): CQC ratings with the overall and key question rating
            columns, all String.

    Returns:
        pl.LazyFrame: The input with a value column per rating column and
            `total_rating_value`, all Int32.
    """
    canonical_values = {
        CQCRatingsValues.outstanding: 4,
        CQCRatingsValues.good: 3,
        CQCRatingsValues.requires_improvement: 2,
        CQCRatingsValues.inadequate: 1,
    }
    rating_values = {
        normalised: canonical_values[canonical]
        for normalised, canonical in KNOWN_RATINGS.items()
    }
    # Same order as RATING_COLUMNS, overall first.
    value_columns = [
        CQCRatings.overall_rating_value,
        CQCRatings.safe_rating_value,
        CQCRatings.well_led_rating_value,
        CQCRatings.caring_rating_value,
        CQCRatings.responsive_rating_value,
        CQCRatings.effective_rating_value,
    ]
    key_question_value_columns = value_columns[1:]

    return lf.with_columns(
        normalise_rating_label(pl.col(rating_column))
        .replace_strict(rating_values, default=0, return_dtype=pl.Int32)
        .alias(value_column)
        for rating_column, value_column in zip(RATING_COLUMNS, value_columns)
    ).with_columns(
        pl.sum_horizontal(key_question_value_columns).alias(
            CQCRatings.total_rating_value
        )
    )


def add_good_and_outstanding_flag_column(
    benchmark_ratings_lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Flags locations whose lowest overall rating value is good (3) or better.

    Only rows with an overall rating are considered. The flag is set on every row
    of a location. A location with no rated rows is flagged 0.

    Args:
        benchmark_ratings_lf (pl.LazyFrame): Current ratings containing the columns
            location_id, overall_rating and overall_rating_value.

    Returns:
        pl.LazyFrame: The input with an additional Int32 column flagging locations
            with good or outstanding current ratings.
    """
    good_rating_value = 3

    return benchmark_ratings_lf.with_columns(
        pl.when(
            pl.col(CQCRatings.overall_rating_value)
            .filter(pl.col(CQCRatings.overall_rating).is_not_null())
            .min()
            .over(CQCL.location_id)
            >= good_rating_value
        )
        .then(1)
        .otherwise(0)
        .alias(CQCRatings.good_or_outstanding_flag)
    )


def join_establishment_ids(
    benchmark_ratings_lf: pl.LazyFrame, ascwds_workplace_lf: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Adds the ASC-WDS establishment ID of each location.

    Locations not in ASC-WDS get a null establishment ID.

    Args:
        benchmark_ratings_lf (pl.LazyFrame): Current ratings containing the column
            location_id.
        ascwds_workplace_lf (pl.LazyFrame): ASC-WDS workplace data containing the
            columns location_id and establishment_id.

    Returns:
        pl.LazyFrame: The input with an additional establishment_id column.
    """
    establishment_ids_lf = ascwds_workplace_lf.select(
        pl.col(AWP.location_id).alias(CQCL.location_id), AWP.establishment_id
    )

    return benchmark_ratings_lf.join(
        establishment_ids_lf, on=CQCL.location_id, how="left"
    )


def create_benchmark_ratings_dataset(
    benchmark_ratings_lf: pl.LazyFrame,
) -> pl.LazyFrame:
    """
    Selects and renames the benchmark columns, keeping rated locations in ASC-WDS.

    Args:
        benchmark_ratings_lf (pl.LazyFrame): Current ratings containing the columns
            location_id, establishment_id, name, dataset, good_or_outstanding_flag,
            overall_rating and rating_date.

    Returns:
        pl.LazyFrame: The benchmark columns, in output order, with rows removed where
            the establishment ID or overall rating is null.
    """
    return benchmark_ratings_lf.select(
        pl.col(CQCL.location_id).alias(CQCRatings.benchmarks_location_id),
        pl.col(AWP.establishment_id).alias(CQCRatings.benchmarks_establishment_id),
        CQCL.name,
        CQCL.dataset,
        CQCRatings.good_or_outstanding_flag,
        pl.col(CQCRatings.overall_rating).alias(CQCRatings.benchmarks_overall_rating),
        pl.col(CQCRatings.date).alias(CQCRatings.inspection_date),
    ).drop_nulls(
        [
            CQCRatings.benchmarks_establishment_id,
            CQCRatings.benchmarks_overall_rating,
        ]
    )


def create_standard_ratings_dataset(ratings_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Selects the standard ratings columns, then removes duplicate rows.

    Selecting first keeps `unique` to the standard columns only.

    Args:
        ratings_lf (pl.LazyFrame): CQC ratings and assessments.

    Returns:
        pl.LazyFrame: The standard columns, in output order, with duplicate rows
            removed.
    """
    return ratings_lf.select(
        CQCL.location_id,
        CQCL.registration_status,
        CQCRatings.date,
        CQCL.assessment_plan_id,
        CQCL.title,
        CQCL.assessment_date,
        CQCL.assessment_plan_status,
        CQCL.name,
        CQCL.source_path,
        CQCL.dataset,
        CQCRatings.latest_rating_flag,
        CQCRatings.current_or_historic,
        CQCRatings.overall_rating,
        CQCRatings.safe_rating,
        CQCRatings.well_led_rating,
        CQCRatings.caring_rating,
        CQCRatings.responsive_rating,
        CQCRatings.effective_rating,
        CQCRatings.safe_rating_value,
        CQCRatings.well_led_rating_value,
        CQCRatings.caring_rating_value,
        CQCRatings.responsive_rating_value,
        CQCRatings.effective_rating_value,
        CQCRatings.total_rating_value,
    ).unique()


def add_location_id_hash(ratings_lf: pl.LazyFrame) -> pl.LazyFrame:
    """
    Adds a 20 character hash of the location ID, used to link with anonymised files.

    The hash is the first 20 characters of the SHA-256 hex digest. Polars has no
    SHA-256 expression, so `hashlib` hashes each row's location ID in a single pass.
    A join back from the distinct IDs would read the input twice.

    Args:
        ratings_lf (pl.LazyFrame): CQC ratings containing the column location_id.

    Returns:
        pl.LazyFrame: The input with an additional column containing the hashed
            location ID. A null location ID gives a null hash.
    """
    return ratings_lf.with_columns(
        pl.col(CQCL.location_id)
        .cast(pl.String)
        .map_elements(
            lambda location_id: hashlib.sha256(location_id.encode("utf-8")).hexdigest(),
            return_dtype=pl.String,
            skip_nulls=True,
        )
        .str.slice(0, 20)
        .alias(CQCRatings.location_id_hash)
    )
