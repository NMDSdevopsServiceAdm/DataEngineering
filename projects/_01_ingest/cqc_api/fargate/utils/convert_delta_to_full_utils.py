import polars as pl

from polars_utils import utils
from utils import file_utils
from utils.column_names.ind_cqc_pipeline_columns import PartitionKeys as Keys


def allocate_import_dates(
    delta_flattened_s3_uri: str, full_flattened_s3_uri: str
) -> tuple[list[str], list[str]]:
    """
    Create a list of import_dates which need processing and a list of dates already processed.

    All dates in the delta dataset need to be converted to full files.
    `all_dates` represents all `import_dates` found in S3 for the delta dataset.
    `processed_dates` represents all `import_dates` found in S3 for the full dataset which have already been processed.
    `dates_to_process` are all import dates in `all_dates` which are not found in `processed_dates`.

    Args:
        delta_flattened_s3_uri (str): S3 URI for delta flattened files
        full_flattened_s3_uri (str): S3 URI for full flattened files

    Returns:
        tuple[list[str], list[str]]: List of import_dates to process and a list of dates already processed.
    """
    all_dates = file_utils.list_s3_parquet_import_dates(delta_flattened_s3_uri)
    processed_dates = file_utils.list_s3_parquet_import_dates(full_flattened_s3_uri)

    dates_to_process = [d for d in all_dates if d not in processed_dates]

    return dates_to_process, processed_dates


def load_latest_snapshot(
    destination_path: str, destination_import_dates: list[str]
) -> pl.LazyFrame | None:
    """
    Load the most recent snapshot from destination if it exists.

    Args:
        destination_path (str): S3 URI to read the full flattened CQC locations data from.
        destination_import_dates (list[str]): List of import_dates already present in the destination.

    Returns:
        pl.LazyFrame | None: A LazyFrame of latest snapshot or None if no snapshots exist).
    """
    if not destination_import_dates:
        return None

    latest_import_date = max(destination_import_dates)
    latest_lf = utils.scan_parquet(destination_path).filter(
        pl.col(Keys.import_date) == latest_import_date
    )
    return latest_lf


def is_struct_based(dtype: pl.DataType) -> bool:
    """
    Check whether a dtype is a Struct or a List of Structs.

    Args:
        dtype (pl.DataType): Polars dtype to check.

    Returns:
        bool: True if the dtype is a Struct or List(Struct).
    """
    if isinstance(dtype, pl.List):
        dtype = dtype.inner
    return isinstance(dtype, pl.Struct)


def align_to_delta_schema(
    full_lf: pl.LazyFrame, delta_lf: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Align the full snapshot's columns and nested struct fields to the delta schema.

    Struct fields are matched by name: fields missing from the snapshot become null
    and snapshot-only fields are dropped. Only schema metadata is read, so the
    frame stays lazy.

    Args:
        full_lf (pl.LazyFrame): Existing full snapshot.
        delta_lf (pl.LazyFrame): Delta data whose schema is the target.

    Returns:
        pl.LazyFrame: Snapshot with the same columns, order and dtypes as delta_lf.

    Raises:
        ValueError: If the column names differ, or a column differs in dtype but is
            not a Struct or List of Structs (a non-strict cast would silently null it).
    """
    full_schema = full_lf.collect_schema()
    delta_schema = delta_lf.collect_schema()

    if set(full_schema.names()) != set(delta_schema.names()):
        raise ValueError(
            "Full and delta columns differ: "
            f"{set(full_schema.names()) ^ set(delta_schema.names())}"
        )

    changed_dtypes = {
        name: dtype
        for name, dtype in delta_schema.items()
        if full_schema[name] != dtype
    }
    unsafe_columns = [
        name for name, dtype in changed_dtypes.items() if not is_struct_based(dtype)
    ]
    if unsafe_columns:
        raise ValueError(f"Non-struct dtype mismatch in columns: {unsafe_columns}")

    return full_lf.select(delta_schema.names()).cast(changed_dtypes, strict=False)


def create_full_snapshot(
    full_lf: pl.LazyFrame | None, delta_lf: pl.LazyFrame, primary_key: str
) -> pl.LazyFrame:
    """
    Merge delta into full snapshot, keeping latest record per primary_key.

    The snapshot is aligned to the delta schema first (see `align_to_delta_schema`).

    Args:
        full_lf (pl.LazyFrame | None): Existing full flattened LazyFrame or None if first snapshot.
        delta_lf (pl.LazyFrame): Delta flattened LazyFrame to merge.
        primary_key (str): Unique identifier for the dataset.

    Returns:
        pl.LazyFrame: Merged LazyFrame (or just delta_lf if full_lf is None).
    """
    if full_lf is None:
        return delta_lf

    full_lf = align_to_delta_schema(full_lf, delta_lf)

    return pl.concat([full_lf, delta_lf]).unique(subset=[primary_key], keep="last")


def apply_partitions(lf: pl.LazyFrame, import_date: int | str) -> pl.LazyFrame:
    """
    Assign or replace partition columns for a given import_date (YYYYMMDD).

    Args:
        lf (pl.LazyFrame): LazyFrame to apply partitions.
        import_date (int | str): Import date in YYYYMMDD format (can be int or str).

    Returns:
        pl.LazyFrame: LazyFrame with partition columns applied.
    """
    date_str = str(import_date)

    return lf.with_columns(
        [
            pl.lit(date_str).cast(pl.Int32).alias(Keys.import_date),
            pl.lit(date_str[:4]).cast(pl.Int32).alias(Keys.year),
            pl.lit(date_str[4:6]).cast(pl.Int32).alias(Keys.month),
            pl.lit(date_str[6:8]).cast(pl.Int32).alias(Keys.day),
        ]
    )
