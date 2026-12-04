import argparse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import boto3
import polars as pl
import polars.selectors as cs
from botocore.exceptions import ClientError

from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC
from utils.file_utils import split_s3_uri

SCHEMA_DISCOVERY_MAX_WORKERS = 20


def scan_parquet(
    source: str | Path,
    schema: pl.Schema | dict[str, pl.DataType] | None = None,
    selected_columns: list[str] | None = None,
) -> pl.LazyFrame:
    """
    Reads parquet files into a Polars LazyFrame

    Args:
        source (str | Path): the full path in s3 of the dataset
        schema (pl.Schema | dict[str, pl.DataType] | None, optional): Polars schema
            to apply to dataset read.
        selected_columns (list[str] | None, optional): list of columns to return as a
            subset of the columns in the schema. Defaults to None.

    Returns:
        pl.LazyFrame: the raw data as a polars LazyFrame

    Raises:
        FileNotFoundError: if there are no files in the source directory

    """
    if isinstance(source, str):
        source = source.strip("/") + "/"

        # Check if directory exists.
        s3_client = boto3.client("s3")
        response = s3_client.list_objects_v2(
            Bucket=source.split("/")[2],
            Prefix=source.split("/", 3)[3],
            MaxKeys=1,
        )
        if "Contents" not in response:
            raise FileNotFoundError(f"No files in {source}")

    lf = pl.scan_parquet(
        source,
        schema=schema,
        cast_options=pl.ScanCastOptions(
            missing_struct_fields="insert",
            extra_struct_fields="ignore",
        ),
        extra_columns="ignore",
        missing_columns="insert",
    ).select(selected_columns or cs.all())

    return lf


def read_parquet(
    source: str | Path,
    schema: pl.Schema | None = None,
    selected_columns: list[str] | None = None,
    exclude_complex_types: bool = False,
) -> pl.DataFrame:
    """Reads in a parquet in a format suitable for validating.

    Args:
        source (str | Path): the full path in s3 of the dataset to be validated
        schema (pl.Schema | None, optional): Polars schema to apply to dataset read
        selected_columns (list[str] | None, optional): list of columns to return as a
            subset of the columns in the schema. Defaults to None.
        exclude_complex_types (bool, optional): whether or not to exclude types which
            cannot be validated using pointblank (ie., Structs, Lists or similar).
            Defaults to False.

    Returns:
        pl.DataFrame: the raw data as a polars Dataframe
    """
    if isinstance(source, str):
        source = source.strip("/") + "/"

    if schema:
        raw = pl.read_parquet(
            source,
            columns=selected_columns,
            schema=schema,
        )
    else:
        print("Determining schema from dataset scan")
        raw = scan_parquet(source, selected_columns=selected_columns).collect()

    if not exclude_complex_types:
        return raw

    return raw.select(~cs.by_dtype(pl.Struct, pl.List))


def write_to_parquet(
    df: pl.DataFrame,
    output_path: str | Path,
    append: bool = True,
    partition_cols: list[str] | None = None,
) -> None:
    """Writes a Polars DataFrame to a Parquet file.

    If the DataFrame is empty, an informational message is printed, and no file is written.
    Otherwise, the DataFrame is written to the specified path,
    optionally partitioned by the given keys.

    Args:
        df (pl.DataFrame): The Polars DataFrame to write.
        output_path (str | Path): The file path where the Parquet file(s) will be written.
            This must be a directory if append is set to True.
        append (bool): Whether to append to existing files or overwrite them. Defaults to True.
        partition_cols (list[str] | None): List of columns to partition by (optional - mutually exclusive with append).

    Return:
        None
    """

    if df.height == 0:
        print("The provided dataframe was empty. No data was written.")
        return

    if append:
        fname = f"{uuid.uuid4()}.parquet"
        if isinstance(output_path, str):
            output_path += fname
        else:
            output_path = output_path / fname

    if not partition_cols:
        df.write_parquet(output_path)
        print("Parquet written to {}".format(output_path))
    else:
        df.rechunk().write_parquet(
            output_path,
            use_pyarrow=True,
            pyarrow_options={"compression": "snappy", "partition_cols": partition_cols},
        )


def sink_to_parquet(
    lazy_df: pl.LazyFrame,
    output_path: str | Path,
    partition_cols: list[str] | None = None,
    lazy: bool = False,
) -> pl.LazyFrame | None:
    """Sinks a LazyFrame to Parquet using the streaming engine, optionally partitioned.

    Args:
        lazy_df (pl.LazyFrame): The LazyFrame to write.
        output_path (str | Path): Directory path to sink Parquet files.
        partition_cols (list[str] | None): Columns to partition by. Defaults to None.
        lazy (bool): If True, nothing is written until the returned sink is run with
            `pl.collect_all`, so sinks of one plan share a single run of it.
            Defaults to False.

    Returns:
        pl.LazyFrame | None: The sink to run with `pl.collect_all` if `lazy` is
            True, otherwise None.

    Raises:
        Exception: If writing the LazyFrame to Parquet fails, e.g., due to file system errors, invalid paths, or issues with the LazyFrame.
    """
    if lazy_df is None or len(lazy_df.collect_schema().names()) == 0:
        print("The provided LazyFrame was empty. No data was written.")
        return None

    try:
        if partition_cols:
            pad_cols = [col for col in partition_cols if col in ("day", "month")]

            if pad_cols:
                lazy_df = lazy_df.with_columns(
                    [pl.col(c).cast(pl.Utf8).str.zfill(2) for c in pad_cols]
                )

            path = pl.PartitionBy(
                base_path=f"{output_path}",
                include_key=False,
                key=partition_cols,
            )
            message = f"LazyFrame sunk to Parquet at {output_path} partitioned by {partition_cols}"
        else:
            path = f"{output_path}file.parquet"
            message = f"LazyFrame sunk to Parquet at {output_path} without partitioning"

        sink = lazy_df.sink_parquet(
            path=path, mkdir=True, engine="streaming", lazy=lazy
        )
        if not lazy:
            print(message)
        return sink
    except Exception as e:
        print(f"ERROR: Failed to sink LazyFrame to Parquet: {e}")
        raise


def get_args(*args: tuple) -> argparse.Namespace:
    """Provides Args from argparse.ArgumentParser for a set of tuples.

    Args:
        *args (tuple): iterable or arguments to unpack and parse, required format for each arg:
            ("--arg_name", "help text", required (bool, default True), default value (optional))

    Raises:
        argparse.ArgumentError: in case of missing, extra, or invalid args

    Returns:
        argparse.Namespace: the parsed args as a Namespace, accessible as attributes
    """
    parser = argparse.ArgumentParser()
    try:
        for arg in args:
            parser.add_argument(
                arg[0],
                help=arg[1],
                required=True if len(arg) < 3 else arg[2],
                default=arg[3] if len(arg) > 3 else None,
            )
        return parser.parse_args()
    except SystemExit:
        parser.print_help()
        raise argparse.ArgumentError(None, "Error parsing argument")


def discover_combined_schema(source: str) -> pl.Schema:
    """
    Builds the union of every column found across all parquet files under a
    partitioned S3 dataset.

    Generates a full schema for wide datasets where columns get added or dropped
    between partitions over time.  `pl.scan_parquet` alone only infers columns
    from the first file it encounters, silently missing anything added later.
    This wrapper reads each file's schema (the parquet footer), not a full data
    scan.

    Each file's footer is read in paralel on its own thread - these are
    independent, I/O-bound S3 calls, therefore runtime is close to the cost of
    one read rather than multiple back-to-back reads.

    Args:
        source (str): S3 directory containing the partitioned parquet dataset.

    Returns:
        pl.Schema: The union of every column and dtype found across all files.

    Raises:
        FileNotFoundError: If there are no parquet files in the source directory.
    """
    bucket, prefix = split_s3_uri(source.rstrip("/") + "/")

    s3_client = boto3.client("s3")
    paginator = s3_client.get_paginator("list_objects_v2")

    keys = [
        obj["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]

    def file_schema(key: str) -> pl.Schema:
        return pl.scan_parquet(f"s3://{bucket}/{key}").collect_schema()

    schema: dict[str, pl.DataType] = {}
    with ThreadPoolExecutor(max_workers=SCHEMA_DISCOVERY_MAX_WORKERS) as executor:
        for file_schema_result in executor.map(file_schema, keys):
            schema.update(file_schema_result)

    if not schema:
        raise FileNotFoundError(f"No parquet files found in {source}")

    return pl.Schema(schema)


def send_sns_notification(
    topic_arn: str,
    subject: str,
    message: str,
    region_name: str = "eu-west-2",
) -> None:
    """Publish an SNS notification based on given data.

    Args:
        topic_arn(str): The ARN for the SNS topic.
        subject(str): The SNS subject line.
        message(str): The SNS message.
        region_name(str): Sets the region for the boto3 client. Defaults to "eu-west-2"

    Raises:
        ClientError: If there is an error writing to SNS
    """
    sns_client = boto3.client("sns", region_name=region_name)
    try:
        sns_client.publish(TopicArn=topic_arn, Subject=subject, Message=message)
    except ClientError as e:
        print(f"ERROR: {e}")
        print(
            "ERROR: There was an error writing to SNS - check your IAM permissions and that you have the right topic ARN"
        )
        raise


def filter_to_maximum_value_in_column(
    lf: pl.LazyFrame, column_to_filter: str
) -> pl.LazyFrame:
    """
    Filters a LazyFrame to only include rows where `column_to_filter` has the maximum value.

    Args:
        lf (pl.LazyFrame): Input LazyFrame.
        column_to_filter (str): Name of the column to filter on.

    Returns:
        pl.LazyFrame: Filtered LazyFrame containing only rows with the maximum value.
    """
    max_value: str = "max_value"
    lf = lf.with_columns(pl.col(column_to_filter).max().alias(max_value))
    lf = lf.filter(pl.col(column_to_filter) == pl.col(max_value))
    return lf.drop(max_value)


def coalesce_with_source_labels(
    cols: list[str], name: str, *, source_dtype: pl.Enum | None = None
) -> tuple[pl.Expr, pl.Expr]:
    """Return expressions for the coalesced value and its source label.

    Args:
        cols (list[str]): The columns to coalesce from left-to-right.
        name (str): The root name for the new columns.
        source_dtype (pl.Enum | None): Enum to cast the source label to. The
            label stays String when None.

    Returns:
        tuple[pl.Expr, pl.Expr]: Tuple of expressions:
            - Float32 coalesce expression aliased with `name`.
            - Coalesce source label expression aliased name with suffix "_source".
    """
    val_expr = pl.coalesce(cols).cast(pl.Float32).alias(name)

    # Build the label logic
    label_expr = pl.when(pl.col(cols[0]).is_not_null()).then(pl.lit(cols[0]))
    for c in cols[1:]:
        label_expr = label_expr.when(pl.col(c).is_not_null()).then(pl.lit(c))

    if source_dtype is not None:
        label_expr = label_expr.cast(source_dtype)

    return (val_expr, label_expr.alias(f"{name}_source"))


def cast_to_schema(schema: dict[str, pl.DataType]) -> list[pl.Expr]:
    """
    Cast columns to given schema, except Categorical/Enum columns.

    Categorical/Enum columns are cast in the job that creates them and keep that
    dtype through parquet, so they are not re-cast here.

    Args:
        schema (dict[str, pl.DataType]): column names and the dtypes to cast to.

    Returns:
        list[pl.Expr]: cast expressions for the non-Categorical/Enum columns.
    """
    return [
        pl.col(c).cast(dtype)
        for c, dtype in schema.items()
        if dtype.base_type() not in (pl.Categorical, pl.Enum)
    ]


def nullify_ct_values_previous_to_first_submission(columns: list) -> list[pl.Expr]:
    """
    Nullifies Capacity Tracker (CT) values for all import dates prior to 2021-5-1.

    This is to ensure that we do not impute filled posts prior to collecting CT
    data.

    Args:
        columns (list): A list of column names to nullify.

    Returns:
        list[pl.Expr]: A list of expressions that null values in given columns when import date
        is prior to 2021-5-1.
    """
    cutoff_condition = pl.col(IndCQC.cqc_location_import_date) < date(2021, 5, 1)

    return [
        pl.when(cutoff_condition).then(None).otherwise(pl.col(col)).alias(col)
        for col in columns
    ]
