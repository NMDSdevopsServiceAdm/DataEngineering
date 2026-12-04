import argparse
import io
import os
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date
from glob import glob
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import boto3
import polars as pl
import polars.testing as pl_testing
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws, sns
from moto.core import DEFAULT_ACCOUNT_ID, set_initial_no_auth_action_count

from polars_utils import utils
from utils.column_names.ind_cqc_pipeline_columns import IndCqcColumns as IndCQC

SRC_PATH = "polars_utils.validation.actions"
PATCH_PATH = "polars_utils.utils"


class TestUtils(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.types_df = pl.DataFrame(
            {
                "foo": [1, 2, 3],
                "bar": [None, "bak", "baz"],
                "a_list": [
                    [[1, 2], [1], None],
                    [[1, 2], [2], None],
                    [[1, 2], [3], None],
                ],
            }
        ).with_columns(pl.struct(pl.all()).alias("a_struct"))

        self.df = pl.DataFrame(
            [
                ("1-00001", "20240101", "a"),
                ("1-00002", "20240101", "b"),
                ("1-00001", "20240201", "b"),
                ("1-00002", "20240201", "c"),
                ("1-00002", "20240201", None),
            ],
            schema=pl.Schema(
                [
                    ("someId", pl.String),
                    ("my_date", pl.String),
                    ("name", pl.String),
                ]
            ),
            orient="row",
        )

    def tearDown(self):
        shutil.rmtree(self.temp_dir)


@patch(f"{PATCH_PATH}.boto3.client")
class TestScanParquet(TestUtils):
    def test_uses_schema(self, mock_s3_client: Mock):
        # GIVEN
        #   Dataframe written to parquet and schema is directly inferred
        self.df.write_parquet(self.temp_dir / "df.parquet")
        schema = self.df.schema
        #   File mocked as existing
        mock_s3_client.return_value.list_objects_v2.return_value = ["Contents"]

        # WHEN
        return_lf = utils.scan_parquet(source=self.temp_dir, schema=schema)

        # THEN
        #   The returned instance should be a LazyFrame
        self.assertIsInstance(return_lf, pl.LazyFrame)
        #   The returned lf should be equal to the dataframe that was originally written out
        pl_testing.assert_frame_equal(self.df.lazy(), return_lf)

    def test_infers_schema_if_not_provided(self, mock_s3_client: Mock):
        # GIVEN
        #   Dataframe written to parquet but no schema is inferred
        self.df.write_parquet(self.temp_dir / "df.parquet")
        #   File mocked as existing
        mock_s3_client.return_value.list_objects_v2.return_value = ["Contents"]

        # WHEN
        return_lf = utils.scan_parquet(source=self.temp_dir)

        # THEN
        #   The returned instance should be a LazyFrame
        self.assertIsInstance(return_lf, pl.LazyFrame)
        #   The returned lf should be equal to the dataframe that was originally written out
        pl_testing.assert_frame_equal(self.df.lazy(), return_lf)

    def test_selects_columns(self, mock_s3_client: Mock):
        # GIVEN
        #   Dataframe written to parquet but no schema is inferred
        self.df.write_parquet(self.temp_dir / "df.parquet")
        selected_columns = ["someId"]
        #   File mocked as existing
        mock_s3_client.return_value.list_objects_v2.return_value = ["Contents"]

        # WHEN
        return_lf = utils.scan_parquet(
            source=self.temp_dir, selected_columns=selected_columns
        )

        # THEN
        #   The returned instance should be a LazyFrame
        self.assertIsInstance(return_lf, pl.LazyFrame)
        #   The returned lf should be equal to the dataframe that was originally written out
        pl_testing.assert_frame_equal(self.df.select("someId").lazy(), return_lf)


class TestReadParquet(TestUtils):
    def test_read_parquet_keep_all(self):
        # Given
        self.types_df.write_parquet(self.temp_dir / "types.parquet")
        expected = pl.DataFrame(
            {
                "foo": [1, 2, 3],
                "bar": [None, "bak", "baz"],
                "a_list": [
                    [[1, 2], [1], None],
                    [[1, 2], [2], None],
                    [[1, 2], [3], None],
                ],
                "a_struct": [
                    {"foo": 1, "bar": None, "a_list": [[1, 2], [1], None]},
                    {"foo": 2, "bar": "bak", "a_list": [[1, 2], [2], None]},
                    {"foo": 3, "bar": "baz", "a_list": [[1, 2], [3], None]},
                ],
            }
        )
        # When
        result = utils.read_parquet(self.temp_dir)
        # Then
        self.assertTrue(result.equals(expected))

    def test_read_parquet_exclude_complex(self):
        # Given
        self.types_df.write_parquet(self.temp_dir / "test.parquet")
        expected = pl.DataFrame(
            {
                "foo": [1, 2, 3],
                "bar": [None, "bak", "baz"],
            }
        )
        # When
        result = utils.read_parquet(self.temp_dir, exclude_complex_types=True)
        # Then
        self.assertTrue(result.equals(expected))


class TestWriteParquet(TestUtils):
    def test_write_parquet_does_nothing_for_empty_dataframe(self):
        df: pl.DataFrame = pl.DataFrame({})
        # destination: str = os.path.join(self.temp_dir, "test.parquet")
        destination = self.temp_dir / "test.parquet"

        f = io.StringIO()
        with redirect_stdout(f):
            utils.write_to_parquet(df, destination, append=False)
        output = f.getvalue()

        self.assertFalse(destination.exists())
        self.assertTrue(
            "The provided dataframe was empty. No data was written." in output
        )

    def test_write_parquet_writes_simple_dataframe(self):
        df: pl.DataFrame = pl.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})
        destination = self.temp_dir / "test.parquet"

        f = io.StringIO()
        with redirect_stdout(f):
            utils.write_to_parquet(df, destination, append=False)
        output = f.getvalue()

        self.assertTrue(Path(destination).exists())
        self.assertTrue(f"Parquet written to {destination}" in output)

    def test_write_parquet_writes_with_append(self):
        df: pl.DataFrame = pl.DataFrame({"a": [1, 2, 1], "b": [4, 5, 6]})
        destination: str = str(self.temp_dir) + "/"
        utils.write_to_parquet(df, destination)
        utils.write_to_parquet(df, destination)
        self.assertEqual(len(glob(destination + "/**", recursive=True)), 3)

    def test_write_parquet_writes_with_overwrite(self):
        df: pl.DataFrame = pl.DataFrame({"a": [1, 2, 1], "b": [4, 5, 6]})
        destination = self.temp_dir / "test.parquet"
        utils.write_to_parquet(df, destination, append=False)
        utils.write_to_parquet(df, destination, append=False)

        files = glob(os.path.join(self.temp_dir, "*.parquet"))
        self.assertEqual(len(files), 1)


class TestSinkToParquet:
    def test_does_nothing_for_empty_lazyframe(self, tmp_path, capsys):
        destination = tmp_path / "test.parquet"

        utils.sink_to_parquet(pl.LazyFrame({}), destination)

        assert not destination.exists()
        assert (
            "The provided LazyFrame was empty. No data was written."
            in capsys.readouterr().out
        )

    def test_writes_simple_lazyframe(self, tmp_path):
        lazy_df = pl.LazyFrame({"a": [1, 2, 3], "b": [4, 5, 6]})

        utils.sink_to_parquet(lazy_df, f"{tmp_path}/")

        assert len(list(tmp_path.glob("*.parquet"))) == 1

    def test_overwrites_existing_file(self, tmp_path):
        lazy_df = pl.LazyFrame({"a": [1, 2, 1], "b": [4, 5, 6]})

        utils.sink_to_parquet(lazy_df, f"{tmp_path}/")
        utils.sink_to_parquet(lazy_df, f"{tmp_path}/")

        assert len(list(tmp_path.glob("*.parquet"))) == 1

    def test_partitions_by_columns(self, tmp_path):
        lazy_df = pl.LazyFrame(
            {"a": [1, 2, 1, 2], "b": [4, 5, 6, 7], "part": ["x", "x", "y", "y"]}
        )

        utils.sink_to_parquet(lazy_df, tmp_path, partition_cols=["part"])

        partitions = {d.name for d in tmp_path.iterdir() if d.is_dir()}
        assert partitions == {"part=x", "part=y"}

    def test_pads_day_and_month_partitions(self, tmp_path):
        lazy_df = pl.LazyFrame(
            {
                "id": ["1-001", "1-002"],
                "year": [2024, 2025],
                "month": [4, 11],
                "day": [15, 5],
            }
        )

        utils.sink_to_parquet(
            lazy_df, tmp_path, partition_cols=["year", "month", "day"]
        )

        written_files = {
            p.parent.relative_to(tmp_path).as_posix()
            for p in tmp_path.rglob("*.parquet")
        }
        assert written_files == {
            "year=2024/month=04/day=15",
            "year=2025/month=11/day=05",
        }

    def test_writes_immediately_and_returns_none_by_default(self, tmp_path):
        lazy_df = pl.LazyFrame({"a": [1, 2, 3]})

        returned = utils.sink_to_parquet(lazy_df, f"{tmp_path}/")

        assert returned is None
        assert pl.read_parquet(tmp_path / "file.parquet").height == 3

    def test_lazy_writes_only_when_sinks_are_collected(self, tmp_path):
        lazy_df = pl.LazyFrame({"a": [1, 2, 3], "part": ["x", "y", "y"]})
        sinks = [
            utils.sink_to_parquet(
                lazy_df.filter(pl.col("part") == part),
                f"{tmp_path / part}/",
                lazy=True,
            )
            for part in ["x", "y"]
        ]

        assert not list(tmp_path.rglob("*.parquet"))

        pl.collect_all(sinks, engine="streaming")

        row_counts = {
            part: pl.read_parquet(tmp_path / part / "file.parquet").height
            for part in ["x", "y"]
        }
        assert row_counts == {"x": 1, "y": 2}


class TestGetArgs(TestUtils):
    def test_get_args_has_all(self):
        # Given
        args = (
            ("--arg1", "help"),
            ("--arg2", "help", False),
            ("--arg3", "help", False, "default"),
        )
        with patch.object(
            sys, "argv", ["prog", "--arg1", "value1", "--arg2", "value2"]
        ):
            # When
            parsed = utils.get_args(*args)
            # Then
            self.assertEqual(parsed.arg1, "value1")
            self.assertEqual(parsed.arg2, "value2")
            self.assertEqual(parsed.arg3, "default")

    def test_get_args_missing_required(self):
        # Given
        args = (
            ("--arg1", "help"),
            ("--arg2", "help", True),
        )
        with patch.object(sys, "argv", ["prog", "--arg1", "value1"]):
            # When / Then
            with self.assertRaises(argparse.ArgumentError):
                utils.get_args(*args)

    def test_get_args_missing_optional(self):
        # Given
        args = (
            ("--arg1", "help"),
            ("--arg2", "help", False),
        )
        with patch.object(sys, "argv", ["prog", "--arg1", "value1"]):
            # When
            parsed = utils.get_args(*args)
            # Then
            self.assertEqual(parsed.arg1, "value1")
            self.assertEqual(parsed.arg2, None)

    def test_extra_args_fails(self):
        # Given
        args = (("--arg1", "help"),)
        with patch.object(
            sys, "argv", ["prog", "--arg1", "value1", "--arg2", "value2"]
        ):
            # When / Then
            with self.assertRaises(argparse.ArgumentError):
                utils.get_args(*args)


class TestDiscoverCombinedSchema:
    @patch(f"{PATCH_PATH}.pl.scan_parquet")
    @patch(f"{PATCH_PATH}.boto3.client")
    def test_unions_columns_added_across_partitions(
        self, mock_boto_client: Mock, mock_scan_parquet: Mock
    ):
        """A column present in only one partition should still appear in the result."""
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "domain=x/dataset=y/file1.parquet"},
                    {"Key": "domain=x/dataset=y/file2.parquet"},
                    {"Key": "domain=x/dataset=y/_SUCCESS"},  # not a parquet file
                ]
            }
        ]
        mock_boto_client.return_value.get_paginator.return_value = mock_paginator

        schemas_by_path = {
            "s3://test_bucket/domain=x/dataset=y/file1.parquet": pl.Schema(
                {"a": pl.String, "b": pl.String}
            ),
            "s3://test_bucket/domain=x/dataset=y/file2.parquet": pl.Schema(
                {"a": pl.String, "c": pl.String}
            ),
        }

        def scan_parquet_side_effect(path):
            mock_lf = MagicMock()
            mock_lf.collect_schema.return_value = schemas_by_path[path]
            return mock_lf

        mock_scan_parquet.side_effect = scan_parquet_side_effect

        result = utils.discover_combined_schema("s3://test_bucket/domain=x/dataset=y/")
        expected_schema = pl.Schema({"a": pl.String, "b": pl.String, "c": pl.String})
        assert result == expected_schema

    @patch(f"{PATCH_PATH}.boto3.client")
    def test_raises_when_no_parquet_files_found(self, mock_boto_client: Mock):
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": []}]
        mock_boto_client.return_value.get_paginator.return_value = mock_paginator

        with pytest.raises(
            FileNotFoundError,
            match=r"No parquet files found in s3://test_bucket/domain=x/dataset=y/",
        ):
            utils.discover_combined_schema("s3://test_bucket/domain=x/dataset=y/")


class SendSnsNotificationTests(TestUtils):
    @mock_aws
    def test_send_sns_notification_sends(self):
        client = boto3.client("sns", region_name="eu-west-2")
        topic = client.create_topic(Name="test-topic")

        utils.send_sns_notification(
            topic_arn=topic["TopicArn"],
            subject="Test Subject",
            message="Test Message",
        )

        sns_backend = sns.sns_backends[DEFAULT_ACCOUNT_ID]["eu-west-2"]
        sent_notifications = sns_backend.topics[topic["TopicArn"]].sent_notifications

        assert len(sent_notifications) == 1
        notification = sent_notifications[0]
        assert notification[2] == "Test Subject"
        assert notification[1] == "Test Message"

    @mock_aws
    def test_send_sns_notification_raises_clienterror_and_logs_with_wrong_arn(self):
        client = boto3.client("sns", region_name="eu-west-2")
        topic = client.create_topic(Name="test-topic")

        f = io.StringIO()
        with redirect_stdout(f):
            with self.assertRaises(ClientError):
                utils.send_sns_notification(
                    topic_arn="silly_arn",
                    subject="Test Subject",
                    message="Test Message",
                )
        output = f.getvalue()

        self.assertIn(
            "There was an error writing to SNS - check your IAM permissions and that you have the right topic ARN",
            output,
        )

    @mock_aws
    @set_initial_no_auth_action_count(1)
    def test_send_sns_notification_raises_clienterror_and_logs_with_no_permissions(
        self,
    ):
        client = boto3.client("sns", region_name="eu-west-2")
        topic = client.create_topic(Name="test-topic")

        f = io.StringIO()
        with redirect_stdout(f):
            with self.assertRaises(ClientError):
                utils.send_sns_notification(
                    topic_arn=topic["TopicArn"],
                    subject="Test Subject",
                    message="Test Message",
                )
        output = f.getvalue()

        self.assertIn(
            "There was an error writing to SNS - check your IAM permissions and that you have the right topic ARN",
            output,
        )


class TestFilterToMaximumValueInColumn(TestUtils):
    def setUp(self) -> None:
        super().setUp()

        self.lf = pl.LazyFrame(
            {
                "id": ["1", "2", "3"],
                "date_col": [date(2024, 1, 1), date(2024, 1, 1), date(2023, 1, 1)],
                "string_col": ["20220101", "20230101", "20240101"],
            }
        )

    def test_filters_correctly_with_date_column(self):
        returned_lf = utils.filter_to_maximum_value_in_column(self.lf, "date_col")

        expected_lf = pl.LazyFrame(
            {
                "id": ["1", "2"],
                "date_col": [date(2024, 1, 1), date(2024, 1, 1)],
                "string_col": ["20220101", "20230101"],
            }
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    def test_filters_correctly_with_string_column(self):
        returned_lf = utils.filter_to_maximum_value_in_column(self.lf, "string_col")

        expected_lf = pl.LazyFrame(
            {
                "id": ["3"],
                "date_col": [date(2023, 1, 1)],
                "string_col": ["20240101"],
            }
        )

        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestCoalesceWithSourceLabels:
    def test_returns_two_expressions_for_values_and_source(self):
        expected_lf = pl.LazyFrame(
            {
                "a": [1, None, None, None, None],
                "b": [None, 2, None, None, 4],
                "c": [10, 20, 30, None, None],
                "values": [1, 2, 30, None, 4],
                "values_source": ["a", "b", "c", None, "b"],
            },
            schema_overrides={"values": pl.Float32},
        )
        input_lf = expected_lf.drop("values", "values_source")
        returned_lf = input_lf.with_columns(
            utils.coalesce_with_source_labels(["a", "b", "c"], name="values")
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)

    def test_value_is_float32(self):
        lf = pl.LazyFrame(
            {"a": [1.0, None], "b": [None, 2.0]},
            schema={"a": pl.Float64, "b": pl.Float32},
        )
        returned_schema = lf.select(
            utils.coalesce_with_source_labels(["a", "b"], name="values")
        ).collect_schema()
        assert returned_schema["values"] == pl.Float32

    def test_source_is_string_by_default(self):
        lf = pl.LazyFrame(
            {"a": [1.0], "b": [None]}, schema={"a": pl.Float64, "b": pl.Float64}
        )
        returned_schema = lf.select(
            utils.coalesce_with_source_labels(["a", "b"], name="values")
        ).collect_schema()
        assert returned_schema["values_source"] == pl.String

    def test_source_is_cast_to_enum_when_dtype_given(self):
        source_dtype = pl.Enum(["a", "b"])
        lf = pl.LazyFrame(
            {"a": [1.0, None, None], "b": [None, 2.0, None]},
            schema={"a": pl.Float64, "b": pl.Float64},
        )
        returned_lf = lf.select(
            utils.coalesce_with_source_labels(
                ["a", "b"], name="values", source_dtype=source_dtype
            )[1]
        )
        expected_lf = pl.LazyFrame(
            {"values_source": ["a", "b", None]},
            schema={"values_source": source_dtype},
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)


class TestCastToSchema:
    schema = {
        "number": pl.Int16,
        "category": pl.Categorical(pl.Categories("test_cast", namespace="test")),
        "enum": pl.Enum(["a", "b"]),
    }

    def test_casts_non_categorical_columns_to_schema(self):
        lf = pl.LazyFrame({"number": [1], "category": ["a"], "enum": ["a"]})
        returned_schema = lf.with_columns(
            utils.cast_to_schema(self.schema)
        ).collect_schema()
        assert returned_schema["number"] == pl.Int16

    def test_leaves_categorical_and_enum_columns_uncast(self):
        lf = pl.LazyFrame({"number": [1], "category": ["a"], "enum": ["a"]})
        returned_schema = lf.with_columns(
            utils.cast_to_schema(self.schema)
        ).collect_schema()
        assert returned_schema["category"] == pl.String
        assert returned_schema["enum"] == pl.String


class TestNullifyCtValuesPreviousToFirstSubmission:
    def test_function_only_nulls_given_columns_when_import_date_before_cutoff(self):
        test_lf = pl.LazyFrame(
            {
                IndCQC.cqc_location_import_date: [date(2026, 1, 1), date(2021, 4, 30)],
                "col_1": ["string", "string"],
                "col_2": [1, 1],
                "col_3": [2, 2],
            }
        )
        returned_lf = test_lf.with_columns(
            utils.nullify_ct_values_previous_to_first_submission(["col_1", "col_2"])
        )
        expected_lf = pl.LazyFrame(
            {
                IndCQC.cqc_location_import_date: [date(2026, 1, 1), date(2021, 4, 30)],
                "col_1": ["string", None],
                "col_2": [1, None],
                "col_3": [2, 2],
            }
        )
        pl_testing.assert_frame_equal(returned_lf, expected_lf)
