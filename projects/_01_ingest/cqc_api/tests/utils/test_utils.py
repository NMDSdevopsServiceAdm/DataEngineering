import unittest
from io import BytesIO

import boto3
from botocore.response import StreamingBody
from botocore.stub import Stubber

import projects._01_ingest.cqc_api.utils.utils as job


class ReadManualPostcodeCorrectionsCsvTests(unittest.TestCase):
    test_postcode_csv_path = (
        "projects/_01_ingest/unittest_data/test_manual_postcode_corrections.csv"
    )

    # increase length of string to simulate realistic file size
    smaller_string_boost = 35

    def test_read_manual_postcode_corrections_csv_to_dict(self):
        with open(self.test_postcode_csv_path, "rb") as file:
            body = file.read()
        byte_string_length = len(body)

        body = StreamingBody(BytesIO(body), byte_string_length)

        test_response = {
            "Body": body,
            "ContentLength": byte_string_length * self.smaller_string_boost,
        }

        expected_params = {"Bucket": "test-bucket", "Key": "my-test/key/"}

        s3_client = boto3.client("s3")
        with Stubber(s3_client) as stubber:
            stubber.add_response("get_object", test_response, expected_params)
            returned_dict = job.read_manual_postcode_corrections_csv_to_dict(
                "s3://test-bucket/my-test/key/", s3_client
            )
        expected_dict = {"AB12CE": "AB12CD", "EF12GI": "EF12GH"}
        self.assertEqual(returned_dict, expected_dict)
