import json
import os
import unittest

import boto3
from botocore.stub import ANY, Stubber

from lambdas.error_notifications import error_notifications

EXAMPLE_GENERIC_FAILURE_PAYLOAD = {
    "StateMachineId": "arn:aws:states:eu-west-2:1234523454:stateMachine:notifications-on-pipeline-fail-DataEngineeringPipeline",
    "ExecutionStartTime": "2022-07-25T10:07:59.147Z",
    "Error": "Crawler with name notifications-on-pipeline-fail-data_engineering_data_engineering has already started (Service: Glue, Status Code: 400, Request ID: e4f91543-dbca-49c9-8c52-fcd5db89efd9)",
    "StateMachineName": "notifications-on-pipeline-fail-DataEngineeringPipeline",
    "ExecutionId": "arn:aws:states:eu-west-2:1234523454:execution:notifications-on-pipeline-fail-DataEngineeringPipeline:680d6ef4-66af-eba4-8c4f-6549380eb9a5",
    "CallbackToken": "jfoieruhggiubergiube",
}


class TestJobType(unittest.TestCase):
    def test_job_type_from_ecs_error(self):
        # Given
        error = {"StoppedReason": "some reason", "ErrorMessage": "some error message"}
        # When
        job_type = error_notifications.JobType.from_error(error)
        # Then
        assert job_type is not None
        self.assertEqual(job_type.value, "ECS")

    def test_job_type_from_unknown_error(self):
        # Given
        error = {}
        # When
        job_type = error_notifications.JobType.from_error(error)
        # Then
        self.assertIsNone(job_type)


class TestEcsJobFailureMessage(unittest.TestCase):
    def test_message_contains_task_reason_command_and_monitoring_url(self):
        error_json = {
            "ClusterArn": "arn:aws:ecs:eu-west-2:123:cluster/my-cluster",
            "TaskArn": "arn:aws:ecs:eu-west-2:123:task/my-cluster/abc123",
            "Containers": [{"Name": "my-container"}],
            "Overrides": {"ContainerOverrides": [{"Command": ["python", "job.py"]}]},
            "StoppedReason": "Essential container exited",
        }

        message = error_notifications.ecs_job_failure_message(
            "my-state-machine", "https://example.com/execution", error_json
        )

        assert "my-state-machine" in message
        assert "ECS task abc123 in cluster my-cluster" in message
        assert "Essential container exited" in message
        assert "python job.py" in message
        assert "tasks/abc123/configuration?selectedContainer=my-container" in message
        assert "https://example.com/execution" in message


class ErrorNotifications(unittest.TestCase):
    def setUp(self) -> None:
        self.sns_client = boto3.client("sns", region_name="eu-west-2")
        self.sns_stubber = Stubber(self.sns_client)
        self.sf_client = boto3.client("stepfunctions", region_name="eu-west-2")
        self.sf_stubber = Stubber(self.sf_client)

    def tearDown(self) -> None:
        os.environ["SNS_TOPIC_ARN"] = ""
        return super().tearDown()

    def test_sns_called_with_topic_arn(self):
        topic_arn = "arn:aws:sns:eu-west-2:1234523454:my-topic"
        os.environ["SNS_TOPIC_ARN"] = topic_arn
        self.mock_sns_publish(topic_arn=topic_arn)
        self.mock_task_success()

        error_notifications.main(
            EXAMPLE_GENERIC_FAILURE_PAYLOAD, {}, self.sns_client, self.sf_client
        )
        self.sf_stubber.assert_no_pending_responses()

    def test_sns_correctly_formats_email_text_for_all_other_errors(self):
        os.environ["SNS_TOPIC_ARN"] = "arn:aws:sns:eu-west-2:1234523454:my-topic"
        expected_message = (
            "Execution of the step function notifications-on-pipeline-fail-DataEngineeringPipeline has failed with error. \n\n"
            "Crawler with name notifications-on-pipeline-fail-data_engineering_data_engineering has already started (Service: Glue, Status Code: 400, Request ID: e4f91543-dbca-49c9-8c52-fcd5db89efd9) \n\n"
            "View the execution details for the state function here: https://eu-west-2.console.aws.amazon.com/states/home?region=eu-west-2#/v2/executions/details/arn:aws:states:eu-west-2:1234523454:execution:notifications-on-pipeline-fail-DataEngineeringPipeline:680d6ef4-66af-eba4-8c4f-6549380eb9a5 \n"
        )
        self.mock_sns_publish(expected_message=expected_message)
        self.mock_task_success()

        error_notifications.main(
            EXAMPLE_GENERIC_FAILURE_PAYLOAD, {}, self.sns_client, self.sf_client
        )
        self.sf_stubber.assert_no_pending_responses()

    def test_when_successfully_published_calls_successful_callback(self):
        os.environ["SNS_TOPIC_ARN"] = "test"
        self.mock_sns_publish()

        self.mock_task_success(
            token=EXAMPLE_GENERIC_FAILURE_PAYLOAD["CallbackToken"],
            output=json.dumps({"MessageId": "463rtgygi3"}),
        )

        error_notifications.main(
            EXAMPLE_GENERIC_FAILURE_PAYLOAD, {}, self.sns_client, self.sf_client
        )

        self.sf_stubber.assert_no_pending_responses()

    def test_when_it_errors_calls_failure_callback(self):
        os.environ["SNS_TOPIC_ARN"] = "test"
        self.sns_stubber.add_client_error(
            "publish",
            service_error_code="NotFoundException",
            service_message="SNS topic could not be found",
            expected_params={"TopicArn": ANY, "Subject": ANY, "Message": ANY},
        )
        self.sns_stubber.activate()

        expected_params = {
            "taskToken": EXAMPLE_GENERIC_FAILURE_PAYLOAD["CallbackToken"],
            "error": "<class 'botocore.exceptions.ClientError'>",
            "cause": "An error occurred (NotFoundException) when calling the Publish operation: SNS topic could not be found",
        }
        self.sf_stubber.add_response("send_task_failure", {}, expected_params)
        self.sf_stubber.activate()

        error_notifications.main(
            EXAMPLE_GENERIC_FAILURE_PAYLOAD, {}, self.sns_client, self.sf_client
        )

        self.sf_stubber.assert_no_pending_responses()

    def mock_task_success(self, token=ANY, output=ANY):
        self.sf_stubber.add_response(
            "send_task_success", {}, {"taskToken": token, "output": output}
        )
        self.sf_stubber.activate()

    def mock_sns_publish(
        self, MessageIdResponse="463rtgygi3", topic_arn=ANY, expected_message=ANY
    ):
        exepcted_params = {
            "TopicArn": topic_arn,
            "Subject": ANY,
            "Message": expected_message,
        }
        self.sns_stubber.add_response(
            "publish", {"MessageId": MessageIdResponse}, exepcted_params
        )
        self.sns_stubber.activate()

    def test_missing_topic_throws_error(self):
        if "SNS_TOPIC_ARN" in os.environ:
            del os.environ["SNS_TOPIC_ARN"]

        with self.assertRaises(AttributeError) as context:
            error_notifications.main(
                EXAMPLE_GENERIC_FAILURE_PAYLOAD, {}, self.sns_client, self.sf_client
            )

        self.assertEqual(
            str(context.exception), "SNS_TOPIC_ARN environment variable not set"
        )
