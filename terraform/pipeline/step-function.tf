# Maps StepFunction files in step-functions/dynamic using filenames as keys
locals {
  step_functions = tomap({
    for fn in fileset("step-functions/dynamic", "*.json") :
    substr(fn, 0, length(fn) - 5) => "step-functions/dynamic/${fn}"
  })

  ind_cqc_job_role_estimates_dataset_name = terraform.workspace == "main" ? "01_filled_posts_06_job_roles_04_estimate" : "main_01_filled_posts_06_job_roles_04_estimate"
  ind_cqc_job_role_metadata_dataset_name  = terraform.workspace == "main" ? "01_filled_posts_06_job_roles_01_merge_metadata" : "main_01_filled_posts_06_job_roles_01_merge_metadata"

  # Max polling attempts and per-attempt wait (seconds) for the "Wait For Worker"/
  # "Wait For Workplace" states in CQC-And-ASCWDS-Orchestrator.json, before the
  # ASC-WDS worker/workplace file-arrival check gives up and notifies.
  # Non-main workspaces poll faster and fewer times so a failure surfaces in
  # seconds rather than tying up a dev run for over an hour.
  ascwds_polling_max_attempts = terraform.workspace == "main" ? 60 : 5
  ascwds_polling_wait_seconds = terraform.workspace == "main" ? 900 : 10

  # Retries and seconds between them for Publication-Output.json's "Check Promoted
  # Archive" state. Non-main workspaces poll faster so the timeout is quick to test.
  reconciliation_polling_max_attempts = terraform.workspace == "main" ? 10 : 5
  reconciliation_polling_wait_seconds = terraform.workspace == "main" ? 180 : 10

  # Retries and seconds before them for the download tasks in Ingest-CQC-API-Delta.json.
  # Non-main workspaces retry once after a short wait so a failing branch run
  # surfaces in minutes (see cqc_api_retry_budget_seconds in fargate.tf).
  cqc_api_retry_max_attempts     = terraform.workspace == "main" ? 2 : 1
  cqc_api_retry_interval_seconds = terraform.workspace == "main" ? 300 : 10
}

# Created explicitly as required by dynamic step functions
resource "aws_sfn_state_machine" "run_crawler" {
  name       = "${local.workspace_prefix}-Run-Crawler"
  role_arn   = aws_iam_role.step_function_iam_role.arn
  type       = "STANDARD"
  definition = templatefile("step-functions/Run-Crawler.json", {})

  depends_on = [
    aws_iam_policy.step_function_iam_policy
  ]
}

# Created explicitly as depends on dynamic step functions
resource "aws_sfn_state_machine" "workforce_intelligence_state_machine" {
  name     = "${local.workspace_prefix}-Workforce-Intelligence-Pipeline"
  role_arn = aws_iam_role.step_function_iam_role.arn
  type     = "STANDARD"
  definition = templatefile("step-functions/Workforce-Intelligence-Pipeline.json", {
    dataset_bucket_uri                      = module.datasets_bucket.bucket_uri
    dataset_bucket_name                     = module.datasets_bucket.bucket_name
    pipeline_failure_lambda_function_arn    = aws_lambda_function.error_notification_lambda.arn
    transform_ascwds_state_machine_arn      = aws_sfn_state_machine.sf_pipelines["Transform-ASCWDS-Data"].arn
    transform_cqc_data_state_machine_arn    = aws_sfn_state_machine.sf_pipelines["Transform-CQC-Data"].arn
    ind_cqc_pipeline_state_machine_arn      = aws_sfn_state_machine.sf_pipelines["Ind-CQC-Filled-Post-Estimates"].arn
    sfc_internal_pipeline_state_machine_arn = aws_sfn_state_machine.sf_pipelines["SfC-Internal"].arn
    ind_cqc_empstat_slv_state_machine_arn   = aws_sfn_state_machine.sf_pipelines["Ind-CQC-EmpStat-SLV"].arn
  })

  depends_on = [
    aws_iam_policy.step_function_iam_policy,
    module.datasets_bucket,
    aws_sfn_state_machine.sf_pipelines,
  ]
}

# Created explicitly as depends on dynamic step functions
resource "aws_sfn_state_machine" "cqc_and_ascwds_orchestrator_state_machine" {
  name     = "${local.workspace_prefix}-CQC-And-ASCWDS-Orchestrator"
  role_arn = aws_iam_role.step_function_iam_role.arn
  type     = "STANDARD"
  definition = templatefile("step-functions/CQC-And-ASCWDS-Orchestrator.json", {
    dataset_bucket_uri                       = module.datasets_bucket.bucket_uri
    dataset_bucket_name                      = module.datasets_bucket.bucket_name
    ingest_cqc_api_state_machine_arn         = aws_sfn_state_machine.sf_pipelines["Ingest-CQC-API-Delta"].arn
    workforce_intelligence_state_machine_arn = aws_sfn_state_machine.workforce_intelligence_state_machine.arn
    pipeline_failure_lambda_function_arn     = aws_lambda_function.error_notification_lambda.arn
    ascwds_polling_max_attempts              = local.ascwds_polling_max_attempts
    ascwds_polling_wait_seconds              = local.ascwds_polling_wait_seconds
  })

  depends_on = [
    aws_iam_policy.step_function_iam_policy,
    module.datasets_bucket,
    aws_sfn_state_machine.sf_pipelines,
    aws_sfn_state_machine.workforce_intelligence_state_machine
  ]
}

resource "aws_sfn_state_machine" "sf_pipelines" {
  for_each = local.step_functions
  name     = "${local.workspace_prefix}-${each.key}"
  role_arn = aws_iam_role.step_function_iam_role.arn
  type     = "STANDARD"
  definition = templatefile(each.value, {
    # s3
    dataset_bucket_uri            = module.datasets_bucket.bucket_uri
    dataset_bucket_name           = module.datasets_bucket.bucket_name
    pipeline_resources_bucket_uri = module.pipeline_resources.bucket_uri
    archive_promoted_bucket_uri   = module.promoted_archive_bucket.bucket_uri

    # archive run log
    commit_sha = var.commit_sha

    # reconciliation polling
    reconciliation_polling_max_attempts = local.reconciliation_polling_max_attempts
    reconciliation_polling_wait_seconds = local.reconciliation_polling_wait_seconds

    # cqc api download retries
    cqc_api_retry_max_attempts     = local.cqc_api_retry_max_attempts
    cqc_api_retry_interval_seconds = local.cqc_api_retry_interval_seconds

    # dpr
    dpr_version = var.dpr_version

    # compare paths
    ind_cqc_job_role_estimates = local.ind_cqc_job_role_estimates_dataset_name
    ind_cqc_job_role_metadata  = local.ind_cqc_job_role_metadata_dataset_name

    # lambdas
    pipeline_failure_lambda_function_arn = aws_lambda_function.error_notification_lambda.arn

    # step-functions - cannot include any from this for_each as circular dependency
    # if needed, create explicitly outside of this resource
    run_crawler_state_machine_arn = aws_sfn_state_machine.run_crawler.arn

    # crawlers
    ascwds_crawler_name      = module.ascwds_crawler.crawler_name
    ind_cqc_crawler_name     = module.ind_cqc_crawler.crawler_name
    cqc_crawler_name         = module.cqc_crawler.crawler_name
    dpr_crawler_name         = module.dpr_crawler.crawler_name
    ons_crawler_name         = module.ons_crawler.crawler_name
    sfc_crawler_name         = module.sfc_crawler.crawler_name
    ct_crawler_name          = module.capacity_tracker_crawler.crawler_name
    hackathon_crawler_name   = module.hackathon_crawler.crawler_name
    publication_crawler_name = module.publication_crawler.crawler_name

    # parameter store
    last_providers_run_param_name = aws_ssm_parameter.providers_last_run.name
    last_locations_run_param_name = aws_ssm_parameter.locations_last_run.name

    # ecs
    polars_cluster_arn = aws_ecs_cluster.polars_cluster.arn
    model_cluster_arn  = aws_ecs_cluster.polars_cluster.arn

    public_subnet_ids = jsonencode(data.aws_subnets.public.ids)

    # ecs tasks
    cqc_api_task_arn               = module.cqc-api.task_arn
    ingest_task_arn                = module._01_ingest.task_arn
    ingest_diagnostics_task_arn    = module._01_ingest_diagnostics.task_arn # THROWAWAY 2593
    sfc_internal_task_arn          = module._02_sfc_internal.task_arn
    independent_cqc_task_arn       = module._03_independent_cqc.task_arn
    independent_cqc_model_task_arn = module._03_independent_cqc_model.task_arn
    direct_payments_task_arn       = module._04_direct_payments.task_arn
    hackathon_task_arn             = module._98_hackathon.task_arn
    publication_task_arn           = module._99_publication.task_arn

    # ecs task security groups
    cqc_api_security_group_id               = module.cqc-api.security_group_id
    ingest_security_group_id                = module._01_ingest.security_group_id
    ingest_diagnostics_security_group_id    = module._01_ingest_diagnostics.security_group_id # THROWAWAY 2593
    sfc_internal_security_group_id          = module._02_sfc_internal.security_group_id
    independent_cqc_security_group_id       = module._03_independent_cqc.security_group_id
    independent_cqc_model_security_group_id = module._03_independent_cqc_model.security_group_id
    direct_payments_security_group_id       = module._04_direct_payments.security_group_id
    hackathon_security_group_id             = module._98_hackathon.security_group_id
    publication_security_group_id           = module._99_publication.security_group_id

    # models
    preprocessor_name = "preprocess_non_res_pir"
    model_name        = "non_res_pir"
  })

  depends_on = [
    aws_iam_policy.step_function_iam_policy,
    module.datasets_bucket
  ]
}


resource "aws_cloudwatch_log_group" "state_machines" {
  name_prefix = "/aws/vendedlogs/states/${local.workspace_prefix}-state-machines"
}

resource "aws_iam_role" "step_function_iam_role" {
  name               = "${local.workspace_prefix}-AWSStepFunction-role"
  assume_role_policy = data.aws_iam_policy_document.step_function_iam_policy.json
}

data "aws_iam_policy_document" "step_function_iam_policy" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_policy" "step_function_iam_policy" {
  name        = "${local.workspace_prefix}-step_function_iam_policy"
  path        = "/"
  description = "IAM Policy for step functions"

  policy = jsonencode({

    "Version" : "2012-10-17",
    "Statement" : [
      {
        "Effect" : "Allow",
        "Action" : [
          "xray:PutTraceSegments",
          "xray:PutTelemetryRecords",
          "xray:GetSamplingRules",
          "xray:GetSamplingTargets"
        ],
        "Resource" : [
          "*"
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "glue:StartCrawler"
        ],
        "Resource" : "*"
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "logs:CreateLogDelivery",
          "logs:GetLogDelivery",
          "logs:UpdateLogDelivery",
          "logs:DeleteLogDelivery",
          "logs:ListLogDeliveries",
          "logs:PutLogEvents",
          "logs:PutResourcePolicy",
          "logs:DescribeResourcePolicies",
          "logs:DescribeLogGroups"
        ],
        "Resource" : "*"
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "states:StartExecution",
          "states:ListExecutions"
        ],
        "Resource" : [
          "arn:aws:states:eu-west-2:${data.aws_caller_identity.current.account_id}:stateMachine:*"
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "states:DescribeExecution",
          "states:StopExecution"
        ],
        "Resource" : [
          "arn:aws:states:eu-west-2:${data.aws_caller_identity.current.account_id}:execution:*"
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "events:PutTargets",
          "events:PutRule",
          "events:DescribeRule",
        ],
        "Resource" : "arn:aws:events:eu-west-2:${data.aws_caller_identity.current.account_id}:rule/StepFunctions*"
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "SNS:Publish"
        ],
        "Resource" : "${aws_sns_topic.pipeline_failures.arn}"
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "lambda:InvokeFunction"
        ],
        "Resource" : [
          "${aws_lambda_function.error_notification_lambda.arn}*"
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "s3:GetObject",
          "s3:GetBucketLocation",
          "s3:ListBucket"
        ],
        "Resource" : [
          "${module.datasets_bucket.bucket_arn}/*",
          module.datasets_bucket.bucket_arn
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "ssm:PutParameter",
          "ssm:GetParameter",
        ],
        "Resource" : [
          aws_ssm_parameter.providers_last_run.arn,
          aws_ssm_parameter.locations_last_run.arn
        ]
      },
      {
        "Effect" : "Allow",
        "Action" : [
          "ecs:RunTask"
        ],
        "Resource" : [
          module.cqc-api.task_arn,
          module._01_ingest.task_arn,
          module._01_ingest_diagnostics.task_arn, # THROWAWAY 2593
          module._02_sfc_internal.task_arn,
          module._03_independent_cqc.task_arn,
          module._03_independent_cqc_model.task_arn,
          module._04_direct_payments.task_arn,
          module._98_hackathon.task_arn,
          module._99_publication.task_arn,
          aws_ecs_cluster.polars_cluster.arn
        ]
      },
      {
        # Resource "*" per AWS's own .sync IAM template -- task ARNs aren't
        # known until Step Functions submits the task.
        "Effect" : "Allow",
        "Action" : [
          "ecs:StopTask",
          "ecs:DescribeTasks"
        ],
        "Resource" : "*"
      },
      {
        Effect = "Allow",
        Action = "iam:PassRole",
        Resource = [
          module.cqc-api.task_exc_role_arn,
          module.cqc-api.task_role_arn,
          module._01_ingest.task_exc_role_arn,
          module._01_ingest.task_role_arn,
          module._01_ingest_diagnostics.task_exc_role_arn, # THROWAWAY 2593
          module._01_ingest_diagnostics.task_role_arn,     # THROWAWAY 2593
          module._02_sfc_internal.task_exc_role_arn,
          module._02_sfc_internal.task_role_arn,
          module._03_independent_cqc.task_exc_role_arn,
          module._03_independent_cqc.task_role_arn,
          module._03_independent_cqc_model.task_exc_role_arn,
          module._03_independent_cqc_model.task_role_arn,
          module._04_direct_payments.task_exc_role_arn,
          module._04_direct_payments.task_role_arn,
          module._98_hackathon.task_exc_role_arn,
          module._98_hackathon.task_role_arn,
          module._99_publication.task_exc_role_arn,
          module._99_publication.task_role_arn
        ],
        Condition = {
          StringLike = {
            "iam:PassedToService" = [
              "ecs-tasks.amazonaws.com",
              "events.amazonaws.com"
            ]
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "AWSStepFunctionRole_data_engineering_policy_attachment" {
  policy_arn = aws_iam_policy.step_function_iam_policy.arn
  role       = aws_iam_role.step_function_iam_role.name
}
