resource "aws_ecs_cluster" "polars_cluster" {
  name = "${local.workspace_prefix}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_cluster" "model_cluster" {
  name = "${local.workspace_prefix}-model-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

locals {
  # Seconds each CQC API request keeps being retried before the download task
  # fails. main rides out a CQC outage; other workspaces give up within a
  # minute or so, so a failing branch run surfaces quickly instead of retrying
  # for 30 minutes per attempt.
  cqc_api_retry_budget_seconds = terraform.workspace == "main" ? 1800 : 60
}

module "cqc-api" {
  source        = "../modules/fargate-task"
  task_name     = "cqc-api"
  ecr_repo_name = "fargate/cqc"
  cluster_arn   = aws_ecs_cluster.polars_cluster.arn
  tag_name      = terraform.workspace
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" },
    { "name" : "CQC_SECRET_NAME", "value" : "cqc_api_primary_key" },
    { "name" : "CQC_API_RETRY_BUDGET_SECONDS", "value" : tostring(local.cqc_api_retry_budget_seconds) }
  ]
}

module "_01_ingest" {
  source         = "../modules/fargate-task"
  task_name      = "_01_ingest"
  ecr_repo_name  = "fargate/01_ingest"
  cluster_arn    = aws_ecs_cluster.polars_cluster.arn
  tag_name       = terraform.workspace
  raw_bucket_arn = "arn:aws:s3:::${local.raw_bucket_name}"
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" },
  ]
}

# THROWAWAY (ticket 2593): same image and default sizing as _01_ingest, with
# POLARS_VERBOSE set for RunDiagnostics. Delete before merging.
module "_01_ingest_diagnostics" {
  source         = "../modules/fargate-task"
  task_name      = "_01_ingest_diagnostics"
  ecr_repo_name  = "fargate/01_ingest"
  cluster_arn    = aws_ecs_cluster.polars_cluster.arn
  tag_name       = terraform.workspace
  raw_bucket_arn = "arn:aws:s3:::${local.raw_bucket_name}"
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" },
    { "name" : "POLARS_VERBOSE", "value" : "1" },
  ]
}

module "_02_sfc_internal" {
  source        = "../modules/fargate-task"
  task_name     = "_02_sfc_internal"
  ecr_repo_name = "fargate/02_sfc_internal"
  cluster_arn   = aws_ecs_cluster.polars_cluster.arn
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
  tag_name = terraform.workspace
}

module "_03_independent_cqc" {
  source        = "../modules/fargate-task"
  task_name     = "_03_independent_cqc"
  ecr_repo_name = "fargate/03_independent_cqc"
  cluster_arn   = aws_ecs_cluster.polars_cluster.arn
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
  tag_name = terraform.workspace
}

module "_03_independent_cqc_model" {
  source        = "../modules/fargate-task"
  task_name     = "_03_independent_cqc_model"
  ecr_repo_name = "fargate/03_independent_cqc_model"
  cluster_arn   = aws_ecs_cluster.model_cluster.arn
  tag_name      = terraform.workspace
  cpu_size      = 8192
  ram_size      = 32768
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
}

module "_04_direct_payments" {
  source        = "../modules/fargate-task"
  task_name     = "_04_direct_payments"
  ecr_repo_name = "fargate/04_direct_payments"
  cluster_arn   = aws_ecs_cluster.polars_cluster.arn
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
  tag_name = terraform.workspace
}

module "_98_hackathon" {
  source        = "../modules/fargate-task"
  task_name     = "_98_hackathon"
  ecr_repo_name = "fargate/98_hackathon"
  cluster_arn   = aws_ecs_cluster.polars_cluster.arn
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
  tag_name = terraform.workspace
}

module "_99_publication" {
  source                      = "../modules/fargate-task"
  task_name                   = "_99_publication"
  ecr_repo_name               = "fargate/99_publication"
  cluster_arn                 = aws_ecs_cluster.polars_cluster.arn
  grant_archive_promoted_read = true
  archive_promoted_bucket_arn = module.promoted_archive_bucket.bucket_arn
  environment = [
    { "name" : "AWS_REGION", "value" : "eu-west-2" }
  ]
  tag_name = terraform.workspace
}
