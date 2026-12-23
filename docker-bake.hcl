variable "lambda_dir" {
  default = "lambdas"
}

variable "AWS_ACCOUNT_ID" {
  type = string
}

variable "SANITISED_CIRCLE_BRANCH" {
  type = string
}

# Branch builds reuse layers from their own image and a shared build-cache tag.
# Main builds from scratch: its images are in the prod account, which branches
# can't read.
function "cache_from" {
  params = [repository]
  result = SANITISED_CIRCLE_BRANCH == "main" ? [] : [
    "type=registry,ref=${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/${repository}:${SANITISED_CIRCLE_BRANCH}",
    "type=registry,ref=${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/${repository}:build-cache",
  ]
}

function "cache_to" {
  params = []
  result = SANITISED_CIRCLE_BRANCH == "main" ? [] : ["type=inline"]
}

function "cache_tag" {
  params = [repository]
  result = SANITISED_CIRCLE_BRANCH == "main" ? [] : ["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/${repository}:build-cache"]
}

group "all" {
  targets = ["delta_cqc", "_01_ingest", "_02_sfc_internal", "_03_independent_cqc", "_03_independent_cqc_model", "_04_direct_payments", "_98_hackathon", "_99_publication"]
}

# group "ingest" {
#   targets = ["delta_cqc"]
# }

target "delta_cqc" {
  context = "."
  dockerfile = "./projects/_01_ingest/cqc_api/fargate/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/cqc:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/cqc"))
  cache-from = cache_from("fargate/cqc")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_01_ingest" {
  context = "."
  dockerfile = "./projects/_01_ingest/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/01_ingest:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/01_ingest"))
  cache-from = cache_from("fargate/01_ingest")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_02_sfc_internal" {
  context = "."
  dockerfile = "./projects/_02_sfc_internal/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/02_sfc_internal:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/02_sfc_internal"))
  cache-from = cache_from("fargate/02_sfc_internal")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_03_independent_cqc" {
  context = "."
  dockerfile = "./projects/_03_independent_cqc/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/03_independent_cqc:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/03_independent_cqc"))
  cache-from = cache_from("fargate/03_independent_cqc")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_03_independent_cqc_model" {
  context = "."
  dockerfile = "./projects/_03_independent_cqc/_01_filled_posts/_04_model/fargate/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/03_independent_cqc_model:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/03_independent_cqc_model"))
  cache-from = cache_from("fargate/03_independent_cqc_model")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_04_direct_payments" {
  context = "."
  dockerfile = "./projects/_04_direct_payment_recipients/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/04_direct_payments:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/04_direct_payments"))
  cache-from = cache_from("fargate/04_direct_payments")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_98_hackathon" {
  context = "."
  dockerfile = "./projects/_98_hackathon/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/98_hackathon:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/98_hackathon"))
  cache-from = cache_from("fargate/98_hackathon")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}

target "_99_publication" {
  context = "."
  dockerfile = "./projects/_99_publication/Dockerfile_and_requirements/Dockerfile"
  tags = concat(["${AWS_ACCOUNT_ID}.dkr.ecr.eu-west-2.amazonaws.com/fargate/99_publication:${SANITISED_CIRCLE_BRANCH}"], cache_tag("fargate/99_publication"))
  cache-from = cache_from("fargate/99_publication")
  cache-to = cache_to()
  platforms = ["linux/amd64"]
}
