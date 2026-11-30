############ Data Sources (S3 Buckets) ############
data "aws_s3_bucket" "raw" {
  bucket = var.raw_bucket_name
}

data "aws_s3_bucket" "bronze" {
  bucket = var.bronze_bucket_name
}

data "aws_s3_bucket" "silver" {
  bucket = var.silver_bucket_name
}

data "aws_s3_bucket" "gold" {
  bucket = var.gold_bucket_name
}

data "aws_s3_bucket" "artifacts" {
  bucket = var.artifacts_bucket_name
}

data "aws_s3_bucket" "tfstate" {
  bucket = var.state_bucket_name
}

############ IAM ############
module "iam_emr_execution_role" {
  source               = "../modules/security/iam_emr_execution_role"
  role_name            = "sunat-ssco-emr-serverless-role"
  raw_bucket_arn       = data.aws_s3_bucket.raw.arn
  bronze_bucket_arn    = data.aws_s3_bucket.bronze.arn
  silver_bucket_arn    = data.aws_s3_bucket.silver.arn
  gold_bucket_arn      = data.aws_s3_bucket.gold.arn
  artifacts_bucket_arn = data.aws_s3_bucket.artifacts.arn
}

module "iam_sagemaker_execution_role" {
  source          = "../modules/security/iam_sagemaker_execution_role"
  role_name       = "sunat-ssco-sagemaker-execution-role"
  gold_bucket_arn = data.aws_s3_bucket.gold.arn
}

module "iam_ingestion_boundary" {
  source            = "../modules/security/iam_ingestion_boundary"
  raw_bucket_arn    = data.aws_s3_bucket.raw.arn
  bronze_bucket_arn = data.aws_s3_bucket.bronze.arn
}

module "iam_web_uploader" {
  source         = "../modules/security/iam_web_uploader"
  user_name      = "sunat-web-uploader"
  raw_bucket_arn = data.aws_s3_bucket.raw.arn
}

module "iam_glue_crawler_role" {
  source            = "../modules/security/iam_glue_crawler_role"
  role_name         = "sunat-ssco-glue-crawler-role"
  bronze_bucket_arn = data.aws_s3_bucket.bronze.arn
  silver_bucket_arn = data.aws_s3_bucket.silver.arn
  gold_bucket_arn   = data.aws_s3_bucket.gold.arn
}

module "iam_quicksight_role" {
  source               = "../modules/security/iam_quicksight_role"
  role_name            = "sunat-ssco-quicksight-role"
  aws_region           = var.aws_region
  workgroup_name       = module.athena_workgroup.workgroup_name
  glue_database_name   = module.glue_database.database_name
  gold_bucket_arn      = data.aws_s3_bucket.gold.arn
  silver_bucket_arn    = data.aws_s3_bucket.silver.arn
  artifacts_bucket_arn = data.aws_s3_bucket.artifacts.arn
}

module "iam_github_actions_role" {
  source                       = "../modules/security/iam_github_actions_role"
  role_name                    = "sunat-ssco-github-actions-role"
  github_repo                  = var.github_repo
  artifacts_bucket_arn         = data.aws_s3_bucket.artifacts.arn
  raw_bucket_arn               = data.aws_s3_bucket.raw.arn
  bronze_bucket_arn            = data.aws_s3_bucket.bronze.arn
  silver_bucket_arn            = data.aws_s3_bucket.silver.arn
  gold_bucket_arn              = data.aws_s3_bucket.gold.arn
  tfstate_bucket_arn           = data.aws_s3_bucket.tfstate.arn
  emr_application_arn          = module.emr_serverless_app.application_arn
  emr_execution_role_arn       = module.iam_emr_execution_role.role_arn
  glue_crawler_role_arn        = module.iam_glue_crawler_role.role_arn
  sagemaker_execution_role_arn = module.iam_sagemaker_execution_role.role_arn
}

############ EMR Serverless ############
module "emr_serverless_app" {
  source               = "../modules/emr_serverless_app"
  application_name     = "sunat-ssco-spark"
  release_label        = var.emr_release_label
  max_cpu              = var.emr_max_cpu
  max_memory           = var.emr_max_memory
  max_disk             = var.emr_max_disk
  idle_timeout_minutes = var.emr_idle_timeout_minutes
}

############ Glue ############
module "glue_database" {
  source        = "../modules/glue/glue_database"
  database_name = "sunat_ssco"
  description   = "Tablas Parquet de las zonas silver y gold del proyecto SSCO."
}

module "glue_crawler_silver" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-silver-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.silver.bucket}/"
  table_prefix   = "silver_"
  # _staging/ es la ruta de paso de los jobs: solo se cataloga lo ya publicado.
  extra_exclusions = ["_staging/**"]
}

module "glue_crawler_pendientes" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-pendientes-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.bronze.bucket}/_pendientes/"
  table_prefix   = "dataset_pendiente_"
  # s3://bucket/ = 1, _pendientes/ = 2, <tabla>/ = 3: una tabla por carpeta, periodo= como partición.
  table_level = 3
}

module "glue_crawler_gold" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-gold-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.gold.bucket}/"
  table_prefix   = "gold_"
  # model_* se catalogan con crawlers dedicados (4 tablas exactas, sin prefijo gold_)
  extra_exclusions = [
    "_staging/**",
    "model_inputs/**",
    "model_outputs/**",
    "model_runs/**",
    "model_metrics/**",
    "model_explainability/**",
    "model_reports/**",
    "model_logs/**",
    # Leaderboards (.json/.md/.png) y model.tar.gz no son tablas.
    "model_leaderboards/**",
    "model_artifacts/**",
  ]
}

module "glue_crawler_model_inputs" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-model-inputs-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.gold.bucket}/model_inputs/"
  table_prefix   = ""
  table_level    = null
}

module "glue_crawler_predictions" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-predictions-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.gold.bucket}/model_outputs/predictions/"
  table_prefix   = ""
  table_level    = null
}

module "glue_crawler_model_runs" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-model-runs-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.gold.bucket}/model_runs/"
  table_prefix   = ""
  table_level    = null
}

module "glue_crawler_model_metrics" {
  source         = "../modules/glue/glue_crawler"
  crawler_name   = "sunat-ssco-model-metrics-crawler"
  database_name  = module.glue_database.database_name
  role_arn       = module.iam_glue_crawler_role.role_arn
  s3_target_path = "s3://${data.aws_s3_bucket.gold.bucket}/model_metrics/"
  table_prefix   = ""
  table_level    = null
}

############ Athena ############
module "athena_workgroup" {
  source                         = "../modules/athena_workgroup"
  workgroup_name                 = "sunat-ssco"
  results_bucket_name            = data.aws_s3_bucket.artifacts.bucket
  bytes_scanned_cutoff_per_query = var.athena_bytes_scanned_cutoff
}
