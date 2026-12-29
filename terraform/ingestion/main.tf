provider "airbyte" {
  server_url    = var.airbyte_server_url
  client_id     = var.airbyte_client_id
  client_secret = var.airbyte_client_secret
  bearer_auth   = var.airbyte_bearer_token
}

locals {
  # One pipeline per <pipelines_dir>/<name>/pipeline.yaml. Adding a directory registers another pipeline: no Terraform edits.
  pipeline_files = fileset(var.pipelines_dir, "*/pipeline.yaml")
  pipelines = {
    for f in local.pipeline_files :
    yamldecode(file("${var.pipelines_dir}/${f}")).name => yamldecode(file("${var.pipelines_dir}/${f}"))
  }
}

# Shared bronze destination: Iceberg tables in the Polaris catalog, namespace `bronze`, one table per stream.
resource "airbyte_destination" "bronze" {
  name          = "lakehouse-bronze"
  workspace_id  = var.workspace_id
  definition_id = "716ca874-520b-4902-9f80-9fad66754b89" # S3 Data Lake

  configuration = jsonencode(merge(
    {
      destinationType    = "s3-data-lake"
      s3_bucket_name     = var.bronze.bucket
      s3_bucket_region   = var.bronze.region
      warehouse_location = var.bronze.warehouse_location
      # Airbyte authenticates to Polaris with the `ingest` access level: it may only write inside the bronze namespace.
      catalog_type = {
        catalog_type      = "POLARIS"
        server_uri        = var.bronze.catalog_uri
        oauth2_server_uri = "${var.bronze.catalog_uri}/v1/oauth/tokens"
        catalog_name      = var.bronze.catalog_name
        client_id         = var.bronze.catalog_client_id
        client_secret     = var.bronze_catalog_client_secret
        scope             = var.bronze.catalog_scope
        namespace         = var.bronze.namespace
      }
    },
    var.bronze.s3_endpoint == null ? {} : { s3_endpoint = var.bronze.s3_endpoint },
    var.bronze.access_key_id == null ? {} : {
      access_key_id     = var.bronze.access_key_id
      secret_access_key = coalesce(var.bronze_secret_access_key, var.bronze.secret_access_key)
    },
  ))
}

resource "airbyte_source" "this" {
  for_each = local.pipelines

  name          = each.key
  workspace_id  = var.workspace_id
  definition_id = each.value.source.definition_id

  configuration = jsonencode(merge(
    each.value.source.config,
    { for k, secret_name in try(each.value.source.secrets, {}) : k => var.source_secrets[secret_name] },
  ))
}

# Connections are created with a manual schedule: Airflow owns scheduling (see dags/pipelines.py).
resource "airbyte_connection" "this" {
  for_each = local.pipelines

  name                 = each.key
  source_id            = airbyte_source.this[each.key].source_id
  destination_id       = airbyte_destination.bronze.destination_id
  namespace_definition = "destination"
  prefix               = "${each.key}_" # bronze.<pipeline>_<stream>; avoids collisions between pipelines
  status               = "active"
  schedule = {
    schedule_type = "manual"
    # Provider 1.3.3 leaves this unknown after apply for manual schedules ("provider returned invalid result"):
    # setting it explicitly is the workaround. It has no effect on a manual schedule.
    cron_time_zone = "UTC"
  }
}
