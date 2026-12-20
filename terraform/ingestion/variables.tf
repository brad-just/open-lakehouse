variable "airbyte_server_url" {
  description = "Airbyte public API base URL, e.g. http://localhost:8001/api/public/v1 (use `make ingest-apply`, which port-forwards)."
  type        = string
}

variable "workspace_id" {
  description = "Airbyte workspace that owns the sources, destination and connections."
  type        = string
}

# --- Authentication (all optional: the local profile runs Airbyte without auth) ----------------------------------
# To enable auth later: turn it on in Airbyte, then set ONE of these (e.g. TF_VAR_airbyte_client_id/_secret from a
# secret store). Nothing else in this module changes. See docs/authentication.md.
variable "airbyte_client_id" {
  type    = string
  default = null
}

variable "airbyte_client_secret" {
  type      = string
  default   = null
  sensitive = true
}

variable "airbyte_bearer_token" {
  type      = string
  default   = null
  sensitive = true
}

# --- Bronze destination: Airbyte -> Iceberg (S3 Data Lake connector) via the Nessie catalog -------------------------
variable "bronze" {
  description = "Where raw data lands. Static S3 keys are only for the in-cluster SeaweedFS backend; cloud backends use workload identity (leave the keys null and set aws_authentication via extra_configuration)."
  type = object({
    namespace          = optional(string, "bronze")
    bucket             = string
    s3_endpoint        = optional(string) # null for real AWS S3
    region             = optional(string, "us-east-1")
    warehouse_location = string
    nessie_uri         = string
    access_key_id      = optional(string)
    secret_access_key  = optional(string)
  })
}

variable "bronze_secret_access_key" {
  description = "Overrides bronze.secret_access_key without putting it in a tfvars file (TF_VAR_bronze_secret_access_key)."
  type        = string
  default     = null
  sensitive   = true
}

variable "source_secrets" {
  description = "Values for source secrets referenced from pipeline.yaml (source.secrets: {config_key: NAME}); keyed by NAME."
  type        = map(string)
  default     = {}
  sensitive   = true
}

variable "pipelines_dir" {
  description = "Directory containing <pipeline>/pipeline.yaml files."
  type        = string
  default     = "../../pipelines"
}
