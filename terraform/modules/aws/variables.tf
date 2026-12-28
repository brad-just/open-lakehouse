variable "project" {
  description = "Project name; used in resource names and tags"
  type        = string
}

variable "environment" {
  description = "Environment name (tag)"
  type        = string
}

variable "vpc_id" {
  description = "Existing VPC to place the cluster and database in"
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnet IDs (>= 2 AZs) for EKS and RDS"
  type        = list(string)
}

variable "bucket_name" {
  description = "Globally unique S3 bucket for Iceberg data"
  type        = string
}

variable "postgres_admin_username" {
  description = "RDS administrator login"
  type        = string
  default     = "lakehouse"
}

variable "postgres_instance_class" {
  description = "RDS instance class"
  type        = string
  default     = "db.t4g.medium"
}

variable "databases" {
  description = "Databases required by components; create them post-apply (see docs/backends.md) — RDS cannot create extra DBs via the AWS API"
  type        = list(string)
  default     = ["polaris_db", "airbyte_db", "airflow_db", "superset_db"]
}

variable "node_instance_types" {
  description = "EKS managed node group instance types"
  type        = list(string)
  default     = ["m6i.xlarge"]
}

variable "node_desired_size" {
  description = "EKS managed node group desired size"
  type        = number
  default     = 3
}
