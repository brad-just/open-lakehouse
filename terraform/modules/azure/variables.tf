variable "project" {
  description = "Project name; used in resource names and tags"
  type        = string
}

variable "environment" {
  description = "Environment name (tag)"
  type        = string
}

variable "location" {
  description = "Azure region"
  type        = string
}

variable "resource_group_name" {
  description = "Existing resource group"
  type        = string
}

variable "adls_storage_account_name" {
  description = "Globally unique ADLS Gen2 account name"
  type        = string
}

variable "keyvault_name" {
  description = "Globally unique Key Vault name"
  type        = string
}

variable "postgres_admin_username" {
  description = "PostgreSQL administrator login"
  type        = string
}

variable "postgres_sku" {
  description = "Flexible Server SKU"
  type        = string
  default     = "B_Standard_B2s"
}

variable "aks_node_count" {
  description = "Default node pool size"
  type        = number
  default     = 3
}

variable "aks_node_vm_size" {
  description = "Default node pool VM size"
  type        = string
  default     = "Standard_D4s_v5"
}

variable "databases" {
  description = "Databases to create, one per component (names from registry `uses: [postgres]`, with - replaced by _ and _db appended)"
  type        = list(string)
  default     = ["polaris_db", "airbyte_db", "airflow_db", "superset_db"]
}
