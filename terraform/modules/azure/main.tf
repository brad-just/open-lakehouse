terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

data "azurerm_resource_group" "main" {
  name = var.resource_group_name
}

data "azurerm_client_config" "current" {}

locals {
  tags = {
    project     = var.project
    environment = var.environment
    managed-by  = "terraform"
  }
}

# ── Cluster (OIDC issuer + workload identity enabled) ────────────────────────
resource "azurerm_kubernetes_cluster" "main" {
  name                      = "${var.project}-aks"
  location                  = data.azurerm_resource_group.main.location
  resource_group_name       = data.azurerm_resource_group.main.name
  dns_prefix                = var.project
  oidc_issuer_enabled       = true
  workload_identity_enabled = true

  default_node_pool {
    name       = "system"
    node_count = var.aks_node_count
    vm_size    = var.aks_node_vm_size
  }

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

# ── Object storage: ADLS Gen2 ────────────────────────────────────────────────
resource "azurerm_storage_account" "adls" {
  name                            = var.adls_storage_account_name
  resource_group_name             = data.azurerm_resource_group.main.name
  location                        = data.azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "iceberg" {
  name               = "iceberg"
  storage_account_id = azurerm_storage_account.adls.id
}

# ── Identity for workloads (federated to K8s service accounts) ───────────────
resource "azurerm_user_assigned_identity" "workload" {
  name                = "${var.project}-workload"
  location            = data.azurerm_resource_group.main.location
  resource_group_name = data.azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_role_assignment" "workload_adls" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.workload.principal_id
}

# One federated credential per service account that needs storage/secret access.
locals {
  workload_service_accounts = {
    spark            = "spark-operator:spark"
    trino            = "trino:trino"
    polaris          = "polaris:polaris"
    external-secrets = "external-secrets:external-secrets"
  }
}

resource "azurerm_federated_identity_credential" "workload" {
  for_each            = local.workload_service_accounts
  name                = "${var.project}-${each.key}"
  resource_group_name = data.azurerm_resource_group.main.name
  parent_id           = azurerm_user_assigned_identity.workload.id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = azurerm_kubernetes_cluster.main.oidc_issuer_url
  subject             = "system:serviceaccount:${each.value}"
}

# ── Key Vault (secret store behind ESO) ──────────────────────────────────────
resource "azurerm_key_vault" "main" {
  name                       = var.keyvault_name
  location                   = data.azurerm_resource_group.main.location
  resource_group_name        = data.azurerm_resource_group.main.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  tags                       = local.tags
}

resource "azurerm_role_assignment" "workload_kv" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.workload.principal_id
}

resource "azurerm_role_assignment" "tf_kv_admin" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# ── PostgreSQL Flexible Server ───────────────────────────────────────────────
resource "random_password" "postgres_admin" {
  length  = 32
  special = false
}

resource "azurerm_postgresql_flexible_server" "main" {
  name                   = "${var.project}-postgres"
  resource_group_name    = data.azurerm_resource_group.main.name
  location               = data.azurerm_resource_group.main.location
  version                = "16"
  administrator_login    = var.postgres_admin_username
  administrator_password = random_password.postgres_admin.result
  sku_name               = var.postgres_sku
  storage_mb             = 32768
  zone                   = "1"
  # TODO: private networking (delegated subnet + private DNS zone) for production; public access + firewall is the dev default.
  tags = local.tags

  lifecycle {
    ignore_changes = [zone]
  }
}

resource "azurerm_postgresql_flexible_server_database" "db" {
  for_each  = toset(var.databases)
  name      = each.value
  server_id = azurerm_postgresql_flexible_server.main.id
}

# Contract: the profile's `postgres.remoteKey` (default below) holds the admin password for ESO.
resource "azurerm_key_vault_secret" "postgres_admin" {
  name         = "lakehouse-postgres-admin-password"
  value        = random_password.postgres_admin.result
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.tf_kv_admin]
}
