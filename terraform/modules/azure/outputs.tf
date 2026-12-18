# Output names map 1:1 to profiles/azure/profile.yaml keys.
output "storage_account" {
  value = azurerm_storage_account.adls.name
}

output "storage_bucket" {
  value = azurerm_storage_data_lake_gen2_filesystem.iceberg.name
}

output "postgres_host" {
  value = azurerm_postgresql_flexible_server.main.fqdn
}

output "postgres_admin_user" {
  value = var.postgres_admin_username
}

output "key_vault_url" {
  value = azurerm_key_vault.main.vault_uri
}

output "tenant_id" {
  value = data.azurerm_client_config.current.tenant_id
}

output "workload_identity_client_id" {
  value = azurerm_user_assigned_identity.workload.client_id
}

output "aks_name" {
  value = azurerm_kubernetes_cluster.main.name
}
