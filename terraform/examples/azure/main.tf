provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}

variable "subscription_id" {
  type = string
}

module "lakehouse" {
  source                    = "../../modules/azure"
  project                   = "lakehouse"
  environment               = "dev"
  location                  = "eastus2" # example only — set your own
  resource_group_name       = "CHANGE_ME"
  adls_storage_account_name = "CHANGE_ME"
  keyvault_name             = "CHANGE_ME"
  postgres_admin_username   = "lakehouse"
}

output "profile_values" {
  value = module.lakehouse
}
