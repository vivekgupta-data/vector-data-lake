terraform {
  required_version = ">= 1.6.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
}

resource "azurerm_resource_group" "vdl" {
  name     = "rg-vdl-${var.environment}-${var.tenant_slug}"
  location = var.location
  tags = {
    project     = "unified-vector-data-lake"
    environment = var.environment
    tenancy     = var.tenancy_tier
    tenant      = var.tenant_slug
  }
}

# ADLS Gen2 Storage Account (Hierarchical Namespace enabled for Delta Lake)
resource "azurerm_storage_account" "lake" {
  name                     = lower(replace("stvdldl${var.environment}${var.tenant_slug}", "/[^a-z0-9]/", ""))
  resource_group_name      = azurerm_resource_group.vdl.name
  location                 = azurerm_resource_group.vdl.location
  account_tier             = "Standard"
  account_replication_type = var.tenancy_tier == "siloed_byoc" ? "GRS" : "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true
  min_tls_version          = "TLS1_2"
}

resource "azurerm_storage_data_lake_gen2_filesystem" "delta_container" {
  name               = "vdl-lake"
  storage_account_id = azurerm_storage_account.lake.id
}

# Azure Databricks Workspace for PySpark + Delta Medallion Compute
resource "azurerm_databricks_workspace" "compute" {
  name                = "dbw-vdl-${var.environment}-${var.tenant_slug}"
  resource_group_name = azurerm_resource_group.vdl.name
  location            = azurerm_resource_group.vdl.location
  sku                 = var.tenancy_tier == "siloed_byoc" ? "premium" : "standard"
}

# Azure OpenAI Account for Embeddings & Chat Completions
resource "azurerm_cognitive_account" "openai" {
  name                  = "oai-vdl-${var.environment}-${var.tenant_slug}"
  location              = var.openai_location
  resource_group_name   = azurerm_resource_group.vdl.name
  kind                  = "OpenAI"
  sku_name              = "S0"
  custom_subdomain_name = "vdl-${var.environment}-${var.tenant_slug}"
}

# Azure Key Vault for Tenant Secrets & BYOC Keys
data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "secrets" {
  name                        = substr(lower(replace("kv-vdl-${var.environment}-${var.tenant_slug}", "/[^a-z0-9-]/", "")), 0, 24)
  location                    = azurerm_resource_group.vdl.location
  resource_group_name         = azurerm_resource_group.vdl.name
  tenant_id                   = data.azurerm_client_config.current.tenant_id
  sku_name                    = "standard"
  enable_rbac_authorization   = true
  soft_delete_retention_days  = 7
}

resource "azurerm_user_assigned_identity" "vdl_identity" {
  name                = "id-vdl-${var.environment}-${var.tenant_slug}"
  location            = azurerm_resource_group.vdl.location
  resource_group_name = azurerm_resource_group.vdl.name
}
