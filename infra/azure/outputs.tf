output "adls_storage_account" {
  value = azurerm_storage_account.lake.name
}

output "adls_container" {
  value = azurerm_storage_data_lake_gen2_filesystem.delta_container.name
}

output "databricks_workspace_url" {
  value = azurerm_databricks_workspace.compute.workspace_url
}

output "azure_openai_endpoint" {
  value = azurerm_cognitive_account.openai.endpoint
}

output "key_vault_uri" {
  value = azurerm_key_vault.secrets.vault_uri
}

output "managed_identity_client_id" {
  value = azurerm_user_assigned_identity.vdl_identity.client_id
}
