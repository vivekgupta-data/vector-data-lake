variable "environment" {
  type        = string
  default     = "dev"
  description = "Deployment environment (dev, staging, prod)"
}

variable "tenant_slug" {
  type        = string
  default     = "shared"
  description = "Tenant identifier for siloed BYOC or 'shared' for pooled tier"
}

variable "tenancy_tier" {
  type        = string
  default     = "pooled"
  description = "Deployment model: pooled or siloed_byoc"
}

variable "location" {
  type        = string
  default     = "eastus"
  description = "Primary Azure region for ADLS Gen2, Databricks, and Key Vault"
}

variable "openai_location" {
  type        = string
  default     = "eastus2"
  description = "Azure region for Azure OpenAI deployments"
}
