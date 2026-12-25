terraform {
  required_version = "~> 1.17.3"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "5.16.0"
    }
  }
}

# Authentication comes from `az login` or a federated CI identity.
provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}
