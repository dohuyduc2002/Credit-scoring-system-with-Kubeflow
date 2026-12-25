terraform {
  required_version = "~> 1.17.3"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "8.12.0"
    }
  }
}

# Authentication comes from Application Default Credentials; no key file.
provider "google" {
  project = var.project_id
  region  = var.region
}
