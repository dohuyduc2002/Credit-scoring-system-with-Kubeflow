variable "project_id" {
  description = "GCP project that hosts the platform."
  type        = string
}

variable "region" {
  description = "Region of the network and the bucket."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Zone of the (zonal) cluster."
  type        = string
  default     = "us-central1-c"
}

variable "cluster_name" {
  type    = string
  default = "credit-platform"
}

variable "machine_type" {
  description = "Kubeflow alone requests about 4 vCPU and 12 GiB; the platform on top needs three of these."
  type        = string
  default     = "e2-standard-8"
}

variable "min_nodes" {
  type    = number
  default = 3
}

variable "max_nodes" {
  type    = number
  default = 5
}

variable "authorized_cidrs" {
  description = "Networks allowed to reach the Kubernetes API."
  type        = list(string)

  validation {
    condition     = length(var.authorized_cidrs) > 0 && !contains(var.authorized_cidrs, "0.0.0.0/0")
    error_message = "List the networks that may reach the API; 0.0.0.0/0 is not accepted."
  }
}

variable "bucket_name" {
  description = "Data lake bucket. Empty means <project_id>-credit-lake."
  type        = string
  default     = ""
}

variable "bucket_admins" {
  description = "Extra IAM members (e.g. group:data@your-domain) with object admin on the bucket."
  type        = set(string)
  default     = []
}

variable "lake_service_accounts" {
  description = "Kubernetes service accounts (namespace/name) that reach the bucket by workload identity."
  type        = set(string)
  default = [
    "data-platform/airflow-worker",
    "mlflow/mlflow",
    "kubeflow-user-example-com/default-editor",
  ]
}
