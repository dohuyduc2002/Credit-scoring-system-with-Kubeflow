variable "subscription_id" {
  description = "Azure subscription ID."
  type        = string
}

variable "resource_group_name" {
  type    = string
  default = "credit-aks-rg"
}

variable "location" {
  type    = string
  default = "northcentralus"
}

variable "aks_name" {
  type    = string
  default = "credit-platform"
}

variable "vm_size" {
  type    = string
  default = "Standard_D8s_v5"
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
