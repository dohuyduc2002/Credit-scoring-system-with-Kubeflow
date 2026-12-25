variable "subscription_id" {
  description = "Azure subscription ID."
  type        = string
}

variable "resource_group_name" {
  type    = string
  default = "jenkins-elk-rg"
}

variable "location" {
  type    = string
  default = "centralus"
}

variable "vm_name" {
  type    = string
  default = "jenkins-elk-vm"
}

variable "vm_size" {
  description = "Jenkins plus a single-node Elastic stack need about 16 GiB."
  type        = string
  default     = "Standard_D4s_v5"
}

variable "admin_username" {
  type    = string
  default = "platform"
}

variable "ssh_public_key" {
  description = "Contents of the public key allowed to log in."
  type        = string
}

variable "admin_cidr" {
  description = "Network allowed to reach SSH, Jenkins and Kibana."
  type        = string

  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && var.admin_cidr != "0.0.0.0/0"
    error_message = "Use your office or VPN range, not 0.0.0.0/0."
  }
}

variable "logstash_source_cidr" {
  description = "Egress range of the cluster whose Filebeat ships logs here."
  type        = string
}

variable "jenkins_image" {
  description = "Controller image built from infra/jenkins/Dockerfile.controller."
  type        = string
  default     = "docker.io/microwave1005/credit-jenkins:2.580.3"
}

variable "host_aliases" {
  description = "Extra /etc/hosts entries, hostname => address (e.g. the platform gateway)."
  type        = map(string)
  default     = {}
}

variable "elk_revision" {
  description = "Commit of deviantony/docker-elk (Elastic 9.6.0)."
  type        = string
  default     = "ef7a24a3c3edab4306f5f7b591e208dc8902476b"
}
