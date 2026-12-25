resource "google_project_service" "required" {
  for_each = toset([
    "compute.googleapis.com",
    "container.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "storage.googleapis.com",
  ])
  service            = each.value
  disable_on_destroy = false
}

resource "google_compute_network" "platform" {
  name                    = var.cluster_name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.required]
}

resource "google_compute_subnetwork" "platform" {
  name                     = var.cluster_name
  region                   = var.region
  network                  = google_compute_network.platform.id
  ip_cidr_range            = "10.10.0.0/20"
  private_ip_google_access = true

  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.20.0.0/16"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.30.0.0/20"
  }
}

# Private nodes reach image registries through NAT.
resource "google_compute_router" "platform" {
  name    = var.cluster_name
  region  = var.region
  network = google_compute_network.platform.id
}

resource "google_compute_router_nat" "platform" {
  name                               = var.cluster_name
  router                             = google_compute_router.platform.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

resource "google_service_account" "nodes" {
  account_id   = "${var.cluster_name}-nodes"
  display_name = "GKE nodes of ${var.cluster_name}"
  depends_on   = [google_project_service.required]
}

resource "google_project_iam_member" "nodes" {
  for_each = toset([
    "roles/artifactregistry.reader",
    "roles/container.defaultNodeServiceAccount",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_container_cluster" "primary" {
  name                = var.cluster_name
  location            = var.zone
  deletion_protection = true

  network         = google_compute_network.platform.id
  subnetwork      = google_compute_subnetwork.platform.id
  networking_mode = "VPC_NATIVE"

  # No default node pool; google_container_node_pool.platform is the only one. GKE accepts
  # zero nodes from 1.36.4-gke.1469000 on.
  initial_node_count = 0
  min_master_version = "1.36"

  release_channel {
    channel = "REGULAR"
  }

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }

  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.0.0/28"
  }

  master_authorized_networks_config {
    dynamic "cidr_blocks" {
      for_each = var.authorized_cidrs
      content {
        cidr_block = cidr_blocks.value
      }
    }
  }

  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  gateway_api_config {
    channel = "CHANNEL_STANDARD"
  }

  # NetworkPolicy enforcement (Dataplane V2).
  datapath_provider = "ADVANCED_DATAPATH"

  depends_on = [google_project_service.required]
}

resource "google_container_node_pool" "platform" {
  name     = "platform"
  cluster  = google_container_cluster.primary.name
  location = var.zone

  initial_node_count = var.min_nodes

  autoscaling {
    min_node_count = var.min_nodes
    max_node_count = var.max_nodes
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = var.machine_type
    disk_size_gb    = 100
    disk_type       = "pd-balanced"
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]

    workload_metadata_config {
      mode = "GKE_METADATA"
    }

    shielded_instance_config {
      enable_secure_boot          = true
      enable_integrity_monitoring = true
    }
  }

  depends_on = [google_project_iam_member.nodes]
}

resource "google_storage_bucket" "lake" {
  name                        = coalesce(var.bucket_name, "${var.project_id}-credit-lake")
  location                    = var.region
  storage_class               = "STANDARD"
  force_destroy               = false
  public_access_prevention    = "enforced"
  uniform_bucket_level_access = true

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      num_newer_versions = 3
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.required]
}

resource "google_service_account" "lake" {
  account_id   = "${var.cluster_name}-lake"
  display_name = "Data lake access for ${var.cluster_name} workloads"
  depends_on   = [google_project_service.required]
}

resource "google_storage_bucket_iam_member" "lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.lake.email}"
}

resource "google_storage_bucket_iam_member" "admins" {
  for_each = var.bucket_admins
  bucket   = google_storage_bucket.lake.name
  role     = "roles/storage.objectAdmin"
  member   = each.value
}

# Annotate each Kubernetes service account with
# iam.gke.io/gcp-service-account=<lake_service_account output>.
resource "google_service_account_iam_member" "workload_identity" {
  for_each           = var.lake_service_accounts
  service_account_id = google_service_account.lake.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${each.value}]"

  # The identity pool exists only once a cluster with workload identity does.
  depends_on = [google_container_cluster.primary]
}
