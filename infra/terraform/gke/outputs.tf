output "cluster_name" {
  value = google_container_cluster.primary.name
}

output "kubernetes_endpoint" {
  value     = google_container_cluster.primary.endpoint
  sensitive = true
}

output "bucket_url" {
  value = google_storage_bucket.lake.url
}

output "lake_service_account" {
  value = google_service_account.lake.email
}
