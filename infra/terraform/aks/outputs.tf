output "aks_cluster_name" {
  value = azurerm_kubernetes_cluster.aks.name
}

output "oidc_issuer_url" {
  description = "Issuer for federated workload identity credentials."
  value       = azurerm_kubernetes_cluster.aks.oidc_issuer_url
}
