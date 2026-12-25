output "public_ip" {
  value = azurerm_public_ip.public_ip.ip_address
}

output "private_ip" {
  description = "Use <private_ip>:5044 as LOGSTASH_HOSTS when the cluster shares a network."
  value       = azurerm_network_interface.nic.private_ip_address
}

output "vm_name" {
  value = azurerm_linux_virtual_machine.jenkins_elk.name
}
