output "resource_group_name" {
  value = azurerm_resource_group.study.name
}

output "inventory" {
  description = "Host inventory for the separate Ansible/bootstrap stage; not evidence that clusters are installed."
  value = {
    scenario                  = var.scenario
    protected_overlay_enabled = var.enable_protected_overlay
    nodes = { for name, node in local.nodes : name => {
      group      = node.group
      role       = node.role
      private_ip = node.ip
      public_ip  = azurerm_public_ip.node[name].ip_address
      size       = node.size
      username   = var.admin_username
    } }
    ssh_jump_host = azurerm_public_ip.node["driver"].ip_address
    private_cluster = var.scenario == "D3" ? null : {
      stage     = "Create three guests using ../openstack only after OpenStack and protected guest routing are configured."
      guest_vms = 3
    }
  }
}

output "capacity" {
  description = "Azure host allocations only; nested OpenStack guests are included in their parent."
  value = {
    azure_vms      = length(local.nodes)
    azure_vcpu     = sum([for n in values(local.nodes) : local.sku_vcpu[n.size]])
    azure_ram_gib  = sum([for n in values(local.nodes) : local.sku_ram[n.size]])
    nested_guests  = var.scenario == "D3" ? 0 : 3
    public_ips     = length(local.nodes)
    os_disk_gib    = 64 * length(local.nodes)
    extra_disk_gib = var.scenario == "D3" ? 0 : 512
    readiness      = "Infrastructure definition only; k3s/OpenStack/services need a separate bootstrap and verification stage."
  }
}
