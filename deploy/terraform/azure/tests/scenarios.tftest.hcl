# All runs use mocked providers and plan-only execution. No Azure credentials/API.
mock_provider "azurerm" {
  mock_resource "azurerm_resource_group" {
    defaults = { name = "eirvah-test-rg", location = "northeurope" }
  }
  mock_resource "azurerm_subnet" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Network/virtualNetworks/test/subnets/test" }
  }
  mock_resource "azurerm_network_security_group" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Network/networkSecurityGroups/test" }
  }
  mock_resource "azurerm_public_ip" {
    defaults = {
      id         = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Network/publicIPAddresses/test"
      ip_address = "192.0.2.10"
    }
  }
  mock_resource "azurerm_network_interface" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Network/networkInterfaces/test" }
  }
  mock_resource "azurerm_linux_virtual_machine" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Compute/virtualMachines/test" }
  }
  mock_resource "azurerm_managed_disk" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/eirvah-test-rg/providers/Microsoft.Compute/disks/test" }
  }
}
variables {
  subscription_id    = "00000000-0000-0000-0000-000000000001"
  operator_ipv4_cidr = "192.0.2.1/32"
  ssh_public_key     = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQD///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////9h mock-test-only"
  image_version      = "24.04.202510010"
}
run "private_and_edge" {
  command = plan
  variables { scenario = "D1" }
  assert {
    condition     = output.capacity.azure_vms == 5 && output.capacity.azure_vcpu == 16 && output.capacity.azure_ram_gib == 88 && length(azurerm_managed_disk.openstack) == 1 && !contains(keys(azurerm_linux_virtual_machine.node), "cloud-control")
    error_message = "D1 must contain only edge, OpenStack host and driver, including one private data disk."
  }
  assert {
    condition     = azurerm_resource_group.study.location == "northeurope" && alltrue([for name, nic in azurerm_network_interface.node : !nic.accelerated_networking_enabled if name != "openstack"])
    error_message = "The D3 revision must preserve D1's separately proposed region and legacy NIC selection."
  }
}
run "hybrid" {
  command = plan
  variables { scenario = "D2" }
  assert {
    condition     = output.capacity.azure_vms == 8 && output.capacity.azure_vcpu == 22 && output.capacity.azure_ram_gib == 108 && azurerm_linux_virtual_machine.node["openstack"].size == "Standard_E8s_v5" && azurerm_network_interface.node["openstack"].accelerated_networking_enabled && output.capacity.nested_guests == 3
    error_message = "D2 must include both direct clusters, one OpenStack host and one driver; nested guests are not extra Azure VMs."
  }
}
run "public_and_edge" {
  command = plan
  variables { scenario = "D3" }
  assert {
    condition     = output.capacity.azure_vms == 7 && output.capacity.azure_vcpu == 18 && output.capacity.azure_ram_gib == 72 && alltrue([for name, vm in azurerm_linux_virtual_machine.node : vm.size == (startswith(name, "cloud-worker-") ? "Standard_D4s_v6" : "Standard_D2s_v6")]) && length(azurerm_managed_disk.openstack) == 0 && !contains(keys(azurerm_linux_virtual_machine.node), "openstack")
    error_message = "D3 must contain five D2s_v6 hosts and two D4s_v6 cloud workers (18 vCPU/72 GiB), with no OpenStack host or data disk."
  }
  assert {
    condition     = alltrue([for s in values(azurerm_subnet.group) : !s.default_outbound_access_enabled]) && length(azurerm_public_ip.node) == 7
    error_message = "Explicit outbound must be provided without default outbound connectivity."
  }
  assert {
    condition     = alltrue([for n in values(azurerm_network_security_group.group) : anytrue([for r in n.security_rule : r.name == "deny-other-inbound" && r.access == "Deny"])])
    error_message = "Every group must deny unlisted inbound traffic, including default VNet access."
  }
  assert {
    condition     = alltrue([for vm in values(azurerm_linux_virtual_machine.node) : vm.disable_password_authentication && vm.source_image_reference[0].version == var.image_version])
    error_message = "All hosts require SSH keys and a fixed image revision."
  }
}
run "d3_gen2_nvme_and_accelerated_networking" {
  command = plan
  variables { scenario = "D3" }

  assert {
    condition     = azurerm_resource_group.study.location == "swedencentral"
    error_message = "D3 must default to the quota-approved Sweden Central region."
  }
  assert {
    condition     = alltrue([for nic in values(azurerm_network_interface.node) : nic.accelerated_networking_enabled])
    error_message = "Every selected D3 DSv6 host requires accelerated networking."
  }
  assert {
    condition     = alltrue([for vm in values(azurerm_linux_virtual_machine.node) : vm.disk_controller_type == "NVMe" && vm.source_image_reference[0].sku == "server" && vm.os_disk[0].disk_size_gb == 64 && vm.os_disk[0].storage_account_type == "Premium_LRS"])
    error_message = "All D3 hosts require NVMe, the selected Gen2 server image and 64-GiB Premium LRS OS disks."
  }
  assert {
    condition     = output.capacity.os_disk_gib == 448 && output.capacity.public_ips == 7 && length(azurerm_network_interface.node) == 7
    error_message = "The revised D3 layout must retain seven NICs/IPs and seven 64-GiB OS disks."
  }
}
run "d3_explicit_region_override" {
  command = plan
  variables {
    scenario = "D3"
    location = "westeurope"
  }

  assert {
    condition     = azurerm_resource_group.study.location == "westeurope"
    error_message = "An explicitly reviewed region override must remain possible."
  }
}
run "larger_public_workers_only" {
  command = plan
  variables {
    scenario          = "D3"
    cloud_worker_size = "Standard_D4s_v5"
  }
  assert {
    condition     = output.capacity.azure_vcpu == 18 && azurerm_linux_virtual_machine.node["cloud-worker-1"].size == "Standard_D4s_v5" && azurerm_linux_virtual_machine.node["edge-worker-1"].size == "Standard_D2s_v6"
    error_message = "A deliberate public-worker increase must leave the reduced edge workers unchanged."
  }
  assert {
    condition     = !azurerm_network_interface.node["cloud-worker-1"].accelerated_networking_enabled && azurerm_network_interface.node["edge-worker-1"].accelerated_networking_enabled
    error_message = "Required DSv6 networking follows the selected host size when a legacy worker override is used."
  }
}
run "reject_unreviewed_worker_size" {
  command = plan
  variables {
    scenario         = "D3"
    edge_worker_size = "Standard_D2s_v7"
  }
  expect_failures = [var.edge_worker_size]
}
run "declared_link" {
  command = plan
  variables {
    scenario = "D3"
    cross_boundary_rules = {
      edge-to-cloud-example = { source = "edge", destination = "cloud", protocol = "Tcp", ports = ["5671"] }
    }
  }
  assert {
    condition     = anytrue([for r in azurerm_network_security_group.group["cloud"].security_rule : r.name == "link-edge-to-cloud-example" && r.source_address_prefix == "10.80.10.0/24"])
    error_message = "Declared links must be scoped to their source and destination groups."
  }
}
run "reject_missing_group_link" {
  command = plan
  variables {
    scenario = "D3"
    cross_boundary_rules = {
      bad = { source = "edge", destination = "openstack", protocol = "Tcp", ports = ["5671"] }
    }
  }
  expect_failures = [azurerm_resource_group.study]
}
run "reject_public_ssh" {
  command = plan
  variables {
    scenario           = "D3"
    operator_ipv4_cidr = "0.0.0.0/0"
  }
  expect_failures = [var.operator_ipv4_cidr]
}
run "reject_invalid_scenario" {
  command = plan
  variables { scenario = "D4" }
  expect_failures = [var.scenario]
}
run "reject_unpinned_image" {
  command = plan
  variables {
    scenario      = "D3"
    image_version = "latest"
  }
  expect_failures = [var.image_version]
}

run "protected_overlay_only_opens_driver_udp" {
  command = plan
  variables {
    scenario                 = "D2"
    enable_protected_overlay = true
  }
  assert {
    condition     = anytrue([for r in azurerm_network_security_group.group["driver"].security_rule : r.name == "wireguard-selected-peers" && r.protocol == "Udp" && r.destination_port_range == "51820"])
    error_message = "The protected overlay must expose only the driver's selected-peer UDP endpoint."
  }
  assert {
    condition     = alltrue([for name, nsg in azurerm_network_security_group.group : name == "driver" || !anytrue([for r in nsg.security_rule : r.name == "wireguard-selected-peers"])])
    error_message = "Spokes do not require new public ingress rules."
  }
}
