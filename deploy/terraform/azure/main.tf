locals {
  name                = "${var.prefix}-${lower(var.scenario)}"
  location            = coalesce(var.location, var.scenario == "D3" ? "swedencentral" : "northeurope")
  control_size        = var.scenario == "D3" ? "Standard_D2s_v6" : "Standard_F2s_v2"
  default_worker_size = var.scenario == "D3" ? "Standard_D2s_v6" : "Standard_D2s_v5"
  group_cidrs = {
    edge      = "10.80.10.0/24"
    cloud     = "10.80.20.0/24"
    openstack = "10.80.30.0/24"
    driver    = "10.80.40.0/24"
  }
  groups         = toset(concat(["edge", "driver"], var.scenario != "D3" ? ["openstack"] : [], var.scenario != "D1" ? ["cloud"] : []))
  cluster_groups = toset(concat(["edge"], var.scenario != "D1" ? ["cloud"] : []))
  cluster_nodes = merge([for group in local.cluster_groups : {
    for index in range(3) : "${group}-${index == 0 ? "control" : "worker-${index}"}" => {
      group = group
      role  = index == 0 ? "control_plane" : "worker"
      size  = index == 0 ? local.control_size : coalesce(group == "edge" ? var.edge_worker_size : var.cloud_worker_size, var.scenario == "D3" && group == "cloud" ? "Standard_D4s_v6" : local.default_worker_size)
      ip    = cidrhost(local.group_cidrs[group], 10 + index)
    }
  }]...)
  nodes = merge(local.cluster_nodes, {
    driver = { group = "driver", role = "experiment_driver", size = local.control_size, ip = "10.80.40.10" }
    }, var.scenario != "D3" ? {
    openstack = { group = "openstack", role = "openstack_host", size = "Standard_E8s_v5", ip = "10.80.30.10" }
  } : {})
  sku_vcpu = { Standard_F2s_v2 = 2, Standard_D2s_v5 = 2, Standard_D2s_v6 = 2, Standard_D4s_v5 = 4, Standard_D4s_v6 = 4, Standard_E8s_v5 = 8 }
  sku_ram  = { Standard_F2s_v2 = 4, Standard_D2s_v5 = 8, Standard_D2s_v6 = 8, Standard_D4s_v5 = 16, Standard_D4s_v6 = 16, Standard_E8s_v5 = 64 }
  tags = merge(var.tags, {
    project = "eirvah-paper1", scenario = var.scenario, managed_by = "terraform", purpose = "disposable-research"
  })
}

resource "azurerm_resource_group" "study" {
  name     = "${local.name}-rg"
  location = local.location
  tags     = local.tags
  lifecycle {
    precondition {
      condition = alltrue([for r in values(var.cross_boundary_rules) :
        contains(local.groups, r.source) && contains(local.groups, r.destination)
      ])
      error_message = "Cross-boundary rules must reference groups present in the selected scenario."
    }
  }
}

resource "azurerm_virtual_network" "study" {
  name                = "${local.name}-vnet"
  address_space       = ["10.80.0.0/16"]
  location            = azurerm_resource_group.study.location
  resource_group_name = azurerm_resource_group.study.name
  tags                = local.tags
}

resource "azurerm_subnet" "group" {
  for_each                        = local.groups
  name                            = each.key
  resource_group_name             = azurerm_resource_group.study.name
  virtual_network_name            = azurerm_virtual_network.study.name
  address_prefixes                = [local.group_cidrs[each.key]]
  default_outbound_access_enabled = false
}

resource "azurerm_network_security_group" "group" {
  for_each            = local.groups
  name                = "${local.name}-${each.key}-nsg"
  location            = azurerm_resource_group.study.location
  resource_group_name = azurerm_resource_group.study.name
  tags                = local.tags

  security_rule {
    name                       = "intra-group"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = local.group_cidrs[each.key]
    destination_address_prefix = local.group_cidrs[each.key]
  }
  security_rule {
    name                       = "management-ssh"
    priority                   = 110
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = each.key == "driver" ? var.operator_ipv4_cidr : "10.80.40.10/32"
    destination_address_prefix = local.group_cidrs[each.key]
  }
  dynamic "security_rule" {
    for_each = each.key == "driver" && var.enable_protected_overlay ? [true] : []
    content {
      name                       = "wireguard-selected-peers"
      priority                   = 120
      direction                  = "Inbound"
      access                     = "Allow"
      protocol                   = "Udp"
      source_port_range          = "*"
      destination_port_range     = "51820"
      source_address_prefixes    = concat([for name, node in local.nodes : "${azurerm_public_ip.node[name].ip_address}/32" if name != "driver"], [for name, node in local.nodes : "${node.ip}/32" if name != "driver"])
      destination_address_prefix = local.group_cidrs["driver"]
    }
  }
  dynamic "security_rule" {
    for_each = { for name, rule in var.cross_boundary_rules : name => rule if rule.destination == each.key }
    content {
      name                       = "link-${security_rule.key}"
      priority                   = 200 + index(sort(keys(var.cross_boundary_rules)), security_rule.key)
      direction                  = "Inbound"
      access                     = "Allow"
      protocol                   = security_rule.value.protocol
      source_port_range          = "*"
      destination_port_ranges    = security_rule.value.ports
      source_address_prefix      = local.group_cidrs[security_rule.value.source]
      destination_address_prefix = local.group_cidrs[each.key]
    }
  }
  security_rule {
    name                       = "deny-other-inbound"
    priority                   = 4000
    direction                  = "Inbound"
    access                     = "Deny"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "*"
    destination_address_prefix = "*"
  }
}

resource "azurerm_subnet_network_security_group_association" "group" {
  for_each                  = local.groups
  subnet_id                 = azurerm_subnet.group[each.key].id
  network_security_group_id = azurerm_network_security_group.group[each.key].id
}

# Explicit outbound via per-VM public IPs, with unsolicited inbound blocked by NSGs.
# This avoids an always-on NAT gateway; public IPs still have a charge.
resource "azurerm_public_ip" "node" {
  for_each            = local.nodes
  name                = "${local.name}-${each.key}-pip"
  resource_group_name = azurerm_resource_group.study.name
  location            = azurerm_resource_group.study.location
  allocation_method   = "Static"
  sku                 = "Standard"
  tags                = local.tags
}

resource "azurerm_network_interface" "node" {
  for_each                       = local.nodes
  name                           = "${local.name}-${each.key}-nic"
  location                       = azurerm_resource_group.study.location
  resource_group_name            = azurerm_resource_group.study.name
  ip_forwarding_enabled          = each.value.role == "openstack_host"
  accelerated_networking_enabled = each.value.role == "openstack_host" || contains(["Standard_D2s_v6", "Standard_D4s_v6"], each.value.size)
  tags                           = local.tags
  ip_configuration {
    name                          = "primary"
    subnet_id                     = azurerm_subnet.group[each.value.group].id
    private_ip_address_allocation = "Static"
    private_ip_address            = each.value.ip
    public_ip_address_id          = azurerm_public_ip.node[each.key].id
  }
}

resource "azurerm_linux_virtual_machine" "node" {
  for_each                        = local.nodes
  name                            = "${local.name}-${each.key}"
  resource_group_name             = azurerm_resource_group.study.name
  location                        = azurerm_resource_group.study.location
  size                            = each.value.size
  disk_controller_type            = contains(["Standard_D2s_v6", "Standard_D4s_v6"], each.value.size) ? "NVMe" : null
  admin_username                  = var.admin_username
  disable_password_authentication = true
  network_interface_ids           = [azurerm_network_interface.node[each.key].id]
  # Standard security is deliberate for the nested OpenStack lab host.
  secure_boot_enabled = false
  vtpm_enabled        = false
  custom_data = base64encode(templatefile("${path.module}/cloud-init.yaml.tftpl", {
    hostname = "${local.name}-${each.key}", role = each.value.role, scenario = var.scenario
  }))
  admin_ssh_key {
    username   = var.admin_username
    public_key = trimspace(var.ssh_public_key)
  }
  os_disk {
    name                 = "${local.name}-${each.key}-os"
    caching              = "ReadWrite"
    storage_account_type = "Premium_LRS"
    disk_size_gb         = 64
  }
  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = var.image_version
  }
  tags       = merge(local.tags, { role = each.value.role, group = each.value.group })
  depends_on = [azurerm_subnet_network_security_group_association.group]
}

resource "azurerm_managed_disk" "openstack" {
  count                = var.scenario == "D3" ? 0 : 1
  name                 = "${local.name}-openstack-data"
  location             = azurerm_resource_group.study.location
  resource_group_name  = azurerm_resource_group.study.name
  storage_account_type = "Premium_LRS"
  create_option        = "Empty"
  disk_size_gb         = 512
  tags                 = local.tags
}

resource "azurerm_virtual_machine_data_disk_attachment" "openstack" {
  count              = var.scenario == "D3" ? 0 : 1
  managed_disk_id    = azurerm_managed_disk.openstack[0].id
  virtual_machine_id = azurerm_linux_virtual_machine.node["openstack"].id
  lun                = 0
  caching            = "None"
}
