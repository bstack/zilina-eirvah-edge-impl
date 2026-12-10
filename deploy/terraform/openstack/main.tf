terraform {
  required_version = ">= 1.7.0, < 2.0.0"
  required_providers {
    openstack = {
      source  = "terraform-provider-openstack/openstack"
      version = "= 3.0.0"
    }
  }
  backend "local" {}
}

# Credentials come from OS_* environment variables or an external clouds.yaml.
# Do not place passwords or application credentials in tfvars or source control.
provider "openstack" {}

locals {
  name = "${var.prefix}-${lower(var.scenario)}-private"
  nodes = {
    control  = { flavor = "control", ip = "10.92.0.10", role = "control_plane" }
    worker-1 = { flavor = "worker", ip = "10.92.0.11", role = "worker" }
    worker-2 = { flavor = "worker", ip = "10.92.0.12", role = "worker" }
  }
}

resource "openstack_compute_keypair_v2" "study" {
  name       = local.name
  public_key = trimspace(var.ssh_public_key)
}

# The self-managed OpenStack administrator must permit creating private flavors.
resource "openstack_compute_flavor_v2" "study" {
  for_each = {
    control = { vcpu = 2, ram = 4096 }
    worker  = { vcpu = var.worker_vcpu, ram = var.worker_ram_mib }
  }
  name      = "${local.name}-${each.key}"
  ram       = each.value.ram
  vcpus     = each.value.vcpu
  disk      = 64
  is_public = false
}

resource "openstack_compute_flavor_access_v2" "study" {
  for_each  = openstack_compute_flavor_v2.study
  flavor_id = each.value.id
  tenant_id = var.project_id
}

resource "openstack_networking_network_v2" "study" {
  name           = local.name
  admin_state_up = true
}

resource "openstack_networking_subnet_v2" "study" {
  name            = local.name
  network_id      = openstack_networking_network_v2.study.id
  cidr            = "10.92.0.0/24"
  ip_version      = 4
  dns_nameservers = var.dns_nameservers
}

resource "openstack_networking_router_v2" "study" {
  name                = local.name
  external_network_id = var.external_network_id
}

resource "openstack_networking_router_interface_v2" "study" {
  router_id = openstack_networking_router_v2.study.id
  subnet_id = openstack_networking_subnet_v2.study.id
}

resource "openstack_networking_secgroup_v2" "study" {
  name                 = local.name
  description          = "Private Kubernetes hosts; explicit management and application routes."
  delete_default_rules = true
}

resource "openstack_networking_secgroup_rule_v2" "egress" {
  direction         = "egress"
  ethertype         = "IPv4"
  security_group_id = openstack_networking_secgroup_v2.study.id
}

resource "openstack_networking_secgroup_rule_v2" "internal" {
  direction         = "ingress"
  ethertype         = "IPv4"
  remote_ip_prefix  = "10.92.0.0/24"
  security_group_id = openstack_networking_secgroup_v2.study.id
}

resource "openstack_networking_secgroup_rule_v2" "management" {
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = "tcp"
  port_range_min    = 22
  port_range_max    = 22
  remote_ip_prefix  = var.management_ipv4_cidr
  security_group_id = openstack_networking_secgroup_v2.study.id
}

resource "openstack_networking_secgroup_rule_v2" "application" {
  for_each          = var.application_rules
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = each.value.protocol
  port_range_min    = each.value.port
  port_range_max    = each.value.port
  remote_ip_prefix  = each.value.source_cidr
  security_group_id = openstack_networking_secgroup_v2.study.id
}

resource "openstack_networking_port_v2" "node" {
  for_each           = local.nodes
  name               = "${local.name}-${each.key}"
  network_id         = openstack_networking_network_v2.study.id
  admin_state_up     = true
  security_group_ids = [openstack_networking_secgroup_v2.study.id]
  fixed_ip {
    subnet_id  = openstack_networking_subnet_v2.study.id
    ip_address = each.value.ip
  }
}

resource "openstack_compute_instance_v2" "node" {
  for_each     = local.nodes
  name         = "${local.name}-${each.key}"
  image_id     = var.image_id
  flavor_id    = openstack_compute_flavor_v2.study[each.value.flavor].id
  key_pair     = openstack_compute_keypair_v2.study.name
  config_drive = true
  user_data = templatefile("${path.module}/../azure/cloud-init.yaml.tftpl", {
    hostname = "${local.name}-${each.key}", role = each.value.role, scenario = var.scenario
  })
  network {
    port = openstack_networking_port_v2.node[each.key].id
  }
  metadata   = { project = "eirvah-paper1", scenario = var.scenario, role = each.value.role }
  depends_on = [openstack_networking_router_interface_v2.study, openstack_networking_secgroup_rule_v2.egress, openstack_compute_flavor_access_v2.study]
}

# Addresses from the lab external pool, not automatically Azure-routable/public IPs.
resource "openstack_networking_floatingip_v2" "node" {
  for_each = local.nodes
  pool     = var.external_network_name
}

resource "openstack_networking_floatingip_associate_v2" "node" {
  for_each    = local.nodes
  floating_ip = openstack_networking_floatingip_v2.node[each.key].address
  port_id     = openstack_networking_port_v2.node[each.key].id
  depends_on  = [openstack_networking_router_interface_v2.study]
}

output "inventory" {
  value = { for name, node in local.nodes : name => {
    role            = node.role, private_ip = node.ip,
    lab_floating_ip = openstack_networking_floatingip_v2.node[name].address
  } }
}

output "readiness" {
  value = "Guest definitions only. OpenStack KVM, external pool, protected Azure-to-guest routing and k3s installation require separate verification."
}
