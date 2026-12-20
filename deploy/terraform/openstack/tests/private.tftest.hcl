mock_provider "openstack" {}
variables {
  project_id            = "00000000-0000-0000-0000-000000000003"
  scenario              = "D1"
  ssh_public_key        = "ssh-rsa AAAATEST"
  image_id              = "00000000-0000-0000-0000-000000000001"
  external_network_id   = "00000000-0000-0000-0000-000000000002"
  external_network_name = "lab-external"
  management_ipv4_cidr  = "10.90.0.1/32"
  dns_nameservers       = ["10.90.0.1"]
}
run "private_guests" {
  command = plan
  assert {
    condition     = length(openstack_compute_instance_v2.node) == 3 && openstack_compute_flavor_v2.study["worker"].vcpus == 2 && openstack_compute_flavor_v2.study["worker"].ram == 8192
    error_message = "Private cluster must have three guests with the reduced 2-vCPU/8-GiB worker allocation."
  }
  assert {
    condition     = openstack_networking_secgroup_v2.study.delete_default_rules && openstack_networking_secgroup_rule_v2.management.port_range_min == 22 && length(openstack_networking_secgroup_rule_v2.application) == 0
    error_message = "Do not inherit open ingress or add unselected application routes."
  }
}
run "reject_public_scenario" {
  command = plan
  variables { scenario = "D3" }
  expect_failures = [var.scenario]
}
