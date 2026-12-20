variable "scenario" {
  type = string
  validation {
    condition     = contains(["D1", "D2"], var.scenario)
    error_message = "Private guests exist only in D1 and D2. D3 must not use this root."
  }
}
variable "prefix" {
  type    = string
  default = "eirvah"
}
variable "ssh_public_key" {
  type = string
  validation {
    condition     = startswith(trimspace(var.ssh_public_key), "ssh-rsa ")
    error_message = "Use the existing RSA public key, never private-key material."
  }
}
variable "image_id" {
  description = "UUID of an explicitly uploaded/versioned Ubuntu 24.04 cloud image in this OpenStack."
  type        = string
}
variable "external_network_id" {
  description = "UUID of the external network already configured by the OpenStack bootstrap."
  type        = string
}
variable "external_network_name" {
  description = "Name of that same external network, used for its floating-IP pool."
  type        = string
}
variable "management_ipv4_cidr" {
  description = "Actual /32 source seen by the guest after the protected routing/NAT design, not an assumed Azure driver address."
  type        = string
  validation {
    condition     = can(cidrnetmask(var.management_ipv4_cidr)) && endswith(var.management_ipv4_cidr, "/32")
    error_message = "Use one verified management IPv4 /32."
  }
}
variable "worker_vcpu" {
  description = "Private-cluster worker vCPUs; the reduced baseline is 2. OpenStack host sizing is independent."
  type        = number
  default     = 2
  validation {
    condition     = contains([2, 4], var.worker_vcpu)
    error_message = "Use 2 vCPU for the reduced baseline, or explicitly revise to 4."
  }
}
variable "worker_ram_mib" {
  description = "Private-cluster worker RAM; the reduced baseline is 8192 MiB (8 GiB)."
  type        = number
  default     = 8192
  validation {
    condition     = contains([8192, 16384], var.worker_ram_mib)
    error_message = "Use 8192 MiB for the reduced baseline, or explicitly revise to 16384."
  }
}
variable "dns_nameservers" {
  description = "Explicit DNS servers reachable through the configured OpenStack external route."
  type        = list(string)
}
variable "application_rules" {
  description = "Additional guest ingress after the protected broker route is selected; empty by default."
  type        = map(object({ source_cidr = string, protocol = string, port = number }))
  default     = {}
  validation {
    condition = alltrue([for r in values(var.application_rules) :
      can(cidrnetmask(r.source_cidr)) && r.source_cidr != "0.0.0.0/0" &&
      contains(["tcp", "udp"], r.protocol) && r.port >= 1 && r.port <= 65535 && floor(r.port) == r.port
    ])
    error_message = "Use explicit IPv4 source CIDRs and valid individual TCP/UDP ports."
  }
}

variable "project_id" {
  description = "Authenticated research project's UUID; grants it access to the private flavors."
  type        = string
}
