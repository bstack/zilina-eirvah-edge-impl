variable "subscription_id" {
  description = "Explicit personal research subscription; never infer the Azure CLI default."
  type        = string
  validation {
    condition     = can(regex("^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$", var.subscription_id))
    error_message = "Set the research subscription UUID explicitly."
  }
}

variable "scenario" {
  description = "D1 private+edge, D2 hybrid+edge, D3 public+edge."
  type        = string
  validation {
    condition     = contains(["D1", "D2", "D3"], var.scenario)
    error_message = "scenario must be D1, D2 or D3."
  }
}

variable "prefix" {
  description = "Short unique name for this disposable research session."
  type        = string
  default     = "eirvah"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,15}$", var.prefix))
    error_message = "Use 3-16 lowercase letters, numbers or hyphens, starting with a letter."
  }
}

variable "location" {
  description = "Explicit region override; D3 defaults to Sweden Central, while D1/D2 retain their unverified North Europe planning selection."
  type        = string
  default     = null
}

variable "admin_username" {
  type    = string
  default = "researcher"
}

variable "ssh_public_key" {
  description = "Existing RSA SSH public key text, not a path or private key."
  type        = string
  validation {
    condition     = can(regex("^ssh-rsa [A-Za-z0-9+/=]+( .*)?$", trimspace(var.ssh_public_key)))
    error_message = "Supply an RSA SSH public key (Azure requires at least 2048 bits)."
  }
}

variable "operator_ipv4_cidr" {
  description = "Your current public IPv4 /32; only this address can SSH to the driver."
  type        = string
  validation {
    condition     = can(cidrnetmask(var.operator_ipv4_cidr)) && endswith(var.operator_ipv4_cidr, "/32")
    error_message = "Use one IPv4 address in /32 notation, not a broad internet range."
  }
}

variable "edge_worker_size" {
  description = "Edge workers default to D2s_v6 in D3 and D2s_v5 in D1/D2 (2 vCPU/8 GiB). Record overrides before main collection."
  type        = string
  default     = null
  validation {
    condition     = var.edge_worker_size == null ? true : contains(["Standard_D4s_v5", "Standard_D2s_v5", "Standard_D2s_v6", "Standard_D4s_v6"], var.edge_worker_size)
    error_message = "Select D2s_v5 or D2s_v6 (2 vCPU/8 GiB), or D4s_v5/D4s_v6 (4 vCPU/16 GiB)."
  }
}

variable "cloud_worker_size" {
  description = "Public workers default to D4s_v6 in D3 (4 vCPU/16 GiB) and D2s_v5 in D1/D2 (2 vCPU/8 GiB). Match resources within comparisons."
  type        = string
  default     = null
  validation {
    condition     = var.cloud_worker_size == null ? true : contains(["Standard_D4s_v5", "Standard_D2s_v5", "Standard_D2s_v6", "Standard_D4s_v6"], var.cloud_worker_size)
    error_message = "Select D2s_v5 or D2s_v6 (2 vCPU/8 GiB), or D4s_v5/D4s_v6 (4 vCPU/16 GiB)."
  }
}

variable "image_version" {
  description = "Exact Canonical Ubuntu 24.04 image version from Azure image-list-versions; latest is deliberately rejected for repeatability."
  type        = string
  validation {
    condition     = can(regex("^[0-9]+[.][0-9]+[.][0-9]+$", var.image_version))
    error_message = "Set an exact Ubuntu image version, not latest; resolve it during subscription preflight."
  }
}

variable "cross_boundary_rules" {
  description = "Explicit private subnet routes to permit after application/TLS design. Names are unique; rules target an active destination group. No cross-group application access by default."
  type = map(object({
    source      = string
    destination = string
    protocol    = string
    ports       = list(string)
  }))
  default = {}
  validation {
    condition = alltrue([for r in values(var.cross_boundary_rules) :
      contains(["edge", "cloud", "openstack", "driver"], r.source) &&
      contains(["edge", "cloud", "openstack", "driver"], r.destination) &&
      r.source != r.destination && contains(["Tcp", "Udp"], r.protocol) &&
      length(r.ports) > 0 && alltrue([for p in r.ports : can(regex("^[0-9]+(-[0-9]+)?$", p))])
    ])
    error_message = "Use distinct known source/destination groups, Tcp/Udp and explicit port numbers/ranges."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}

variable "enable_protected_overlay" {
  description = "Allow only the selected VM peers to reach the driver's WireGuard UDP endpoint. Broker/API ports remain private."
  type        = bool
  default     = false
}
