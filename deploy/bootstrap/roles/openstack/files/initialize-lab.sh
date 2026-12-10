#!/bin/bash
# Runs on the parent only; never export admin credentials or disable TLS verification.
set -euo pipefail
set +x
source /etc/kolla/admin-openrc.sh
export OS_CACERT=/etc/kolla/certificates/ca/root.crt
export PATH=/opt/eirvah/kolla/bin:$PATH
if ! openstack network show eirvah-external >/dev/null 2>&1; then
    openstack network create --external --provider-network-type flat --provider-physical-network physnet1 eirvah-external >/dev/null
fi
if ! openstack subnet show eirvah-external-subnet >/dev/null 2>&1; then
    openstack subnet create --network eirvah-external --subnet-range 10.90.0.0/24 --gateway 10.90.0.1 --no-dhcp --allocation-pool start=10.90.0.100,end=10.90.0.199 eirvah-external-subnet >/dev/null
fi
mkdir -p /var/lib/eirvah-bootstrap
openstack network show eirvah-external -f json > /var/lib/eirvah-bootstrap/openstack-external-network.json
openstack subnet show eirvah-external-subnet -f json > /var/lib/eirvah-bootstrap/openstack-external-subnet.json
openstack hypervisor list -f json > /var/lib/eirvah-bootstrap/openstack-hypervisors.json
openstack compute service list -f json > /var/lib/eirvah-bootstrap/openstack-compute-services.json
# Assert expected values even when resources already existed.
python3 - <<'PY'
import json
from pathlib import Path
root=Path('/var/lib/eirvah-bootstrap')
n=json.loads((root/'openstack-external-network.json').read_text())
s=json.loads((root/'openstack-external-subnet.json').read_text())
assert n['provider:network_type']=='flat' and n['provider:physical_network']=='physnet1'
assert n['router:external'] is True
assert s['cidr']=='10.90.0.0/24' and s['gateway_ip']=='10.90.0.1' and s['enable_dhcp'] is False
assert s['allocation_pools']==[{'start':'10.90.0.100','end':'10.90.0.199'}]
services=json.loads((root/'openstack-compute-services.json').read_text())
compute=[x for x in services if x.get('Binary')=='nova-compute']
assert len(compute)==1 and compute[0]['State']=='up' and compute[0]['Status']=='enabled'
PY
