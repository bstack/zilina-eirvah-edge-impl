#!/bin/bash
set -euo pipefail
set +x
source /etc/kolla/admin-openrc.sh
export OS_CACERT=/etc/kolla/certificates/ca/root.crt
export PATH=/opt/eirvah/kolla/bin:$PATH
sha=${EIRVAH_IMAGE_SHA256:?}
name="eirvah-ubuntu-24.04-${sha:0:12}"
if ! openstack image show "$name" >/dev/null 2>&1; then
    openstack image create --disk-format qcow2 --container-format bare --private --property "eirvah_source_sha256=$sha" --file "/var/lib/docker/eirvah-images/$sha.qcow2" "$name" >/dev/null
fi
openstack image show "$name" -f json > /var/lib/eirvah-bootstrap/openstack-guest-image.json
export EIRVAH_PROJECT_ID
EIRVAH_PROJECT_ID=$(openstack token issue -c project_id -f value)
python3 - <<'PY'
import json,os
from pathlib import Path
root=Path('/var/lib/eirvah-bootstrap')
image=json.loads((root/'openstack-guest-image.json').read_text())
assert image['status']=='active'
assert image['properties']['eirvah_source_sha256']==os.environ['EIRVAH_IMAGE_SHA256']
network=json.loads((root/'openstack-external-network.json').read_text())
values={'scenario':os.environ['EIRVAH_SCENARIO'],'project_id':os.environ['EIRVAH_PROJECT_ID'],'image_id':image['id'],'external_network_id':network['id'],'external_network_name':network['name'],'management_ipv4_cidr':'10.90.0.1/32','dns_nameservers':['1.1.1.1']}
# SSH ProxyJump from the parent reaches guest floating IPs from its 10.90.0.1 address.
# Direct external orchestration/overlay routing is a separate stage and may change this source.
(root/'private-terraform-values.json').write_text(json.dumps(values,indent=2)+'\n')
PY
