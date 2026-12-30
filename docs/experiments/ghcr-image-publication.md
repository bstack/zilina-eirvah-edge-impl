# D3 application image publication

The experimental application image was rebuilt from the reviewed authentication timing fix and published to GitHub Container Registry on 30 December 2026. No Azure resource or application deployment was performed.

| Item | Recorded value |
| --- | --- |
| Application source | `1ae657b63aa1d91e0e2502a884360769e087959d` |
| Platform | `linux/amd64` |
| Immutable image | `ghcr.io/bstack/zilina-eirvah-edge-impl@sha256:38939d17ec343ee251dfe1036a20cde2cd0561e3432c5145be97204589f14d57` |
| Version tag | `ghcr.io/bstack/zilina-eirvah-edge-impl:sha-1ae657b63aa1d91e0e2502a884360769e087959d` |
| Python base | `docker.io/library/python:3.12-slim@sha256:c0f2c86bffc717a7b42cb53ff6022ff5f51f25f355ef496fca4b06b316e78fcd` |
| Publication | [Successful GitHub Actions run](https://github.com/bstack/zilina-eirvah-edge-impl/actions/runs/52748401897) |
| Image catalogue | `C:/research-private/eirvah/d3/images.json` |
| Catalogue/build provenance | `C:/research-private/eirvah/d3/images.provenance.json` |

The catalogue contains all eight required entries. Our application is hosted on GHCR; NATS, its exporter, RabbitMQ, Mosquitto, Prometheus, Grafana and kube-state-metrics retain their existing upstream registries. Their existing repository tags were resolved to sha256 digests, including linux/amd64 platform checks. This task did not upgrade the broker/monitor version selections. The example catalogue intentionally retains placeholders; use the actual private catalogue for the pilot.

## Checks completed

- GitHub Actions build from a tracked-source archive, the recorded Python base digest and `uv.lock`; no local rebuild was substituted for the published artifact.
- Local and GitHub-runner smoke checks for all 15 service entrypoints and native S7 support, with container networking disabled. Local verification also matched all 158 archived runtime source/lock files to exact bytes in the published image and checked its OCI source-revision label.
- Successful GHCR publication with source, lock-file and Dockerfile provenance retained.
- Anonymous full pull of the published digest using an empty Docker credential configuration, followed by the same offline smoke check on that exact image. No GHCR pull secret is needed for this published image. The private catalogue now selects its fixed digest; the previous catalogue/provenance pair was preserved under `C:/research-private/eirvah/d3/image-catalogue-history/`.
- Authentication clock checks executed inside the exact published image with container networking disabled: 3 ms and 10 ms offsets pass after bounded catch-up; excessive offset and altered-payload cases are refused. This is an offline image check, not Azure qualification.
- Offline D3 rendering with the actual catalogue: 18 edge and 10 cloud Deployments; every container uses a catalogue digest. No Kubernetes API request or manifest apply was made.

Raw local records are under `results/image-publication/1ae657b/` and are excluded from Git. The private provenance records the seven upstream references and resolution time. The seven upstream image references were retained unchanged, with their original resolution timestamps. Registry access from actual Azure nodes and deployment qualification of this revision remain rehearsal checks. The published digest is the experiment artifact; a later rebuild is not assumed to produce identical bytes.

The previous `dbfe2fe` publication remains available at `ghcr.io/bstack/zilina-eirvah-edge-impl@sha256:e5994c9a5d5ec399dd0be0f65d4ab6c42dc68ce5b018c2aca050e265d66f9a66`. Its private catalogue and provenance were preserved before this update; the seven upstream references were retained unchanged.

## Publishing another application revision

Use the manually dispatched [publication workflow](../../.github/workflows/publish-study-image.yml), selecting a full reviewed source SHA and an explicit Python 3.12 linux/amd64 base digest. It builds from tracked source only, checks runtime imports/native support before publication, uses temporary GitHub credentials and refuses to overwrite an existing source tag. Actions are pinned to commit SHAs. It has no automatic push trigger and contains no Azure deployment steps.

Record the new published digest and refresh the private catalogue/provenance before a new experimental revision. Driver/bootstrap tooling is installed from its own recorded repository checkout, not from this multi-service application image.

See the [D3 pilot runbook](d3-pilot-runbook.md) for the remaining subscription, VM, protected-network and deployment steps.
