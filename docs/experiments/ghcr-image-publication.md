# D3 application image publication

The experimental application image has been built and published to GitHub Container Registry. No Azure resource or application deployment was performed.

| Item | Recorded value |
| --- | --- |
| Application source | `b96c719db3936348fd43816b8b0814e40e9126f4` |
| Platform | `linux/amd64` |
| Immutable image | `ghcr.io/bstack/zilina-eirvah-edge-impl@sha256:002e20eb742d1d5a1af156321f674257248757807f845b5e2039ba2557506bb6` |
| Version tag | `ghcr.io/bstack/zilina-eirvah-edge-impl:sha-b96c719db3936348fd43816b8b0814e40e9126f4` |
| Python base | `docker.io/library/python:3.12-slim@sha256:c0f2c86bffc717a7b42cb53ff6022ff5f51f25f355ef496fca4b06b316e78fcd` |
| Publication | [Successful GitHub Actions run](https://github.com/bstack/zilina-eirvah-edge-impl/actions/runs/51566805797) |
| Image catalogue | `C:/research-private/eirvah/d3/images.json` |
| Catalogue/build provenance | `C:/research-private/eirvah/d3/images.provenance.json` |

The catalogue contains all eight required entries. Our application is hosted on GHCR; NATS, its exporter, RabbitMQ, Mosquitto, Prometheus, Grafana and kube-state-metrics retain their existing upstream registries. Their existing repository tags were resolved to sha256 digests, including linux/amd64 platform checks. This task did not upgrade the broker/monitor version selections. The example catalogue intentionally retains placeholders; use the actual private catalogue for the pilot.

## Checks completed

- Local build from a tracked-source archive, the recorded Python base digest and `uv.lock`.
- Local and GitHub-runner smoke checks for all 15 service entrypoints and native S7 support, with container networking disabled.
- Successful GHCR publication with source, lock-file and Dockerfile provenance retained.
- Anonymous full pull of the published digest using an empty Docker credential configuration, followed by the same offline smoke check on that exact image. No GHCR pull secret is needed for this published image.
- Offline D3 rendering with the actual catalogue: 18 edge and 10 cloud Deployments; every container uses a catalogue digest. No Kubernetes API request or manifest apply was made.

Raw local records are under `results/image-publication/b96c719/` and are excluded from Git. The private provenance records the seven upstream references and resolution time. Registry access from actual Azure nodes remains a pilot check. The published digest is the experiment artifact; a later rebuild is not assumed to produce identical bytes.

## Publishing another application revision

Use the manually dispatched [publication workflow](../../.github/workflows/publish-study-image.yml), selecting a full reviewed source SHA and an explicit Python 3.12 linux/amd64 base digest. It builds from tracked source only, checks runtime imports/native support before publication, uses temporary GitHub credentials and refuses to overwrite an existing source tag. Actions are pinned to commit SHAs. It has no automatic push trigger and contains no Azure deployment steps.

Record the new published digest and refresh the private catalogue/provenance before a new experimental revision. Driver/bootstrap tooling is installed from its own recorded repository checkout, not from this multi-service application image.

See the [D3 pilot runbook](d3-pilot-runbook.md) for the remaining subscription, VM, protected-network and deployment steps.
