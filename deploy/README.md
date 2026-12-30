# deploy

- `docker/`: the runtime image (`Dockerfile`; the binary comes from `scripts/build-linux-binary.sh`).
- `k8s/base`: control plane (Deployment, Service, PDB), agents (StatefulSet), NetworkPolicy.
- `k8s/overlays/kind`: a throwaway cluster with an S3-compatible store; copy it for your environment and point `tributary-control-store` at your bucket.
- `k8s/test.sh`: end to end on kind (`make test-k8s`).

Required Secrets and the design are described in [operations](../docs/operations.md#kubernetes).
