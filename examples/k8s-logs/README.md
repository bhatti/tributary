# k8s-logs

Follows the container logs the kubelet writes (`/var/log/pods/<namespace>_<pod>_<uid>/<container>/<n>.log`, CRI format) and delivers each line as an event: partial lines are joined, the line's time is the event time, and the path says which pod and container it came from (`k8s.namespace.name`, `k8s.pod.name`, `k8s.pod.uid`, `k8s.container.name`, `k8s.container.restart_count`, plus `log.iostream`). No Kubernetes API access or RBAC is needed.

```bash
cargo build -p tributary
B=target/debug/tributary
mkdir -p /tmp/tributary-pods/shop_cart-1_uid-a/web
printf '2026-12-27T10:00:00Z stdout F hello\n' > /tmp/tributary-pods/shop_cart-1_uid-a/web/0.log
$B run --config examples/k8s-logs/config.yaml &
cat /tmp/tributary-k8s-logs.ndjson
kill -TERM %1
```

In a cluster, run it as a DaemonSet: `kubectl apply -k deploy/k8s/logs-collector` (mounts `/var/log/pods` read-only, keeps its checkpoint on the node, forwards over OTLP; edit the endpoint). Automated version: `bash examples/k8s-logs/test.sh` (also run by `make test-examples`; it validates the DaemonSet, events and metrics manifests' configs too; `metrics.yaml` sends kubelet node and pod CPU and memory to a remote-write URL). Docs: [configuration](../../docs/configuration.md#sources), [operations](../../docs/operations.md#kubernetes).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/k8s-logs/test.sh`. Its logs and outputs stay in `target/examples/k8s-logs/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/k8s-logs/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
