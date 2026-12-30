# thin-agent

The [fleet-sync](../fleet-sync/README.md) flow with an outbound-only agent. The agent's release file sets `runtime.gateway` (a WebSocket URL, the tenant) and `runtime.services.profile: thin_worker`; its config names no peer. It dials one WebSocket session to the leader and everything rides on it: enrollment, heartbeat, config grant, the cache and the restart from cache.

```
bash examples/thin-agent/test.sh
```

Shows (with JWT authentication on, a token from `tributary gateway-token`, and a worker with a foreign token turned away): agents behind a firewall or NAT need no inbound route and no peer address, only a gateway URL in the release file. See [operations](../../docs/operations.md) and the PlexSpaces WebSocket documentation for the gateway options (token file, reconnect backoff, metrics reporting).
