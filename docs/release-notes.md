# WeCom Channel CLI 0.6.0

This release adds a unified single-profile workflow (`connect`, `listen`,
`serve`, `status`, `auth logout`), resilient cross-region transport with
explicit proxy support, and Go-native host relay supervision (`relay check` and
`relay notify`) with edge-triggered alerting and FIFO outbox delivery.

## What changes for operators

- **Unified single-profile workflow**: Single-operator, container, and Grok
  routine deployments can authenticate with `connect --bot-id`, stream events
  in the foreground with `listen`, or run a consolidated self-healing daemon
  with `serve` (concurrent polling, local CLI sockets, synced contexts, live
  `status.json`, and optional webhook delivery). Check real liveness with
  `status --check` and remove saved credentials with `auth logout`.
- **Cross-region resilience and explicit proxies**: Read-only WeCom API calls
  now retry transient network errors with idle-connection eviction, a 45s
  default timeout, transparent expired-token refresh, and optional explicit
  `http`/`https`/`socks5`/`socks5h` proxy configuration (ambient proxy
  environment variables are still never inherited). Broker scan timeouts
  classify as retryable `SCAN_TIMEOUT`, dead Unix sockets are cleaned up safely
  on bind, and operational tuning edits no longer invalidate watch or relay
  bindings.
- **Go-native host relay alerting**: `relay check` and `relay notify` replace
  `deploy/check-listener.py` for standalone systemd relay deployments,
  providing a configurable 10-minute default freshness threshold
  (`--freshness-threshold`), independent immediate hard failures
  (`service_missing`, `relay_down`, active `broker_unavailable`, `blocked`,
  delivery/queue/startup failures), edge-triggered incident tracking
  (`--alert-state`), cause-verified recovery, and durable FIFO outbox delivery
  (`deploy/wecom-channel-notify-relay@.path` and `.service`).
  [Listener monitoring](watching.md#monitor-each-expected-listener)

## Upgrade

```sh
npm install -g @angelmsger/wecom-channel-cli@0.6.0
wecom-channel-cli version
wecom-channel-cli skill install
wecom-channel-cli skill status
```

Reload companion Skill 0.1.17. Existing v0.5.0 broker policies, ledgers, watch
checkpoints, and relay states remain readable; operational tuning changes no
longer trigger `WATCH_BINDING_CHANGED` or `RELAY_BINDING_CHANGED`. For
standalone systemd relay hosts, replace `deploy/check-listener.py` units with
the updated `deploy/wecom-channel-health-relay@.service` (which sets
`SuccessExitStatus=11`) and enable `deploy/wecom-channel-notify-relay@.path`
and `.service` for FIFO alert delivery. If rolling back, reconcile queued and
inflight work before restoring compatible state. [Deployment guide](security.md) ·
[Polling and recovery](watching.md) · [Issue #21](https://github.com/AngelMsger/wecom-channel-cli/issues/21) ·
[PR #22](https://github.com/AngelMsger/wecom-channel-cli/pull/22) ·
[PR #23](https://github.com/AngelMsger/wecom-channel-cli/pull/23)
