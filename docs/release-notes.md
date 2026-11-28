# WeCom Channel CLI 0.6.1

This patch fixes alert delivery for standalone systemd relay listeners.

- A listener check records the incident together with the notification it owes.
  If the process stops between writes, the next check finishes that publication.
- Manual and service drains share an outbox lock. A failed stdout write leaves
  the JSON batch queued. The notification service waits 30 seconds before
  retrying a failed handler and allows each handler its full deadline.
- Slow polling cycles and long-running webhook requests get their configured
  time to finish. Hard-failure delays retain their fractional seconds.

## Upgrade from 0.6.0

Install the CLI and reload companion Skill 0.1.18.

```sh
npm install -g @angelmsger/wecom-channel-cli@0.6.1
wecom-channel-cli version
wecom-channel-cli skill install
```

On systemd hosts, install the matching notify service and path templates and
run `systemctl daemon-reload`. Restart a previously failed notify path unit to
resume queued work. Keep the existing probe state file and outbox together.
Delivery across a receiver-side crash is at least once. A handler can use the
event ID to suppress repeat external actions. Consult receiver logs to
reconcile any notifications already removed by an interrupted 0.6.0 drain.

[Deployment guide](security.md) · [Listener monitoring](watching.md#monitor-each-expected-listener)
