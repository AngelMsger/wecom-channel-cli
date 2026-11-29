# WeCom Channel CLI 0.7.0

Operators can inspect each pending proposal in a terminal and approve, reject or skip it. Scripted approval also accepts a unique proposal ID prefix with an optional exact digest.

Single-profile operators can enable direct publication per channel. Direct posts, replies and reactions require explicit confirmation and use the same durable send ledger as reviewed proposals. Use a stable caller-chosen key when retrying scripted operations. Reconcile uncertain writes before sending again.

## Upgrade from 0.6.1

```sh
npm install -g @angelmsger/wecom-channel-cli@0.7.0
wecom-channel-cli version
wecom-channel-cli skill install
```

Reload companion Skill 0.1.19 in the agent. Start an operator terminal and run `wecom-channel-cli proposal review` to use the existing proposal workflow. The [command guide](command-design.md) covers per-channel configuration.
