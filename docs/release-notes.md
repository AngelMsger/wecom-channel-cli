# WeCom Channel CLI 0.8.2

Upgrade the CLI to pick up Linux/Unix credential store fallback via `agent-cli-kit v0.10.0`:

```sh
npm install -g @angelmsger/wecom-channel-cli@0.8.2
wecom-channel-cli skill install
```

On Linux and Unix hosts (including WSL and headless servers) without an active
Freedesktop Secret Service daemon or `login`/`default` collection, `connect`
and `auth logout` now fall back cleanly to the `0600` credentials file without
spawning `dbus-launch`. Configured but unreachable D-Bus sessions and denied
Secret Service access continue to fail closed.

The bundled companion Skill remains version 0.1.21. Run `wecom-channel-cli skill status`
to verify alignment. The [0.8.1 notes](https://github.com/AngelMsger/wecom-channel-cli/blob/v0.8.1/docs/release-notes.md)
cover the one-step Skill refresh installer.
