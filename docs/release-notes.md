# WeCom Channel CLI 0.8.1

Upgrade the CLI, then refresh the copies of its companion Skill used by local agent hosts.

```sh
npm install -g @angelmsger/wecom-channel-cli@0.8.1
wecom-channel-cli skill install
```

The installer replaces `wecom-channel/SKILL.md` with the bundled version,
including any edits made to that managed file. Adjacent files are preserved.
An identical copy is left in place. Use `--dry-run` to preview, or select
a destination with `--agent`, `--project` or `--dir`. Existing scripts
that pass `--overwrite` remain compatible.

Reload the agent context and run `wecom-channel-cli skill status` to verify
that it loaded companion Skill 0.1.21. This patch changes the local installer.
The [0.8.0 notes](https://github.com/AngelMsger/wecom-channel-cli/blob/v0.8.0/docs/release-notes.md)
cover broker upgrades for rich messages.
