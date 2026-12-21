# WeCom Channel CLI 0.8.3

Upgrade the CLI to use `agent-cli-kit v0.10.1` for credential storage.

```sh
npm install -g @angelmsger/wecom-channel-cli@0.8.3
wecom-channel-cli skill install
```

Fresh headless sessions still use a private credential file without starting
D-Bus. Updates restore mode `0600`. A session sharing the config directory
cannot replace or remove a recorded keychain credential without access to
that keychain. Retry in the original user session. For older unmarked
credentials, log out or save once in the original session after upgrading.

The bundled companion Skill remains version 0.1.21. Run `wecom-channel-cli skill status`
to verify alignment. The [0.8.1 notes](https://github.com/AngelMsger/wecom-channel-cli/blob/v0.8.1/docs/release-notes.md)
cover the one-step Skill refresh installer.
