# WeCom Channel CLI 0.8.0

A trusted operator can upload a temporary image or file with `media upload`.
Use the returned `data.media_id` on `post` or `reply` with either `propose`
or `create`. One message can include up to eight images in display order.
Inline file references, member mentions, everyone notifications and feedback
IDs are also supported. See the [image and file examples](../README.md#send-an-image-or-inline-file).

Install the CLI with `npm install -g @angelmsger/wecom-channel-cli@0.8.0`.
Upgrade the broker and operator CLI together, then restart the existing
broker or `serve` process to load the new binary. Keep its profile, policy
and proposal ledger. Older reviewers can approve existing plain-text proposals.
Rich proposals require a reviewer that displays their attachments and notifications.
After the ledger contains a rich proposal or the new feedback metadata, v0.7.1
cannot open it. Keep the ledger intact and use v0.8.0 or a compatible newer broker
when recovering pending or uncertain sends.

Run `wecom-channel-cli skill install` and reload the agent context to load
companion Skill 0.1.20. `wecom-channel-cli skill status` reports whether the
installed, embedded and loaded versions match.
