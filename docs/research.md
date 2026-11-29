# WeCom channel API research

Checked on 2026-10-25. The implementation is based on official developer
documentation and the official CLI source, not guessed endpoints. Private
credentials and real channel content were not inspected.

## Authentication and reuse decision

The official CLI source at commit
[`55785fa0a5c922279533a5b5a836b44b56f65ce7`](https://github.com/WecomTeam/wecom-cli/tree/55785fa0a5c922279533a5b5a836b44b56f65ce7)
has these relevant boundaries:

| Component | Evidence | Implication |
| --- | --- | --- |
| Authentication bootstrap | [auth/bootstrap.rs](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/crates/wecom-cli/src/auth/bootstrap.rs) | Uses `/cgi-bin/aibot/cli/get_cli_config`, returns a gateway Bearer token; signing is SHA-256 of Secret + bot ID + decimal seconds + nonce |
| Credential ownership | [auth/types.rs](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/crates/wecom-cli/src/auth/types.rs), [auth/store.rs](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/crates/wecom-cli/src/auth/store.rs) | Bot credentials and token belong to the official CLI's private encrypted store |
| Binary vs libraries | [wecom-cli/Cargo.toml](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/crates/wecom-cli/Cargo.toml) | Auth is in the binary crate; `wecom` and `wecom-transport` are separate Rust libraries |
| Gateway envelopes | [transport/catalog.rs](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/crates/wecom-cli/src/transport/catalog.rs) | Gateway discovery/envelope behavior is not the channel HTTP schema |
| License | [MIT license](https://github.com/WecomTeam/wecom-cli/blob/55785fa0a5c922279533a5b5a836b44b56f65ce7/LICENSE) | Reuse is legally possible with attribution, but does not solve the protocol or privilege boundary |

The [channel token API](https://developer.work.weixin.qq.com/document/path/101910)
uses `/cgi-bin/aibot/get_token`, the same signing formula, and a one-day
`access_token` passed in query parameters. There is no documented guarantee
that the gateway token is interchangeable. The broker obtains and caches the
channel token in memory, renewing before expiry; a rejected token is discarded
without replaying the failed operation. The next separately initiated request
can acquire a fresh one.

Decision: use the workspace's maintained Go `agent-cli-kit` for generic
transport, output, errors and argv handling. Implement the small documented
channel protocol in Go. Do not vendor private Rust auth modules, parse encrypted
official credential files, scrape an exported Secret, or shell out to the
official CLI on behalf of a channel message. Revisit supported credential
delegation if Tencent publishes a stable API for it.

### Coexistence with an existing official CLI

Rechecked the official CLI's authentication source and
[command reference](https://github.com/WecomTeam/wecom-cli/blob/main/docs/cli-reference.md)
on 2026-10-26. Its supported login methods are QR binding and manual bot ID/Secret
entry. `auth show` displays authorization status and bot ID; it is not a supported
Secret export or channel-API credential delegation interface. A remembered login
method is not required to preserve the existing installation.

Keep the following checks separate:

| Check | What it establishes | What it does not establish |
| --- | --- | --- |
| Existing official CLI login | The CLI has its own authorization configuration | Channel API access, callback configuration, or shared-token compatibility |
| Broker `auth check` and bounded channel discovery | Channel API access for the supplied bot at that time | Callback delivery, complete watch coverage, or production isolation |
| Authenticated callback challenge and observed test event | The configured callback route works for that bot/event | Isolation of the worker or delivery of every event |

The separate `get_cli_config` and `get_token` endpoints do not document a guarantee
that credential issuance or refresh for the same bot cannot affect another
consumer. Do not claim coexistence is verified from endpoint names alone.
For first live verification, use a dedicated API-enabled test bot in a designated
test channel with the required grayscale access. This avoids changing the bot
already used by the official CLI. Keep the test broker read-only initially.

For an intentional shared-bot deployment, inventory its existing integrations
and connection configuration first, obtain the existing Secret through the
operator's supported management path, and verify both consumers before and after
channel access. If the Secret is unavailable, do not decrypt the CLI store, reset
the bot, or rerun `auth init` as a recovery shortcut. Use a separate test bot or
wait for a supported delegation mechanism. Coordinate any callback setup with
the existing receiver; this connector does not automatically install callback
fan-out or take over an active connection. A read-only HTTP check does not test
`event watch`; the latter needs a complete polling baseline and later changes,
or verified callback delivery, depending on operator policy.

### Polling feasibility

The [all-content API](https://developer.work.weixin.qq.com/document/path/101922)
was rechecked on 2026-10-26 (displayed update: 2026-10-19). It exposes paginated
posts per channel and replies per post, plus exact-ID reads. Page size is at most
50. Ordering is by creation time; there is no documented channel-wide change
cursor or modification-time feed. Replies therefore require visiting the posts,
including old posts, to find recent replies.

`is_modified`, `modify_time` and `is_recalled`, together with curated content,
permit snapshot comparison. Creator identity does not establish the actor who
performed a later edit. Missing records and intermediate changes cannot be
reconstructed as authoritative deletion/change events. The connector exposes
these observations through the same watch interface, with explicit provenance,
bounded full snapshots, persistent deduplication and no callback requirement.

## Connection mode and access

The [overview](https://developer.work.weixin.qq.com/document/path/101906)
describes channel rollout from version 5.0.12. As checked on 2026-11-29, it
documents both URL callbacks and long connections. It distinguishes three bot permission levels:
read all and proactively send; read all and reply only when mentioned; and
read/reply only when mentioned. Do not confuse `TopicInfo.permission`
(public/private channel) with the bot's capabilities. The CLI enforces its own
narrower operator policy; WeCom remains the final authority on API access.

[URL callbacks](https://developer.work.weixin.qq.com/document/path/101908)
require a publicly reachable address. Connection modes are mutually exclusive;
changing them invalidates the existing mode. The connector never changes this
configuration itself. Existing group-channel compatibility can cause duplicate
responses; the operator must coordinate it using the documented
[stop-sync operation](https://developer.work.weixin.qq.com/document/path/101948),
which this version deliberately does not expose.

## Endpoint coverage

All implemented requests are fixed HTTPS POSTs on `qyapi.weixin.qq.com`, under
`/cgi-bin/aibot/`. There is no arbitrary URL, path, method or request-body command.

| Official documentation | Endpoint suffix | Support |
| --- | --- | --- |
| [Token](https://developer.work.weixin.qq.com/document/path/101910) | `get_token` | Memory cache in the broker or trusted operator client |
| [Channel information](https://developer.work.weixin.qq.com/document/path/101925) | `topic/get_topic_list`, `topic/get_topic_member_list` | Discovery, one bounded page; agent channel list is restricted to configured IDs |
| [Mention content](https://developer.work.weixin.qq.com/document/path/101913) / [all content](https://developer.work.weixin.qq.com/document/path/101922) | `topic/get_post_list`, `topic/get_reply_list` | Exact reads and bounded listing; attachment credentials removed |
| [Search](https://developer.work.weixin.qq.com/document/path/101923) | `topic/search`, `topic/get_search_result` | Two-step search scoped to one allowed channel; job ID is discoverable from matching channels |
| [Mention replies](https://developer.work.weixin.qq.com/document/path/101915) / [proactive content](https://developer.work.weixin.qq.com/document/path/101924) | `topic/send_post`, `topic/send_reply` | Markdown, ordered images, inline files, member/everyone mentions and feedback IDs for proposals and direct writes |
| [Events](https://developer.work.weixin.qq.com/document/path/101918) | Callback JSON | Seven documented kinds recognized; mentions remain human-allowlisted, while explicit observe_all permits post/reply observations from humans and other bots; this bot is always excluded |
| [Crypto](https://developer.work.weixin.qq.com/document/path/101909) / [algorithm](https://developer.work.weixin.qq.com/document/path/101778) | GET verification and encrypted POST | SHA-1 sorted signature, AES-256-CBC, PKCS#7 block size 32, empty receive ID for self-built bots |
| [Temporary media](https://developer.work.weixin.qq.com/document/path/101917) | `upload_media_init/chunk/finish` | Operator-only temporary upload for image, file, voice and video |
| [Forwarded chat records](https://developer.work.weixin.qq.com/document/path/101959) | Chat-record reads | Deferred; no automatic expansion |
| [Mention reactions](https://developer.work.weixin.qq.com/document/path/101915) / [proactive reactions](https://developer.work.weixin.qq.com/document/path/101924) | `topic/post_emoji` | Operator-approved native add/remove on posts or replies; bounded reaction reads through content APIs |

The maximum exposed page size is deliberately smaller than the upstream maximum
where useful: 50 for remote reads, 20 for search results, and 100 for local inbox
or proposal pages. Agent channel discovery is bound to exactly one channel per context.

## Channel capability audit — 2026-11-29

The [long-connection send specification](https://developer.work.weixin.qq.com/document/path/101967)
wraps data in command frames. The CLI uses the HTTP schemas documented in the
table above. Proactive posts, proactive replies and replies to authenticated
mentions accept the same content fields. The send endpoints take image IDs in
`image_list`, file IDs in `inline_file_list`, and human member IDs in
`inline_mention_list`. All three lists are limited to eight entries each.
The feedback callback carries the caller's ID and optional negative-feedback
reasons. The read APIs return temporary download credentials for attachments.
The CLI exposes the image count, filenames and mention identities.

The upload overview mentions 4 MB chunks and its walkthrough mentions
multipart. The chunk endpoint's parameter table specifies JSON
`base64_data` and 512 KiB before encoding. The implementation follows that
table, sends ordered chunks and supplies the optional MD5 for assembly.
Sessions expire after 30 minutes, completed media after three days. The upload
endpoint accepts voice and video. Channel post and reply schemas only define
image and file reference fields.

Separate documented capabilities remain outside this connector's HTTPS send
path: long-connection transport, [expanding forwarded chat records](https://developer.work.weixin.qq.com/document/path/101959),
and [stopping group-channel synchronization](https://developer.work.weixin.qq.com/document/path/101948).
The last operation changes bot integration settings. API inventory and local
mock verification do not establish tenant-specific access.

## Documentation ambiguities handled conservatively

- `post_emoji` appears in both the mention-response and proactive-content
  documentation, rechecked on 2026-10-26. The 24-hour mention rule is not a global
  prohibition on proactive reactions. The connector defaults to exact mention
  scope and exposes a separate explicit channel scope for operator-verified
  proactive permissions; `read_all` alone is not that permission.
- Native reaction success has `errcode: 0` without a new resource ID. The proposal
  records the target/type/action and an acknowledged status; reconciliation reads
  the bot's membership from the target's `emoji_list`, never a fabricated ID.

- Mention-only content is available within 24 hours. The broker checks the
  triggering event age before context reads and reply approvals.
- Examples use both `creator` and `creator_info`, and both `aibotid` and `botid`.
  The curated model retains these variants without treating a display name as
  identity or authority.
- Channel time filtering does not clearly specify inclusive/exclusive edges.
  Post/reply listings apply `[from,to)` locally as well as sending the bounds;
  this cannot recover records omitted upstream. Search summaries have no times,
  so their time restriction is server-native and cannot be independently checked
  without fetching the complete messages. Do not claim exact history coverage
  from search results.
- The official AES-key example is not canonical Base64. Ordinary key decoding
  is required for compatibility; ciphertext is strictly decoded. An independent
  known-answer test uses the official encrypted sample.
- No remote idempotency key is documented for sending posts/replies. Local
  at-most-once attempt tracking prevents automatic replay in one retained
  broker ledger; it does not establish remote exactly-once delivery.


## Grok Bot routine webhook review — 2026-11-12

Reviewed the official [Cursor routine documentation](https://cursor.com/help/grok-bot/routines.md),
[xAI skills, routines and automations](https://docs.x.ai/grok-bot/skills-routines-and-automations),
and [Cursor work/computer guide](https://cursor.com/docs/grok-bot/work.md).
The routine's Webhook panel supplies its URL and sender key. POST JSON with
`Authorization: Bearer <sender key>`; the JSON accompanies the routine instructions.
**HTTP 200 means accepted and a run started, not completed.** The documentation
says other responses mean no run started. It does not document a custom batch ACK,
`Idempotency-Key` deduplication, or a completion callback. Do not confuse routine
webhooks with Grok inference hooks, which are a different API.

The reviewed limits are 200 runs/hour per routine and 300/hour per account;
other jobs share these allowances. A routine test starts real work and consumes
usage. An idle routine consumes no usage. These are provider limits, not SLAs;
verify the current account limits before deployment.

The account's Bots share a cloud computer. `/workspace` is the documented home
for durable project files, but updates/recovery can rebuild the environment and
lose recent state. Persistent filesystem access is not a guarantee that a manually
started background process survives. Use the host's supported supervisor and
private persistent paths, and back up state outside a replaceable runtime.
Screens are not credential isolation. Use the host's protected secret facility
for sender keys; never include them in routine instructions or webhook payloads.

Decision: retain `explicit_ack` for idempotent receivers and add opt-in
`http_accepted` for this exact host contract. Preserve metadata payloads and
existing atomic JSON state; no SQLite dependency or ACK-only HTTP receiver is
needed. A transport error cannot establish non-acceptance, so mark it `unknown`
and stop. Bounded retries alone cannot prevent repeated paid wakeups. An operator
must establish the outcome from host run history before retrying an unknown batch.
Worker claims can suppress duplicate business processing, not prior AI startup.

The 2026-11-12 review concerned the Grok host contract. The channel capability
audit above records the subsequent WeCom documentation check. Local mocks
verified the CLI contract. No production Grok routine was invoked.
