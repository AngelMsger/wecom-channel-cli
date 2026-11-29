# Technical design

Scope: one new connector repository. No existing CLI or kit behavior is changed.
The initial deliverable is a bounded broker-backed CLI, not an agent runtime.

## Components

The CLI's canonical resource/action tree and published compatibility paths are
defined in [command responsibilities](command-design.md). Those routes do not
change wire operation names or listener-bound authority. Client configuration,
operator policy, proposals, observation streams and relay services have distinct
state owners. Compatibility commands use the same factories and emit structured
stderr migration notices; they are excluded from generated discovery surfaces.

```mermaid
flowchart LR
  W[WeCom] -->|Signed encrypted callback| B[Credential-holding broker]
  B -->|Bounded HTTPS polling reads| W
  B -->|Fixed HTTPS APIs| W
  A[Sandboxed agent] -->|Agent Unix socket| B
  O[Trusted operator] -->|Private operator socket| B
  B --> P[Immutable policy]
  B --> L[Private event and proposal ledger]
```

`cmd` contains the executable and documentation generator. `internal/app` owns
Cobra, output and local socket requests. `internal/config` loads strict operator
policy; `internal/broker` enforces that policy and owns the HTTP/Unix listeners;
`internal/state` provides atomic durable transitions with an exclusive file lock.
`pkg/apiclient` contains typed WeCom reads, curated response models and the
shared write builder. `pkg/callback` implements the documented crypto/event
protocol. `pkg/safejson` rejects duplicate keys, excessive depth, invalid UTF-8
and trailing JSON. Generic output, errors, transport and argv correction come
from `agent-cli-kit`.

The executable itself has no supported arbitrary URL/method flag, external
command hook, media downloader, remote path handler or credential export. The
Go API client is a protocol library, not the OS security boundary: downstream
library users must enforce their own policy. In this CLI, only operator entry points
construct that client and hold the Secret: explicit `channel list --bot-id` for
setup and `broker serve` for the long-running deployment.

## Authentication and callbacks

A deployment has one configured bot identity and receives its Secret through an
operator-managed environment (or the OS credential store via `connect`). It signs
the documented token request with a cryptographically random nonce and caches the
one-day token in memory with a one-minute expiry margin. Requests are fixed HTTPS
POSTs. The transport inherits neither ambient proxy environment variables nor
redirect handling; an explicit proxy (`http`, `https`, `socks5`, `socks5h`) may
be configured per deployment or profile.

Read-only protocol POSTs (`get_token` and all `Reader` operations) are marked
with `transport.AsRead`: on transient cross-region transport failures (dial/TLS
timeouts, EOF, connection reset, 429/5xx), the client evicts idle pooled
connections (`CloseIdleConnections`) and retries up to 3 times with backoff,
performs one transparent token refresh on expired-token codes (`853004`, `42001`,
`40014`), and retries interrupted response reads once. Write requests (`Send`
and webhook deliveries) are never marked `AsRead` and keep `GetBody = nil`, so
transport retries never replay a write. Raw upstream `errmsg`, response bodies and
URL-bearing network errors are never used as diagnostics; transport failures emit
only bounded `network_reason` codes (`timeout`, `dns`, `tls`, `dial`, `eof`,
`reset`, `proxy`, `canceled`, `network`). Known authentication material is
redacted from curated read content if reflected by the service.

Operational tuning (timeouts, retry limits, poll intervals, concurrency, request
budgets, batching windows, and explicit proxy URLs) is excluded from
`Config.ScopeDigest` and `relay.Config.ConsumerDigest` so cross-region tuning
never breaks saved watch or relay bindings. `Broker.PollNow` runs bounded
concurrent reply workers (`poll_concurrency`, default 4) in-process for `listen`
and `serve` without `poll_pass` RPC staging, while `broker serve` cleans stale
unresponsive Unix sockets on startup and classifies server timeouts as retryable
`SCAN_TIMEOUT`.

Webhook signature verification precedes decryption. AES-256-CBC and SHA-1 are
protocol requirements, not newly chosen cryptographic primitives. Check the
five-minute URL timestamp window, full PKCS#7 padding, payload length and empty
receive ID. Require the decrypted bot identity to match configuration. Use the
bot identity plus `msgid` to derive the durable event ID. Only supported event types and the configured channel reach the inbox. Human
mentions require exact sender IDs. Explicit observe_all policy additionally admits
post/reply observation records from any human or bot without granting request authority. Callback
processing does no remote read, model invocation or reply.

Events receive a monotonically increasing admission sequence in the same durable
transaction. Inbox pages and `--after-sequence` use it, so a delayed callback
cannot be skipped merely because its remote creation timestamp is older than
the last processed event. Consumers retain their own bot-bound checkpoints;
the broker does not acknowledge, launch, or monitor agent jobs automatically.
Checkpoints ahead of the ledger and missing retained/policy-visible sequences
produce explicit conflicts rather than an apparently complete empty result.

Fresh callback delivery and retained event context are different windows:
callback timestamps have five-minute skew tolerance; event creation times are
at most 24 hours old and at most five minutes in the future; mention reads and
approvals are bounded by the event's 24-hour age. An event retained for audit
does not extend WeCom's permission window.

## Credential-first bootstrap

`channel list` is the sole channel listing command. An explicit `--bot-id`
selects the operator's `WECOM_CHANNEL_BOT_SECRET` environment for first-time setup.
It invokes the existing `channel.list` reader (`get_topic_list`, type 1) before any channel
policy, state directory, sockets or client contexts exist. The CLI deadline bounds
token acquisition and the single page read together. Dry-run validates and builds
the same query without reading credentials or performing I/O. Output retains the
kit list envelope, pagination notices, curated channel model and trust metadata.
Empty results carry membership/API-access recovery guidance, not an invented ID.

The explicit credential mode does not load client configuration, select a saved
context, persist credentials, change policy or expose a new socket operation.
Without `--bot-id`, the same command uses the existing broker path and enforces
its agent/operator scope. Credentials in the environment never select direct
access; failed or denied broker calls never fall back. Explicit socket/context
flags conflict with `--bot-id`. Broker-mode dry-run resolves public connection
coordinates offline and never calls the broker. Credential mode uses the same
operator credential/OS boundary as broker startup. The operator selects an
ID from the result, uses `policy example --bot-id ... --channel ...` to fill the
policy template, and provisions the deployment before configuring the client.
Missing channel IDs in client setup point back to discovery. Existing client
contexts and existing broker-based discovery retain their behavior.

## Reads and data provenance

The agent can enumerate only its context's single channel. Version 2 deployments
route authenticated callbacks by channel into separate instances of the same
broker logic. Named client contexts add expected context/bot/channel identities
to each request; the listener checks them before dispatch. Client-side selection
never grants server authority. See [context design](contexts.md). The
operator can discover joined channels even with no allowlist, then populate it.
General post/reply/member/search reads require `read_all` for the agent. A valid
mention instead grants only `event context` for that post and exact triggering
reply; it does not grant arbitrary IDs or channel traversal.

Curated models preserve content, identity variants, timestamps, recalled/edited
flags and attachment filenames/counts. They omit download URLs/cookies and
unknown upstream fields. Every external record carries a fixed trust envelope;
no field projection or raw/table mode can remove it. This helps interpretation
but does not replace the host sandbox.

All reads are one page with an explicit limit. NDJSON pagination uses the kit's
stderr notice and actual cursor. A missing pagination contract, non-advancing
cursor, malformed identity or oversized response fails instead of claiming
complete coverage. Filtering a post/reply page to zero records preserves its
upstream continuation. Search uses one allowed channel and exposes the upstream
job ID for its second step.

## Bounded watch delivery

`event watch` follows the family's streaming pattern (Jenkins build-log follow and
OpenObserve search tail): data-only stdout, cancellable requests, and retained
continuation. The channel domain adds an explicit whole-channel/thread scope, a
finite session duration/event count and a broker-bound checkpoint. Confluence's
page watch is a remote subscription, so it is intentionally not reused; the other
four siblings have no equivalent live stream to port. No sibling code changes.

The broker's event.scan scans at most 100 admitted sequences per request, then
filters post IDs and change kinds. The returned sequence advances over skipped
records, while missing/expired/inaccessible sequences fail before delivery.
Checkpoints bind a durable random ledger ID, context/bot/channel, policy and
normalized filters. A reset or rebinding cannot silently reuse a sequence.

Self exclusion is mandatory across event reads, watches and relays. Authenticated
callback actors equal to the configured bot ID are acknowledged without admission,
regardless of which client sent the message. Retained self events are filtered
while scan progress advances; absent, expired or unauthorized records still fail
as gaps. The watch binding includes the exclusion revision, so old checkpoints
and queued relay batches stop before delivery until explicitly reconciled.

The client resolves its socket once, emits NDJSON through the kit, and saves only
successful output progress. Limits are 5m/1000 events by default, up to 24h/100000;
the interval is 1s–1m, default 2s. The total context bounds all requests and waits.
A stalled downstream writer may need a host deadline. State files are private,
atomically replaced and exclusively locked. Output success is not downstream
processing acknowledgment; crash windows can replay records and downstream
processing failures require consumer-owned acknowledgments. See [watching](watching.md).

The checkpoint is local consumer state; broker read-only mode still permits
observation. The CLI's local read-only posture gates checkpoint writes, and
dry-run reads coverage without remote reads, state changes, a checkpoint or lock.
No watch sends messages or launches tools. Polling reads message content inside
the broker for comparison; it persists fingerprints and emits metadata only.

### Polling and callback adapters

The operator selects `auto`, `poll` or `callback`. Auto preserves callback intake
when configured and otherwise selects polling. `event.scan` accepts the same
scope and returns the same inbox contract for either backend. The client honors
the polling interval reported by the broker; its own interval cannot shorten it.
Backend/policy changes invalidate the existing scope-bound checkpoint.

`internal/broker/poll.go` serializes refreshes per context, rate-limits remote
reads and caches scope attempts for the minimum interval. It reads complete,
bounded post/reply snapshots using the existing `apiclient.Client.Read` path.
Whole-channel scopes discover all posts; selected scopes read only their exact
posts. Creation-time pagination cannot serve as a change cursor, so old posts
and replies are revisited. The request and record budgets fail explicitly when
the snapshot is too large. Retained inbox pages can drain without remote I/O.

`internal/state/poll.go` atomically commits scope baselines, resource fingerprints
and derived events in the existing ledger transaction. Durable whole-channel
relays request sliced pagination. A broker-owned staging record holds the
policy, scope, revision, fixed creation cutoff, reserved request count, rate
window, continuation cursor and metadata-only observations. The poll gate covers
one slice. A competing commit that changes indexed resources or establishes
coverage invalidates older staged observations. The final transaction also
removes staging. Progress responses carry only counters and timestamps.
The sender persists bounded scan recovery independently of delivery, including
the single-use expired-token recovery and a terminal scan latch. Overlapping scopes share
fingerprints, including when a new scope observes a resource for an already
initialized scope. Initial snapshots suppress historical records; failed pages,
cursor cycles, capacity errors and cancellation leave the published baseline intact. A failed disk
fsync after rename retains the committed in-memory state, as for existing events.

Polling records are observation-only and never become mention authorization.
They identify their transport and inference basis; their change actor is unknown.
Polling separately normalizes `creator`/`creator_info` and `aibotid`/`botid`
into resource creator metadata. Missing, malformed or conflicting creators fail
the entire snapshot with `POLL_CREATOR_UNKNOWN`. Self-authored resource fingerprints
advance atomically without creating events, including edits and recalls; their
reply lists are still scanned for other authors. This resource filter does not
attribute edits to creators. Older polling events lacking creator evidence cannot
be replayed; see the explicit migration in [watching](watching.md#self-exclusion).
A returned recall flag is evidence, but absence is not. Intermediate changes,
reactions and membership events are not reconstructed. No background job runs
without an active watch. See [watching](watching.md) for coverage and limits.

## Durable consumer relay

`relay run` implements a consumer outside the broker and model worker through
`internal/relay`. It uses existing `event.scan` requests; no broker endpoint,
authorization policy or remote WeCom write is added. Fixed destination config
and receiver credentials stay in that service. The shared transport performs one
POST attempt without redirects/proxies; request-body rewind is disabled so
net/http cannot infer retry permission from `Idempotency-Key`. Durable retries belong to the consumer
state machine. Existing `event watch` keeps its no-reconnect contract.

The versioned private JSON state commits collected sequence and queued metadata
atomically with file/directory fsync and an exclusive writer lock. It binds
socket/scope/config through a consumer digest and policy/context/ledger through
the watch binding. Uninitialized state persists startup retries before the first
handshake without claiming coverage or permitting delivery. A 16 MiB file cap
and bounded queue prevent unbounded growth;
a full queue pauses collection without eviction. State validation checks trust
metadata and queue counters. Persistence failures stop before another network
operation, including ambiguous rename/fsync failures. `relay status` reads the
atomic file without locking or remote requests and exposes counts/timestamps.

Deterministic filters run before enqueueing; skipped progress commits with
accepted events. Unknown polling actors cannot be replaced by resource creators.
After a bounded window or batch size, events are grouped by post into an immutable
batch. Its digest binds consumer identity, coverage and exact payload. New events
never alter an attempted batch. Attempts and retry deadlines persist before HTTP;
the default `explicit_ack` mode dequeues only on a 2xx with the exact JSON `ack`. Retry budgets survive restart
and require explicit reset after repair. Permission, protocol, binding and gap
errors stop; only known transient failures have opt-in bounded retries.

Optional `scan_retry_limit` and `delivery_retry_limit` independently override the
legacy `retry_limit`; omitted fields preserve legacy JSON/config digests. Before
testing the scan budget, save a bounded `last_scan_error` with a fixed sanitized
cause, phase, timestamp, attempt and effective limit. The same schema records
`last_delivery_error` without replacing the terminal-error latch or uncertainty
barrier. Retain this history after success/reset; counters and outcome state
control recovery. Exhaustion errors and notices expose the original diagnosis,
including after restart, without copying arbitrary messages or error details.

Scan backoff uses equal jitter under the five-minute exponential cap, with the
effective poll interval and validated Retry-After metadata as lower bounds.
The upstream adapter accepts delta seconds or HTTP dates and hashes optional
request correlation; the existing broker error details carry only this curated
metadata. Local rate limits supply a conservative 60-second wait. No transport
retry is introduced and delivery retry timing remains unchanged. CLI request
and session contexts bound scans and waits. Status preserves queue age through
sealing with `queued_at` on delivery metadata, outside the immutable batch digest.

Explicit-ACK delivery is at least once. Its receiver must durably deduplicate
before launching a model job. Acknowledgment means processing completed or
responsibility passed to the receiver's durable queue, not proof that a Bot
finished. `http_accepted` instead follows the documented Grok routine contract:
exactly HTTP 200 accepts the batch, regardless of response body. Acceptance
retains the batch and receipt locally; acknowledged and accepted counters differ.
Other received HTTP statuses reject it. Only configured transient rejections may
retry. A transport error or restart with `sending` becomes `unknown` and stops,
even with remaining retry budget. `relay resolve` requires a stopped sender and
verified operator evidence; `--retry-failed` cannot clear uncertainty. Saved
minimum request spacing limits notifications without invoking a model to debounce.

Worker processing uses a separate private versioned JSON file and the same atomic
snapshot writer. `relay claim` locks, validates the complete trust envelope and
pinned context/bot/channel/ledger, deduplicates batch digests and event IDs, and
persists a random claim token before returning new work. Concurrent lock contention
grants no work. `relay consume` reports processed/failed with that exact claim;
repeated matching reports are idempotent. Claims never expire into auto-replay.
No worker file needs sender credentials/configuration, and the sender cannot
infer processing from host acceptance. `relay status` selects either local schema.
Sender receipt history is capped at 10000 batches; worker records are capped at
10000 batches/20000 event IDs, with the shared 16 MiB file limit. Capacity stops
without eviction; manual archival must preserve deduplication over replay windows.

`--ephemeral` replaces sender persistence with bounded memory and validation,
mutually exclusive with `--state`. Each new process establishes a quiet current
baseline; interruption loss is accepted. Broker persistence is unchanged. The
existing file store meets this scope without a SQLite dependency, storage daemon,
or extra HTTP receiver. The relay has no model client, content preview, history
fetch loop or shell runner. Empty scans make no request. Local claims cannot
prevent duplicated paid wakeups that already happened at the host. See the
[host contract and recovery guide](watching.md#direct-grok-routine-webhook).

The retry-diagnostics review is scoped to this repository:

| Project | Applicability to this change |
| --- | --- |
| WeCom Channel | Implement durable scan diagnostics, independent retry limits and throttling waits here |
| WeCom Chat | Its adapted relay has the same scan-exhaustion diagnostic gap; a follow-up port must preserve chat grants, epochs and deadlines. No sibling edits in this change |
| Jenkins / OpenObserve | Streaming/cancellation patterns remain useful; no durable webhook retry policy to update |
| WeCom Calendar | Durable-state precedent; mirror synchronization has different retry semantics |
| Confluence | Remote watch subscriptions, not local durable dispatch |
| Bitbucket / Jira / Prometheus | Bounded reads, not durable webhook dispatch |
| Agent CLI Kit | Reuse errors/output/transport; no generic retry engine or dependency change |

The pinned kit lacks the newer
redirect-guidance helper described by the workspace standard; relay preserves
this project's curated secret-free refusal without copying that helper locally.

## Write state

```text
proposal -> pending -> sending -> sent
                    \          -> uncertain
                     -> rejected

sending/uncertain -> resolved_sent | resolved_not_sent
```

`sending` also represents a crash after the durable transition. No terminal or
uncertain state can be approved again. There is no automatic retry. Expiry and
policy mismatch prevent pending approval without rewriting historical evidence.

The shared `BuildWrite` validates the exact JSON body for both previews and
execution. A proposal binds bot, operator-policy digest, operation, channel,
post/parent reply, triggering event, exact content and caller idempotency key.
Ordered image IDs, inline file and member bindings, everyone notification and
feedback ID also enter that digest. Optional fields omit empty values to retain
the digest of existing plain-text requests. The operator CLI displays all
content fields and signals review format 2 on approval. Brokers require that
format for rich proposals because earlier interactive reviewers hide attachments.

`media upload` runs once in the trusted operator client. It snapshots one
size-limited regular file or explicit stdin stream, computes the protocol MD5,
then sends init, ordered JSON chunks and finish. The client returns the temporary
ID only upon validated completion. The broker accepts references in the existing
write flow and has no upload operation on either socket.

Native reactions share this state machine. `reaction propose` binds an exact
post or reply, numeric native type and explicit add/remove action; `BuildWrite`
maps it to `topic/post_emoji` with no text body. `allow_reactions` is independent
of text permissions. Mention scope requires a matching callback within 24 hours
at proposal and approval time; explicit channel scope requires read_all and the
operator's verified proactive bot access. Poll events cannot supply that authority.

The provider's successful reaction response has no resource ID. `sent` means the
mutation was acknowledged, and remote_id remains absent. For an uncertain
reaction, the operator inspects `reaction list` and resolves the immutable
proposal without --remote-id; the CLI rejects fabricated reaction IDs. Neither
an automatic retry nor an opposite action is a recovery mechanism. Curated
emoji_list metadata is available on content reads; membership is excluded from
poll fingerprints so it does not masquerade as a post/reply change feed.
The SHA-256 digest is also its ID. The digest detects changes; Unix permissions
and listener authority authenticate approval. A reused key with differing
content, target or policy is a conflict.

The operator must read the entire proposal and confirm with `--yes` on the private
operator socket (either via interactive `proposal review` or non-interactive
`proposal approve`, which accepts a full ID or unique 8+ hex prefix and verifies
any explicitly supplied `--digest`). In single-operator `profile.yaml` setups where
a channel explicitly sets `read_only: false` and `write_mode: direct`, operator-only
`post create`, `reply create`, and `reaction set` route through `write.direct` (over
`serve`'s `admin_socket` when running, or an in-process broker against the same
channel ledger when standalone) using the exact same `BuildWrite`, `sending`
pre-persistence, idempotency key checks, and `WRITE_UNCERTAIN` barrier; `agent.sock`
and `broker.json` (`broker serve`) never permit `write.direct`. The broker rechecks
policy, expiry and event-target binding. It records `sending` durably before
token/network I/O. Concurrency is serialized around approval, while an exclusive
state lock prevents another process using the same ledger. A returned remote ID is
retained on success; a later persistence failure reports it explicitly. A failed
approval or direct write retains the replay barrier and returns `WRITE_UNCERTAIN`.
Its `details.failure` and the proposal's optional `failure` record carry the same
evidence:

| Phase | What is known about the business request |
| --- | --- |
| `prepare` | Local request preparation failed before dispatch. |
| `token_bootstrap` | Token acquisition failed before dispatch. |
| `business_request` | The request reached the transport. Its remote outcome is unconfirmed. |

The record contains the normalized `code` and, when the client decoded a WeCom result,
the numeric `upstream_errcode` (including zero for an incomplete success result). The existing proposal `error_code` remains
available. Older records and interrupted sends can lack `failure`; their phase
is unknown. Reconciliation records the operator's verified outcome.

Each context has an event/proposal ledger: a single versioned JSON snapshot with 0600 atomic
replacement, file and directory fsync, a private 0700 state directory and an
exclusive OS lock. It is capped at 64 MiB, with separate event/proposal counts.
Atomic replacement errors after rename retain the committed in-memory state so
subsequent operations cannot replay an ambiguous transition. One deployment shares a trusted process across independently bound channel
contexts. Each ledger is bound to its bot, context and channel. Horizontal replicas
and cross-ledger exactly-once delivery are not claimed.

## Limits

- Agent request: 64 KiB; callback body: 256 KiB; upstream response: 2 MiB;
  local client response: 4 MiB; JSON depth: 32.
- Each local role and callback listener has its own fixed-window request budget
  (default 60/minute), and each handler admits at most eight concurrent requests.
- Upstream timeout: 30 seconds; local request context: 60 seconds; CLI default:
  65 seconds. CLI requests can be bounded further, up to a two-minute maximum.
- Default inbox: 5000 events, 48-hour retention. Default proposal capacity: 1000,
  retained without automatic pruning. Full storage rejects new work.
- Default proposals expire in 3600 seconds. Content is 1–20480 UTF-8 bytes;
  outbound control/bidi characters and unsupported inline placeholders are
  rejected. Files and mentions are not resolved from Markdown.
- Broker read-only defaults to true. Changing it requires operator policy and
  restart; an agent's local session override cannot weaken it. A read-only
  broker refuses approval execution itself and also wraps its API client with
  `apiclient.NewReadOnly`. `Client` is the union of `Reader` and `Writer`, and
  the wrapper keeps the inner client only as a `Reader`, so a `Writer` method
  without a blocking override fails to compile rather than reaching WeCom.
  Unit tests check the wrapper's blocked-write and delegated-read tables
  against both method sets, and that a read-only broker installs the wrapper.

## Family applicability

The original connector review covered seven maintained siblings. The common
reference points were `internal/app/root.go`, `internal/app/skill.go`,
`internal/auth`, `pkg/transport/http.go`, and each available read-only decorator.
WeCom Calendar's local `meta` write gate was checked separately.

| Sibling | Applicable shared pattern | Channel-specific difference / change |
| --- | --- | --- |
| Bitbucket CLI | Kit errors/output/transport, command groups, read-only decorator, dry runs | Existing service CLI; no channel intake or separate operator broker. No changes |
| Confluence CLI | Attachment input via `--file PATH` or `--file - --name NAME` | Confluence uses page attachments and multipart HTTP. Channel media uses a temporary bot asset and JSON chunks |
| Jenkins CLI | Kit transport and server-side write decorator | Build operations remain under its existing contract. No changes |
| Jira CLI | Kit errors/config/auth/output and read-only decorator | Issue workflow is not a channel event gateway. No changes |
| OpenObserve CLI | Kit transport/output and read-only client surface | Read-oriented telemetry domain. No changes |
| Prometheus CLI | Kit pagination and guarded admin writes | Metric/admin domain. No changes |
| WeCom Calendar CLI | Kit baseline plus domain-specific private local store | CalDAV identity and calendar-only reads remain separate. No changes |
| WeCom Chat CLI | Bot messaging through a separate conversation bridge | Its chat protocol and credentials are independent of channel HTTP media and send requests |
| Agent CLI Kit | Reuse the published release pinned in `go.mod` for config, errors, output, transport, flags and Skill metadata | No business-product code or new shared abstraction added |

For polling, Jenkins `internal/app/build_log.go` and OpenObserve
`internal/app/search.go` provide the cancellable streaming reference. WeCom
Calendar `internal/sync/sync.go` provides the comparison-before-watermark lesson,
but its server ETags do not exist in the channel API. Confluence page watching
changes a remote subscription and is intentionally different. Bitbucket activity,
Jira worklog history and Prometheus queries remain bounded reads, not a channel
snapshot ledger. Their shared output/transport/time-bound contracts apply; this
product-specific polling implementation requires no sibling changes.

The new broker deliberately strengthens authorization beyond a CLI-local
`--allow-writes`: a separate operator must approve every send. These safeguards
could inform a future family-wide untrusted-content project, but this task does
not silently alter seven existing products. Existing sibling content can also
contain prompt injection; their ordinary direct-CLI model should not be mistaken
for host isolation.

Bootstrap follows all seven siblings' discovery-before-resource-selection and
kit output/error conventions; their `config set-context` implementations remain
offline. Bitbucket, Confluence, Jenkins, Jira, OpenObserve, Prometheus and WeCom
Calendar authenticate directly to their own services and have no credential-held
channel broker to bootstrap. Only this connector needs the explicit credential mode for channel listing;
no sibling or kit changes are required.

Other deliberate differences:

- Operator-owned strict JSON policy remains separate from named client contexts.
  Client selection, merge planning, atomic YAML persistence and context notices
  use `agent-cli-kit/config`. One context pins a bot/channel/socket; `.env`
  auto-loading is deliberately disabled. No login wizard, client secret store
  or private credential reuse is added. A future operator credential store must
  use the kit rather than introduce a local keychain.
- JSON/NDJSON only, fixed trust envelope, no arbitrary field projection, table,
  verbose URL logging or raw response export.
- No live release-update request from the credential-free agent CLI: the
  deployed agent may have no network. Upgrade
  the binary deliberately, refresh the embedded Skill, then reload the agent.
- Linux/macOS Unix sockets and single-writer state; no Windows or multi-replica
  promise. Deployment isolation is a separately verified operator responsibility.
- The Skill version line is a body metadata comment: the generic Skill validator
  rejects a top-level `version` field, while the kit's existing reader supports
  the same line anywhere in the document. Loaded/installed/embedded checks still
  use the shared implementation, without a custom version parser.

Observed pre-existing documentation drift: parts of the shared construction
guide still describe auth/config as local until extraction, while current
siblings already delegate them to the kit. The workspace agent guide and current
implementations were followed; shared prose was left unchanged within this
single-project scope. Bitbucket also pins an older kit than the other inspected
CLIs and has user-owned edits; those were not changed.

## Validation

`make lint test e2e docs-check` exercises the protocol, policy, state and actual
CLI process. Tests use synthetic credentials, fake HTTP clients and local test
servers; they do not read the OS keychain or contact WeCom. The crypto test uses
the published known-answer vector. Socket tests cover role separation, file
modes and clean shutdown. Process tests exercise JSON/NDJSON pagination,
proposal creation, denied agent approval and one-time operator execution.

Reaction coverage additionally includes native post/reply add/remove wire bodies,
offline type discovery, acknowledgment without IDs, mention-target/expiry checks,
explicit proactive scope, read-only and digest gates, terminal replay refusal,
unknown-write reconciliation and redacted membership reads. The existing shared
write/output patterns apply across the family; no maintained sibling currently
exposes this native WeCom operation, so no sibling API or implementation changes
are needed.

Before release, repeat with `GOWORK=off`, run the race detector and cross-build,
then complete an explicitly authorized live tenant and isolated-worker check.
Generated docs come from the same Cobra tree and can be checked without Git.

Terminal relay delivery failures also persist their error code in the inflight
record. A process restart cannot retry a permission, redirect or invalid-ACK
failure merely because attempts remain. Explicit `--retry-failed` after repair
clears that latch; uncertain HTTP acceptance still requires evidence first.

### Filesystem failure diagnosis

`internal/securefs.Directory` preserves its acceptance rules and reports the first
failing path and stable reason using the kit error details envelope. It exposes
no file contents or raw OS errors. This broker-specific check has no equivalent
in the sibling direct-service CLIs; no shared kit API or sibling changes are needed.
See [broker recovery](security.md#broker-recovery) for operational guidance.

### Host supervision

Deployment-only Python probes (`deploy/check-health.py`) invoke the existing
`doctor` and `auth check` primitives for broker local/upstream health with a
fixed binary, explicit socket, isolated environment and finite budgets.

Relay listener supervision is Go-native through `internal/monitor`, exposed as
`relay check` and `relay notify`. `relay check` inspects the expected systemd
unit and reads local relay state read-only without credentials or network
access, always reporting true health (exit `0` healthy, exit `11`
`LISTENER_UNHEALTHY`, other non-zero only on probe errors so systemd's
`SuccessExitStatus=11` suppresses per-probe `OnFailure=` spam while catching
probe crashes/timeouts). Freshness alerts (`scan_stale`, `snapshot_stale`,
`scan_outage`) default to 10 minutes via `--freshness-threshold`; hard failures
(`service_missing`, `relay_down`, active `broker_unavailable`, `blocked`,
delivery/queue/startup failures) stay immediate and independent. Backoff
`next_scan_at` cannot mask an already stale `last_scan_at`. Edge transitions
(`alert`, single freshness-to-hard `escalated`, and cause-verified `recovered`)
are tracked in a separate private `probe-state.json` and enqueued as immutable
sequence-numbered files in a bounded FIFO outbox drained by `relay notify` via
`wecom-channel-notify-relay@.path` and `.service`. The probe commits the incident and pending event
together, stages the event in a hidden file, records that the stage is durable,
and renames it into view. After a restart it can finish that rename without
recreating an event the notifier already consumed. A JSON drain acknowledges
its batch after the complete stdout write. NDJSON and executable handlers
acknowledge per event. Handlers can deduplicate event IDs across a crash
between their own successful delivery and local acknowledgment.

These deployment units are specific to the channel broker/relay. The sibling
CLIs are direct service clients, so their transport/retry contracts and the kit
remain unchanged. Go tests cover assessment, backoff non-masking, escalation,
cause-aware recovery, outbox FIFO durability, and systemd unit contracts; Python
tests continue to cover `check-health.py`. Live systemd lifecycle and external
alert routing require the documented host acceptance drill.
