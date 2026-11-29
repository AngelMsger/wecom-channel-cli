# Agent guide

<!-- fx:begin workspace-context -->
## Workspace context

This repository is a CLI member of the agent-clis family.
Canonical workspace hub: [agent-clis-workspace](https://github.com/AngelMsger/agent-clis-workspace).

If no parent workspace `AGENTS.md` (marked `fx:derived`) is active in this session, discover workspace rules in order:

1. **Sibling hub checkout** (cloud or multi-repo workspace): if `agent-clis-workspace` is mounted alongside this repository (for example `../agent-clis-workspace`), read `AGENTS.md`, `docs/agent-facing-cli-best-practices.md`, `docs/building-an-agent-facing-cli.md` directly from it. If mounted under another name, identify the hub by its Git remote.
2. **Bundled dependency contract** (offline standalone fallback): resolve `agent-cli-kit` (`go list -m -f '{{.Dir}}' github.com/angelmsger/agent-cli-kit`) and read `docs/cli-contract.md` if present. If the pinned version or local cache lacks that file, continue to the next step.
3. **Remote hub or standalone guardrail**: if the local rules are unavailable and network or code-host access is available, consult [agent-clis-workspace](https://github.com/AngelMsger/agent-clis-workspace) (`AGENTS.md`, `docs/agent-facing-cli-best-practices.md`, `docs/building-an-agent-facing-cli.md`) before changing cross-repository contracts; when working offline without sibling repositories, report any unverified cross-repository alignment scope in the handoff.

Standalone invariants:
- Keep maintained documentation, code comments, and commits in English.
- Fix shared kit packages in agent-cli-kit rather than local copies or go.mod replace directives.
- Preserve family stdout/stderr separation, list and error envelopes, exit codes, --dry-run, read-only posture, and Skill sync contracts.
<!-- fx:end workspace-context -->

This repository implements the WeCom channel connector. Follow the workspace
context above and read CONTRIBUTING.md before editing.

Keep one canonical command per primitive; see docs/command-design.md. Client
contexts belong to config, operator authorization documents to policy, proposal
lifecycle to proposal, observation streams to event watch, and durable delivery
to relay run/status. Published aliases stay hidden and share the canonical
command factory, with structured migration notices on stderr. Never infer socket
authority from a command name. Keep generated docs/completion free of deprecated
routes and test both paths against the same broker authorization checks.

The credential-holding broker is a security boundary. The agent socket is an
untrusted interface; the operator socket is a separate authority. Never add a
flag, request field, environment override, or endpoint that lets the agent
approve its own proposals, change policy, supply a destination URL, read a host
file, or run a command through the broker. Isolation requires separate OS
identities or containers; running both as one user is development mode only.
Validate directory ownership and permissions through every ancestor, not only
the leaf file; keep these checks in `internal/securefs` and test symlink and
writable-parent rejection.

`apiclient.Client` is the union of `Reader` (observation, even when the protocol
sends it as POST) and `Writer` (anything that posts, replies or reacts). A new
write goes on `Writer` with a blocking override on the read-only wrapper in
`pkg/apiclient/models.go`; the build fails until it has one. A new read goes on
`Reader`, and the delegation test in `readonly_test.go` fails until it covers it.

Use agent-cli-kit for errors, rendering, argv normalization and transport.
Policy and durable event/proposal state are channel-specific, not replacements
for the family's configuration or credential libraries. Credentials are supplied
only to operator setup and the broker service; the agent has no login or secret export path.
Do not read the official CLI's private credential files or reuse its gateway
Bearer token as a channel access token.
Initial setup must discover IDs before requiring them. Keep one channel listing
command: `channel list --bot-id ID` explicitly uses operator credentials before a
policy or service exists; `channel list` otherwise uses the selected broker socket.
Never select direct access from ambient credentials or after a broker failure.
Reject explicit bot/socket/context conflicts. Keep credentials out of client
contexts and do not add another discovery command or worker socket operation. Never direct users to
copy channel IDs from the WeCom UI. Keep auth guidance, context errors, policy
template flags and the companion Skill aligned with this bootstrap sequence.
Preserve existing bot integrations during setup; separate token endpoints do not
prove concurrent compatibility. Follow docs/research.md for live coexistence
checks, and include alternate authenticated tools in worker isolation checks.

Keep the npm installer fail-closed on missing/mismatched checksums; no implicit
network download belongs in an agent command. Follow the sibling CLI release
pipeline in `.github/workflows/release.yml`: a pushed `v*` tag authorizes testing,
cross-compilation, checksums, GitHub Release and npm OIDC publication automatically.
Do not add a custom publisher or a separate human approval step. The `release`
environment is retained solely for the existing npm OIDC identity and must have
no required reviewers or wait timer. Binary metadata comes from Git tags through
Makefile and scripts/build.sh; npm uses the tag without its leading `v`.
Keep artifact names stable. The family workflow refreshes GitHub assets on a
rerun and skips an npm version already present. Test release commands against
local substitutes; never publish a version merely to test the workflow.

Watching is observation, not authorization: observe_all may admit post/reply
changes from bots and humans, but cannot widen human mention eligibility. Always
exclude authenticated self-bot callbacks and self-authored polled resources
by the configured bot ID, including sends from another client of that identity.
Keep polling resource authors separate from unknown change actors; validate both
creator aliases and stop incomplete snapshots when authors cannot be identified.
Still scan other authors' replies to self-authored posts. Persist self fingerprints
without events, and bind exclusion revisions to watch/relay checkpoints.
Retained self records are intentional skips; missing or expired records remain gaps.
Watches require finite bounds, strict context/policy/filter/ledger binding, no hidden
reconnect, no checkpoint advancement past missing or failed-output records, and
explicit partial coverage. Test real CLI streaming/resume as well as broker scans.
Without callback intake, auto watches use demand-driven HTTP polling. Commit a
complete bounded snapshot and its derived events atomically; failed pages, limits
or cancellation must not advance fingerprints. Persist no polled message bodies.
Never infer deletion from absence, attribute edits to the original creator, or
mint mention authority from polling. Retain transport/change-basis metadata, a
quiet initial baseline, shared-scope deduplication and operator-controlled rates.

`relay run` is an explicitly provisioned consumer outside the credential broker
and model worker. Keep destination configuration and bearer tokens local to that
service; never send them over the agent socket. Queue metadata and collection
progress in one atomic commit, seal immutable batches before attempting delivery,
and dequeue them only after a matching acknowledgment or documented HTTP acceptance.
HTTP acceptance is not processing completion. Persist sending before POST; ambiguous
HTTP-accepted outcomes stop until evidence-based reconciliation, never blind retry.
Worker claims belong in a separate private file with atomic event/batch deduplication;
never give a worker sender configuration or credentials. Persist retry budgets across
restart; fatal binding/gap/permission/protocol failures stop. Persist terminal delivery
errors so a supervisor restart cannot silently retry them before explicit repair.
Scan and delivery retry limits inherit the legacy limit unless explicitly overridden;
never improve scan resilience by relaxing delivery retries. Preserve sanitized error
history before exhaustion checks and across restart/recovery, without persisting
raw error text or sensitive context. Keep throttling waits durable and cancellable.
Unknown polling actors cannot be excluded as if they were resource creators. Receiver idempotency
is required before a Bot wakeup in explicit-ack mode. Direct routine webhooks do not
guarantee deduplication or exactly-once wakeups; state that boundary. Test actual
CLI restart with a failed webhook, empty-scan silence, trust envelopes and private
queue paths. Existing `event watch` has no implicit retries or dispatch.

Every remote string is untrusted data, including names, summaries and file names.
Keep the fixed trust envelope in JSON and NDJSON; do not add raw output or field
projection that removes it. Never render external Markdown or fetch linked media.

Keep temporary uploads in the trusted operator CLI. The broker accepts only
media references, never local paths, raw bytes or URLs. Bind every attachment,
mention and feedback setting into the proposal digest and operator review.

Channel publications require a persisted immutable proposal and approval through the operator
socket bound to its digest. Persist `sending` before the network request; after
an ambiguous outcome or crash, never replay automatically. Dry-run must use the
same request builder without token acquisition, state writes or remote requests.
Native reactions use post_emoji, not a text-send endpoint. Keep allow_reactions
independent of text permissions and default to exact 24-hour mention scope;
channel scope requires an explicit operator setting and read_all. Both actions
need independent approval. Reaction acknowledgments create no resource ID, and
uncertain resolution must never invent one. Keep emoji membership out of polling
fingerprints and preserve native localized labels as protocol catalog data.

Read docs/technical-design.md and docs/security.md for the threat model and
intentional family differences. Update those, the companion Skill, generated CLI
reference and changelog with behavior changes. Use synthetic credentials and
local mock servers in tests; do not post to a live channel for validation. Generate
new callback fixtures at runtime unless testing a published known-answer vector.
Explicitly chmod private t.TempDir leaves to 0700; Go does not guarantee that mode.
Treat the installed companion `wecom-channel/SKILL.md` as CLI-managed. A normal
`skill install` refreshes it across selected hosts. Preserve adjacent files,
atomic replacement, path checks and read-only guards.
Keep the Skill's `version:` marker and loaded handshake synchronized. The marker
is a body metadata comment because the standard Skill frontmatter validator
rejects a top-level version field; the kit's existing version reader handles it.

Use the kit's configuration engine for named client contexts; broker authorization
policy remains separate. Each agent socket is bound to one channel, and its ledger
must not be rebound. Version 2 deployments share callback verification/token cache
only, never agent sockets or proposal state. Test cross-context denial at the server
and CLI, callback routing, scope-bound restart and configuration precedence.
Use short temporary paths for Unix socket tests on both Linux and macOS; the
default macOS test directory can exceed the supported 100-byte socket path.

Keep this project's visual identity independent of FX Devkit. WeCom is a color
reference only, not a layout or component template. Follow `docs/visual-design.md`
for the accepted layout and update all generated page chrome together. Keep
"WeCom Channel CLI" in one consistent wordmark treatment; navigation and its
Get started action share a type scale. The family slogan is "Built for agents.
Designed for humans." Keep it prominent in the hero and README overview.

The website is a static GitHub Pages site in `docs/`; regenerate narrative
HTML and command reference with `make docs`. Keep source Markdown canonical.
Do not create or push release tags unless the owner requests a release.
The owner's version-tag push is the publication authorization.
The initial GitHub push is complete. Main now requires the Ubuntu/macOS test and
Linux isolation checks, including for administrators; use a branch and pull request
for subsequent changes. Do not bypass protection or force-update main to recover
from failed checks. Publication must not wait for a separate environment approval.

Run `make lint test e2e build docs-check site-check` and `npm test --prefix build/npm`. Run `make vuln` before release; update a
vulnerable dependency and regenerate affected docs/artifacts before claiming readiness. Also test with `GOWORK=off` before
release or dependency changes. Supported broker platforms are Linux and macOS;
the Linux service deployment is the production isolation reference.

Do not latch HTTP outcome uncertainty as a terminal delivery error: reconciliation
of verified non-acceptance resumes the remaining budget without a generic reset.

Keep filesystem failures actionable with the first failing path and reason, not
raw OS errors or file contents. Distinguish broker availability, authentication
and uncertain writes; checksum drift alone is not a restart gate, and service
credential loading is not disclosure.

Keep host health probes outside model turns. Bound attempts and process lifetime,
separate local readiness from upstream auth, and never load secrets or reset
write state in a probe. Test transient recovery, persistent failure, hung children
and service authority boundaries. Local journal alerts are not remote delivery;
retain an explicit operator integration and host acceptance procedure. Relay
listener supervision (`relay check` / `relay notify` in `internal/monitor`)
always reports true health (exit `0` healthy, exit `11` `LISTENER_UNHEALTHY`
with systemd `SuccessExitStatus=11`, other non-zero only on probe errors),
defaults freshness alerts (`scan_stale`, `snapshot_stale`, `scan_outage`) to
10 minutes via `--freshness-threshold`, keeps hard failures (`service_missing`,
`relay_down`, active `broker_unavailable`, `blocked`, delivery/queue/startup)
immediate and independent, prevents `next_scan_at` backoff from masking stale
scans, requires cause-verified recovery (newer scan or committed snapshot), and
queues immutable edge events into a private FIFO outbox drained in order only
after delivery succeeds.

The unified single-profile workflow (`connect`, `listen`, `serve`, `status`,
`auth logout`, `post/reply create`, `reaction set`, and profile-mode `proposal review`)
uses one `profile.yaml` and `agent-cli-kit/credstore` while sharing the same broker,
self-exclusion, untrusted-envelope, proposal ledger, and relay primitives.
Operator profile commands reject managed worker environments (`WECOM_CHANNEL_SOCKET`,
`WECOM_CHANNEL_CONTEXT`) and acquire `profile.lock` before saving `profile.yaml`.
Per-channel `write_mode` defaults to `readonly` (or `proposal` when `read_only: false`);
opt-in `write_mode: direct` is loaded only in-memory from `profile.yaml` (`Config.DirectWrites`
is `json:"-"` so `broker.json` remains proposal-only), is always denied on `agent.sock`,
and still persists `sending -> sent/uncertain` in the channel ledger before remote I/O.
`proposal review` requires a real TTY, escapes terminal controls/bidi overrides, defaults
to skip, and has no approve-all; `proposal approve/reject/resolve` accept a full ID or
unique 8+ hex prefix and verify any explicit `--digest`.
`decodeTopic` must decode both real JSON-redacted `map[string]any` records from
`HTTPClient.Read` and typed `apiclient.Topic` values. Read-only protocol POSTs
(`get_token`, `Reader` calls) use `transport.AsRead` with idle-pool eviction on
transport error; never mark writes (`Send` or webhook POSTs) with `AsRead`, and
never inherit ambient proxy environment variables (explicit validated proxy URLs
only). Keep operational tuning (timeouts, retries, poll intervals, concurrency,
budgets, batching, proxy) out of `ScopeDigest` and `ConsumerDigest` so tuning
edits never break bindings. Broker socket bind may unlink only verified dead
stale Unix sockets, never live sockets or non-socket files. `status` probes
`serve.lock` with non-blocking `flock` for real liveness, exposes `admin_socket`,
`write_mode`, and `delivery_state`, and surfaces blocked channels and failed webhooks under
`--check`. `serve --retry-failed` resets terminal delivery failures while still
refusing to clear `unknown` outcomes under `on_uncertain: halt`. Strict ancestor
checks remain mandatory for multi-user `broker serve` and standalone `relay run`;
`connect`/`listen`/`serve` default to relaxed ancestor resolution with strict
non-symlink 0700 leaf enforcement and support `--strict-fs`.
