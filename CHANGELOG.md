# Changelog

## [Unreleased]

## [0.8.3] - 2026-12-21

- Upgrade `agent-cli-kit` to `v0.10.1`. A headless session sharing a config
  directory now reports incomplete replacement or logout for credentials
  recorded in an unavailable keychain. Fresh headless accounts still use
  the file fallback without launching D-Bus. Unix file replacement restores
  mode `0600`. Secret Service providers can expose `login` without `ReadAlias`,
  and malformed collection lists cause a storage error.

## [0.8.2] - 2026-12-20

- Upgrade `agent-cli-kit` to `v0.10.0` so Linux and Unix environments without a
  Freedesktop Secret Service daemon or collection automatically fall back to the
  `0600` credentials file instead of failing `connect` credential storage with
  `CREDENTIAL_SAVE_FAILED` (without spawning `dbus-launch`).
- Bump the pinned Go toolchain in `go.mod` to `go1.27.5` so `make vuln` reports
  zero vulnerabilities.

## [0.8.1] - 2026-11-30

- Make `skill install` refresh the managed `wecom-channel/SKILL.md` in one step. Existing scripts may still pass `--overwrite`. Installation reports the resulting version alignment and gives a destination hint when it detects no hosts.
- Make `skill status` recommend only the remaining install or reload steps. Update the companion Skill and loaded-version handshake to 0.1.21.

## [0.8.0] - 2026-11-29

- Add operator `media upload` and image, inline file, member/everyone mention and feedback options for `post/reply propose` and `create`. Show every attachment and notification during proposal review.
- Expose member mention mappings on content reads and feedback IDs and reason codes on feedback events. Update the companion Skill to 0.1.20.

## [0.7.1] - 2026-11-29

- Pin agent-cli-kit v0.9.1. A standalone checkout can locate the shared CLI contract in the pinned module and the workspace rules in a sibling hub.

## [0.7.0] — 2026-11-29

### Added

- Add interactive `proposal review` for trusted operator terminals: automatically discovers each active channel's private `admin_socket` from `serve` (or uses explicit `--socket <operator_socket>` for `broker serve`), displays sanitized untrusted content and full digest, defaults to skip with no approve-all, requires a real TTY, and rejects managed worker environments.
- Simplify `proposal approve`, `proposal reject`, and `proposal resolve` (and legacy `approval` aliases) to accept a positional ID or `--id` with either a full 64-character ID or a unique 8+ character lowercase hex prefix, defaulting `--digest` to the proposal's exact digest when omitted (explicit `--digest` mismatches still fail with `DIGEST_MISMATCH`).
- Add opt-in per-channel `write_mode` (`readonly`, `proposal`, `direct`) in `profile.yaml` and `serve --write-mode <mode> --save` (surfaced in `status` and preserved across `connect` refreshes), along with operator-only `post create`, `reply create`, and `reaction set` (`--yes`, `--dry-run`, optional `--key`) for trusted local sessions (via running `serve`'s `admin_socket` or standalone against the same channel ledger). Multi-user `broker serve` (`broker.json`), `agent.sock`, and managed worker environments (`WECOM_CHANNEL_SOCKET` / `WECOM_CHANNEL_CONTEXT`) remain strictly proposal-only.
- Verify the private service snapshot before routing operator actions. Resolve ID prefixes with either an omitted or explicit digest.
- Update companion Skill and handshake to 0.1.19.

## [0.6.1] — 2026-11-29

- Commit each listener incident and its pending notification together. Resume interrupted publication without repeating an already queued event.
- Retain the JSON batch when stdout fails. Serialize manual and systemd drains of the same outbox. Retry failed notification handlers after 30 seconds and allow each handler its full timeout.
- Apply the polling-cycle floor to scan and snapshot freshness, respect the configured webhook deadline, and preserve fractional hard-failure delays. Update the companion Skill to 0.1.18.

## [0.6.0] — 2026-11-28

### Added

- Add the unified single-profile workflow (`connect`, `listen`, `serve`, `status`, `auth logout`) backed by a single `profile.yaml` ([deploy/profile.example.yaml](deploy/profile.example.yaml)) and `agent-cli-kit/credstore`:
  - `connect` verifies Bot ID/Secret, saves the verified Secret to the user credential store, discovers all joined channel pages, preserves selections across channel renames, and supports explicit `--proxy` and `--upstream-timeout`.
  - `auth logout` idempotently removes a saved Bot Secret from the credential store while preserving `profile.yaml` and ledgers.
  - `listen` streams selected channels as untrusted NDJSON with concurrent in-process polling (`Broker.PollNow`), automatic cross-region read retries, unlimited steady-state exponential backoff, and tuning-invariant checkpoints.
  - `serve` consolidates polling, local agent/admin Unix sockets (with automatic stale-socket cleanup, synced `config.yaml` contexts, and full post/reply/reaction proposal support when `read_only: false`), live `status.json` (including `delivery_state` paths), and optional in-process Grok/explicit-ACK webhook delivery (with explicit `--retry-failed` recovery) into one continuous daemon.
  - `status` performs real `flock`-based liveness probing on `serve.lock`, reports per-channel health and webhook counters, and supports `--check --max-stale` for host supervision.
- Add explicit proxy support (`upstream_proxy` / `proxy_url` / `--proxy` supporting `http`, `https`, `socks5`, `socks5h`) without inheriting ambient `HTTP_PROXY`/`HTTPS_PROXY` environment variables.
- Add configurable `scan_retry_limit: -1` (unlimited steady-state exponential backoff capped at 5m), `on_uncertain: skip|retry|halt` for `http_accepted` webhooks, bounded `network_reason` failure diagnostics, and concurrent reply fetching (`poll_concurrency`, default 4).
- Add Go-native host relay supervision (`relay check` and `relay notify`, replacing `deploy/check-listener.py`) with a configurable 10-minute default freshness alert threshold (`--freshness-threshold`), independent immediate hard failures (`service_missing`, `relay_down`, active `broker_unavailable`, `blocked`, delivery/queue/startup failures), edge-triggered incident state (`--alert-state`), and immutable FIFO outbox delivery (`--outbox`, drained by `deploy/wecom-channel-notify-relay@.path` and `.service`).

### Fixed

- Preserve every saved client context name during channel discovery and report unreadable client configuration before saving a profile.
- Fix cross-region listener disconnects by marking read-only WeCom POSTs (`get_token` and read APIs) with `transport.AsRead` (3 transport retries with idle connection eviction on transport errors, 45s default timeout, transparent expired-token refresh on `853004`/`42001`/`40014`, and 1× interrupted-body retry) while keeping writes strictly non-retried.
- Fix broker 60s request timeout misclassifying `context.DeadlineExceeded` as non-retryable `INTERNAL` (permanently latching `ScanBlocked`); raise handler timeout to 90s and classify timeouts as retryable `SCAN_TIMEOUT`.
- Fix stale Unix sockets left after crashes causing `SOCKET_EXISTS` crash loops by probing liveness before unlinking dead sockets (while still rejecting live sockets and non-socket files).
- Fix failed upstream reads in resumable `poll_pass` burning `poll_max_requests` budget and raise pass lifetime from 1h to 4h.
- Decouple operational tuning (timeouts, retry limits, poll intervals, budgets, proxy URLs) from `ScopeDigest` and `ConsumerDigest` so tuning adjustments no longer trigger `WATCH_BINDING_CHANGED` or `RELAY_BINDING_CHANGED`.
- Distinguish pre-connect DNS/dial/TLS errors (`RELAY_UNREACHABLE`) from post-send uncertainty in `http_accepted` webhooks, allow continuous `relay run --duration 0` / `--max-batches 0`, fix the templated socket path in `deploy/wecom-channel-relay@.service`, and update `deploy/grok.example.json` for cross-region resilience.
- Fix listener probe backoff masking (`next_scan_at` could hide an already stale `last_scan_at` as `retry_wait`), detect uninstalled expected relay units as `service_missing`, classify active `BROKER_UNREACHABLE` scan failures as immediate `broker_unavailable`, suppress per-probe `OnFailure=` spam via `SuccessExitStatus=11`, and require cause-verified recovery (new scan or committed polling snapshot) before clearing an incident.
- Update companion Skill and handshake to 0.1.17.

## [0.5.0] — 2026-11-24

- Add a per-instance listener health timer, bounded scan-only read recovery,
  durable stop reasons and a scan-only repair flag. Resume whole-channel relay
  snapshots across rate windows and broker restarts while preserving the total
  budget and quiet baseline. Update the companion Skill to 0.1.15.

## [0.4.4] — 2026-11-20

- Show where an approved write failed and preserve the numeric WeCom error in
  the approval response and proposal ledger. Token acquisition failures now
  report that the business request was never sent. Update the Skill to 0.1.14.

## [0.4.3] — 2026-11-17

- Bound broker restarts and stop deterministic configuration/auth failures; wire
  broker and relay failures to a local alert unit. Add independent, credential-free
  local/upstream health timers with finite probe budgets, hard deadlines and an
  operator guide for external alerts and recovery. Update the Skill to 0.1.13.

- Report the failing path and reason in UNSAFE_PATH without weakening directory
  checks or exposing file contents. Clarify broker recovery, checksum evidence
  and service credential loading in the companion Skill.

## [0.4.2] — 2026-11-13

- Preserve bounded, sanitized scan and delivery failure diagnostics across restart
  and recovery, including the original scan cause when zero retries immediately
  exhaust the budget. Expose them in notices, exhaustion error details and status;
  retain queue age through batch sealing for external monitoring.
- Add optional independent `scan_retry_limit` and `delivery_retry_limit` overrides
  with backward-compatible `retry_limit` fallback. Add bounded scan backoff/jitter,
  persisted upstream Retry-After waits and hashed request correlation. Keep terminal
  delivery failures and unknown outcomes stopped until explicit operator recovery.
- Retry temporary broker saturation and unstable read-only snapshots without
  relaxing delivery policy. Retain known polling intervals after restart and
  automatically recover scans within their persisted consecutive-failure budget.
- Configure the Grok example for twenty scan retries and zero delivery retries;
  document the legacy shared-zero behavior, configuration binding and concrete
  non-AI supervision/activation checks. Update companion Skill/handshake to 0.1.12.

## [0.4.1] — 2026-11-12

- Persist terminal webhook failures across process restarts in both delivery modes.
  Repair the receiver and explicitly use `--retry-failed`; an unknown HTTP outcome
  still requires evidence-based reconciliation before retrying. Update the companion
  Skill and loaded handshake to 0.1.11.

## [0.4.0] — 2026-11-12

### Added

- Add opt-in `http_accepted` delivery for Grok routine webhooks: exactly HTTP 200
  records host acceptance, separately from processing. Persist immutable batches,
  sending state, acceptance receipts and request pacing in the existing JSON store.
  Ambiguous outcomes stop across restarts until `relay resolve` records verified
  evidence. The default explicit-ACK receiver contract remains compatible.
- Add worker-owned `relay claim/consume` with atomic batch/event deduplication,
  non-expiring claims and explicit processed/failed receipts. `relay status` can
  inspect sender delivery or worker processing without exposing sender credentials.
- Add bounded-memory `relay run --ephemeral` for deployments accepting interruption
  loss; restart establishes a quiet current baseline. SQLite is not required.
- Document the researched Grok webhook contract, two-context deployment, recovery
  and AI-usage limits; update the companion Skill to 0.1.10.

### Security

- Disable implicit HTTP request-body replay for webhook POSTs carrying
  `Idempotency-Key`; retries remain controlled by persisted delivery state.
- Pin Go toolchain 1.27.4 to include the net/http fix for GO-2026-6859.

## [0.3.0] — 2026-11-10

### Added

- Add opt-in `relay run` and `relay status`: ordinary supervised
  collection, a bounded durable metadata queue, deterministic kind/change/bot
  filters, thread-grouped webhook batches, explicit acknowledgments and persisted
  retry budgets. Empty or filtered scans never request the receiver. Immutable
  batch IDs survive retries and process restart; receivers must deduplicate
  before launching jobs. Delivery is at least once, not exactly once.
- Add private relay configuration, a Linux service reference, receiver/migration
  documentation and companion Skill 0.1.8. Broker credentials and approval
  authority remain separate and polling actors remain unknown. No live Grok
  adapter is assumed.

### Changed

- Exclude this bot's authenticated callback events and self-authored polling
  posts/replies from event reads, watches and relay delivery, including messages
  sent by another client using the same bot ID. Continue observing other authors'
  replies to this bot's posts. Polling validates creator aliases, fails atomically
  on missing/conflicting authors and keeps change actors unknown. Self fingerprints
  persist without events. Filtering is mandatory even with legacy relay
  `exclude_self: false`. Existing watch/relay bindings require explicit migration;
  old polling history without author evidence cannot be replayed. Companion
  Skill 0.1.9 documents the contract.

- Consolidate the command tree around resource ownership: `relay run/status`,
  `policy example/validate`, the complete `proposal` lifecycle, `search get`, and
  `doctor` for broker readiness. Published `config example/validate`, `approval`,
  `search result` and `auth status` remain hidden compatibility routes with
  structured migration notices. Broker operations and authority are unchanged.
- Correct per-command help and page limits, reject explicit zero/out-of-range
  read limits before broker access, and document primitive selection and migration.
  Companion Skill 0.1.8 uses the canonical paths; relay's unreleased CLI spelling
  changes without changing its queue or webhook schema.

- Preserve upstream HTTP status across broker errors so the relay can distinguish
  transient 408/429/5xx responses from permanent HTTP failures without retrying
  capacity, permission or protocol errors.

- Use agent-cli-kit v0.6.0. The CLI session's `READONLY_BLOCKED` (from
  `WECOM_CHANNEL_CLI_READ_ONLY`) now has the family's shared wording: the
  message names the blocked operation (`operation "proposal.create" blocked:
  read-only mode is enabled`), the hint says read-only mode is the user's
  setting, and the next steps are `--dry-run` and, only for a write the user
  authorized, `--allow-writes`. Code, category and exit code are unchanged.
  The broker's own read-only policy is the operator's and keeps its error,
  which `--allow-writes` cannot lift. `pkg/errors` re-exports `ReadOnlyBlocked`,
  `ReadOnlyMode` and `CodeReadOnlyBlocked`.
- Use agent-cli-kit v0.7.0. The `READONLY_BLOCKED` hint names only
  `WECOM_CHANNEL_CLI_READ_ONLY` as the switch the user turned on; with
  v0.6.0 it also named `defaults.read_only`, a setting this CLI does not have.
  The kit's change to its default HTTP client's redirects does not apply:
  this CLI passes its own client, which already followed no redirect.
- Use agent-cli-kit v0.8.1. Its HTTP client changes (a read with a body
  answered by the hop that kept its method, a write answered by its first
  response with any client, a response that always names its request) do not
  change this CLI: its own client follows no redirect, so every request is
  answered by the response it got, as before.

## [0.2.0] — 2026-11-03

### Added

- Extend the existing `channel list` with explicit `--bot-id` operator setup,
  listing joined channel names/IDs from the Secret environment before any channel
  policy, sockets or contexts exist. The default remains broker-based listing;
  there is no second discovery command or automatic credential fallback. Both
  modes support offline dry-run; direct reads retain bounded pagination.
- `config example --bot-id ... --channel ...` fills templates from discovery;
  missing-channel setup errors, auth guidance, docs and companion Skill 0.1.6
  now lead through credentials, discovery, target selection and configuration.
  The first context example matches the generated policy's default name and socket.

- `pkg/apiclient` exports `Reader` and `Writer`; `Client` is now their union,
  with the same method set and signatures as before.

### Changed

- Update `golang.org/x/sys` to v0.44.0, removing GO-2026-5024 from the module
  dependency graph. The vulnerable Windows package is not used by this connector.

- The broker's read-only API wrapper keeps the inner client only as a `Reader`
  and blocks each `Writer` method itself, so a write added without a blocking
  override fails to compile instead of reaching WeCom from a read-only broker.
  No CLI behavior, output or error changes.

- Align release automation with the sibling CLIs: push a version tag to run unit
  tests, cross-compile, checksum binaries, create or refresh the GitHub Release,
  and publish npm through OIDC without a separate environment approval.
- Derive binary version/commit metadata from Git and set npm's version from the
  tag. Replace the custom Python publication pipeline with the family workflow
  and build script; keep Linux/macOS as this connector's supported targets.
- Document the existing approval-free environment reference required by the
  validated npm identity and test publication/rerun paths without remote writes.

## [0.1.0] — 2026-10-27

Published from `3a65bf9` through GitHub Actions with npm provenance.

### Native emoji reactions

- Add reaction types, list and propose commands for native post/reply reactions,
  including explicit add/remove actions through the existing approval ledger.
- Separate opt-in reaction permission and exact-mention/proactive channel scope;
  recheck mention identity and its 24-hour window immediately before execution.
- Accept provider acknowledgments without inventing reaction IDs; reconcile
  uncertain outcomes with target membership reads and no automatic retry.
- Expose curated emoji_list and bot_reacted metadata, retain the official 115-type
  catalog, and exclude membership-only changes from polling fingerprints.
- Add reaction policy examples, generated docs, process/wire/security tests and
  companion Skill 0.1.4. Live native reaction delivery remains unverified.

### Release verification

- Record successful live polling, filtering and checkpoint-resume verification
  with a dedicated test bot, without public ingress or outgoing messages.
- Add a reproducible Linux container check for distinct worker/service identities,
  cross-context denial, private state/credentials, privilege and network limits.
- Reject incomplete/stale release manifests, dirty-source or wrong-platform
  binaries, mismatched checksums and npm archives that differ from reviewed files.
- Keep release retries immutable: verify remote tag/asset hashes, upload missing
  files into a draft and publish the exact verified npm archive without clobbering.

### Polling without public ingress

- Use HTTP polling for event watch when no callback listener is configured;
  retain the command, NDJSON trust envelope, channel context and checkpoints.
- Compare complete bounded snapshots, establish quiet baselines, share resource
  fingerprints across watch scopes and commit derived events atomically.
- Report polling provenance and unknown change actors; never infer deletion from
  absence or manufacture mentions. Honor recall flags returned by WeCom.
- Enforce operator-controlled interval, request/record budgets and scope capacity;
  fail incomplete reads without advancing state and keep dry-run offline.
- Update setup examples, website, deployment guides and companion Skill to 0.1.3.

### Watch support and family presentation

- Add bounded event watch for whole-channel and selected-thread scopes, durable
  checkpoint binding, filtered progress, explicit partial coverage and dry-run.
- Separate all-actor observation policy from human mention/request eligibility.
- Add the README overview image and promote the family slogan, "Built for agents.
  Designed for humans." Normalize the project wordmark and navigation type scale.
- Update the companion Skill to 0.1.2 for watch routing and recovery.

### Design revision

- Replace the dark lime candidate with an original blue-and-white visual identity,
  using WeCom only as a color reference. Rebuild the layout, product illustration,
  iconography, interactive explorer and generated documentation styling.

### Contexts and release preparation

- Add kit-backed named client contexts and one-channel server boundaries, with
  expected identity checks, separate ledgers and a shared verified callback router.
- Add the Blue Current GitHub Pages candidate, generated narrative documentation
  and searchable CLI reference, responsive layouts and reduced-motion support.
- Update the documentation renderer to Goldmark 1.7.17 after vulnerability
  scanning found GO-2026-5320; add the scanner to CI and release checks.
- Prepare four platform artifacts, mandatory installer checksum verification,
  npm packaging, CI/Pages/release workflows and offline release preflight.

### Added

- Introduce the WeCom channel broker and credential-free agent CLI.
- Add fixed-endpoint token acquisition, channel/member discovery, post/reply
  reads and scoped two-step search with curated untrusted-data envelopes.
- Verify encrypted URL callbacks and retain allowlisted human events with
  durable deduplication and local admission sequences.
- Add immutable text proposals, exact-digest operator approval, read-only
  policy, expiry, idempotency keys and persistent uncertain-write recovery.
- Bound input/output, pagination, rate, concurrency, time and state; refuse
  redirects, inherited proxies, arbitrary URLs, raw output and media access.
- Ship a companion Skill, generated CLI reference, official API research,
  threat model, Linux service reference and offline protocol/process tests.

### Limitations

- Live authentication, discovery, polling, filtering and resume passed in one
  test tenant; distinct-user isolation passed in a synthetic Linux container.
  Live text/reaction writes, optional callbacks and the actual production worker
  environment still require operator verification.
- Media transfer, content edits/deletes, forwarded chat expansion, Windows and
  channel long connections are not implemented. Deployment must sandbox the agent.

[Unreleased]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.8.3...HEAD
[0.8.3]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.4.4...v0.5.0
[0.4.4]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.4.3...v0.4.4
[0.4.3]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/AngelMsger/wecom-channel-cli/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/AngelMsger/wecom-channel-cli/releases/tag/v0.1.0
