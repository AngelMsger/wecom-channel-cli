package app

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/angelmsger/wecom-channel-cli/internal/broker"
	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/angelmsger/wecom-channel-cli/pkg/transport"
)

func runRootWithIO(ctx context.Context, rt profileRuntime, stdin string, args ...string) (string, string, error) {
	cmd := newRootCmd(rt)
	var out, errOut bytes.Buffer
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(ctx)
	return out.String(), errOut.String(), err
}

func TestSanitizeTerminalText(t *testing.T) {
	in := "普通中文\n\t\x1b[31mred\x1b[0m\u202espoof\r\x07ok"
	got := sanitizeTerminalText(in)
	if strings.Contains(got, "\x1b") || strings.Contains(got, "\u202e") || strings.Contains(got, "\x07") || strings.Contains(got, "\r") {
		t.Fatalf("unsafe terminal control characters remained: %q", got)
	}
	if !strings.Contains(got, "普通中文\n\t") || !strings.Contains(got, "\\u001b[31m") || !strings.Contains(got, "\\u202e") {
		t.Fatalf("unexpected sanitized output: %q", got)
	}
}

func TestProposalApproveOptionalDigestAndUniquePrefix(t *testing.T) {
	base, err := os.MkdirTemp("", "wcc-pr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	cfgDir := filepath.Join(base, "cfg")
	dataDir := filepath.Join(base, "d")

	writable := false
	p := config.DefaultProfile("bot-pr")
	p.DataDir = dataDir
	p.Polling.IntervalSeconds = 30
	p.Channels = []config.ProfileChannel{{ID: "ch-pr", Name: "Engineering", Selected: true, ReadOnly: &writable, WriteMode: config.WriteModeProposal}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	api := &scriptPollAPI{allowSend: true}
	creds := newMemProfileCreds()
	_, _ = creds.Save("bot-pr", "secret-pr")
	rt := profileRuntime{
		credentials: func(string) profileCredentials { return creds },
		client:      func(string, string, transport.Config) (apiclient.Client, error) { return api, nil },
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, runErr := runRootWithRuntime(ctx, rt, "--config-dir", cfgDir, "serve")
		done <- runErr
	}()

	var agentSock, adminSock string
	waitFor(t, 8*time.Second, func() bool {
		out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "status")
		if err != nil {
			return false
		}
		var rep struct {
			Running  bool            `json:"running"`
			Channels []ChannelStatus `json:"channels"`
		}
		if json.Unmarshal([]byte(out), &rep) != nil || !rep.Running || len(rep.Channels) != 1 || rep.Channels[0].State != "healthy" {
			return false
		}
		if rep.Channels[0].WriteMode != config.WriteModeProposal {
			return false
		}
		agentSock = rep.Channels[0].AgentSocket
		adminSock = rep.Channels[0].AdminSocket
		return agentSock != "" && adminSock != ""
	}, "serve startup for proposal prefix tests")

	extractID := func(raw string) string {
		var rec struct {
			Data struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(raw), &rec); err != nil || len(rec.Data.ID) != 64 {
			t.Fatalf("bad proposal output: %v raw=%s", err, raw)
		}
		return rec.Data.ID
	}

	out1, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "propose", "--key", "doc-11-11", "--text", "Doc 11.11")
	if err != nil {
		t.Fatalf("propose 1 failed: %v", err)
	}
	out2, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "propose", "--key", "doc-11-12", "--text", "Doc 11.12")
	if err != nil {
		t.Fatalf("propose 2 failed: %v", err)
	}
	id1, id2 := extractID(out1), extractID(out2)

	// Agent socket still rejects short-prefix approval with POLICY_DENIED.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "proposal", "approve", id1[:10], "--yes"); e.Safe(err).Code != "POLICY_DENIED" {
		t.Fatalf("expected POLICY_DENIED on agent socket prefix approve, got %v", err)
	}

	// Explicit wrong --digest still fails with DIGEST_MISMATCH.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", "--id", id1, "--digest", "wrong", "--yes"); e.Safe(err).Code != "DIGEST_MISMATCH" {
		t.Fatalf("expected DIGEST_MISMATCH for explicit wrong digest, got %v", err)
	}

	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", id1[:8], "--digest", "wrong", "--yes"); e.Safe(err).Code != "DIGEST_MISMATCH" {
		t.Fatalf("prefix with mismatched digest: %v", err)
	}
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", id1[:8], "--digest", id1, "--dry-run", "--yes"); err != nil {
		t.Fatalf("prefix with matching digest: %v", err)
	}

	// Passing both positional ID and --id fails cleanly with DUPLICATE_ID.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", id1, "--id", id1, "--yes"); e.Safe(err).Code != "DUPLICATE_ID" {
		t.Fatalf("expected DUPLICATE_ID, got %v", err)
	}

	// Unknown prefix fails with NOT_FOUND.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", "--id", "ffffffff", "--yes"); e.Safe(err).Code != "NOT_FOUND" {
		t.Fatalf("expected NOT_FOUND for unknown prefix, got %v", err)
	}

	// Positional full ID without --digest succeeds.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", id1, "--yes"); err != nil {
		t.Fatalf("approve full positional ID without digest failed: %v", err)
	}

	// Short 8-char hex prefix via --id without --digest resolves uniquely and succeeds.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--socket", adminSock, "proposal", "approve", "--id", id2[:8], "--yes"); err != nil {
		t.Fatalf("approve short prefix without digest failed: %v", err)
	}

	api.mu.Lock()
	sends := len(api.sent)
	api.mu.Unlock()
	if sends != 2 {
		t.Fatalf("expected 2 sent posts, got %d", sends)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve exit error: %v", err)
	}
}

func TestProposalReviewInteractiveWorkflowAndGuards(t *testing.T) {
	base, err := os.MkdirTemp("", "wcc-rev-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	cfgDir := filepath.Join(base, "cfg")
	dataDir := filepath.Join(base, "d")

	writable := false
	p := config.DefaultProfile("bot-rev")
	p.DataDir = dataDir
	p.Polling.IntervalSeconds = 30
	p.Channels = []config.ProfileChannel{{ID: "ch-rev", Name: "Engineering", Selected: true, ReadOnly: &writable}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	api := &scriptPollAPI{allowSend: true}
	creds := newMemProfileCreds()
	_, _ = creds.Save("bot-rev", "secret-rev")
	tty := false
	rt := profileRuntime{
		credentials: func(string) profileCredentials { return creds },
		client:      func(string, string, transport.Config) (apiclient.Client, error) { return api, nil },
		isTerminal:  func(any) bool { return tty },
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, runErr := runRootWithRuntime(ctx, rt, "--config-dir", cfgDir, "serve")
		done <- runErr
	}()

	var agentSock, adminSock string
	waitFor(t, 8*time.Second, func() bool {
		out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "status")
		if err != nil {
			return false
		}
		var rep struct {
			Running  bool            `json:"running"`
			Channels []ChannelStatus `json:"channels"`
		}
		if json.Unmarshal([]byte(out), &rep) != nil || !rep.Running || len(rep.Channels) != 1 || rep.Channels[0].State != "healthy" {
			return false
		}
		agentSock = rep.Channels[0].AgentSocket
		adminSock = rep.Channels[0].AdminSocket
		return agentSock != "" && adminSock != ""
	}, "serve startup for proposal review")

	// Submit 3 proposals via agent socket.
	for _, args := range [][]string{
		{"--config-dir", cfgDir, "post", "propose", "--key", "rev-1", "--text", "Daily doc 11.11", "--image", "review-image"},
		{"--config-dir", cfgDir, "reply", "propose", "--post", "p-1", "--key", "rev-2", "--text", "Reply draft ${inline_file:notes} ${inline_mention:m} ${inline_mention_all}", "--inline-file", "notes=review-file", "--mention", "m=member-1", "--mention-all", "--feedback-id", "weekly 反馈\nnext"},
		{"--config-dir", cfgDir, "reaction", "propose", "--post", "p-1", "--emoji-type", "1", "--action", "add", "--key", "rev-3"},
	} {
		if _, _, err := runRootWithRuntime(context.Background(), rt, args...); err != nil {
			t.Fatalf("propose %v failed: %v", args, err)
		}
	}

	// Non-interactive stdin must fail with TTY_REQUIRED.
	tty = false
	if _, _, err := runRootWithIO(context.Background(), rt, "a\na\na\n", "--config-dir", cfgDir, "proposal", "review"); e.Safe(err).Code != "TTY_REQUIRED" {
		t.Fatalf("expected TTY_REQUIRED without terminal, got %v", err)
	}

	// Managed worker env must be rejected even with a TTY.
	tty = true
	t.Setenv("WECOM_CHANNEL_CONTEXT", "engineering")
	if _, _, err := runRootWithIO(context.Background(), rt, "a\n", "--config-dir", cfgDir, "proposal", "review"); e.Safe(err).Code != "PROFILE_CONNECTION_CONFLICT" {
		t.Fatalf("expected PROFILE_CONNECTION_CONFLICT in managed worker env, got %v", err)
	}
	t.Setenv("WECOM_CHANNEL_CONTEXT", "")

	t.Setenv("WECOM_CHANNEL_SOCKET", agentSock)
	if _, _, err := runRootWithIO(context.Background(), rt, "a\n", "--socket", adminSock, "proposal", "review"); e.Safe(err).Code != "PROFILE_CONNECTION_CONFLICT" {
		t.Fatalf("expected managed socket environment to block interactive review, got %v", err)
	}
	t.Setenv("WECOM_CHANNEL_SOCKET", "")

	// Read-only CLI env blocks approval until --allow-writes is passed.
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "true")
	if _, _, err := runRootWithIO(context.Background(), rt, "a\n", "--config-dir", cfgDir, "proposal", "review"); e.Safe(err).Code != "READONLY_BLOCKED" {
		t.Fatalf("expected READONLY_BLOCKED when WECOM_CHANNEL_CLI_READ_ONLY=true, got %v", err)
	}
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "")

	// Agent socket passed via --socket still fails with POLICY_DENIED.
	if _, _, err := runRootWithIO(context.Background(), rt, "a\n", "--socket", agentSock, "proposal", "review"); e.Safe(err).Code != "POLICY_DENIED" {
		t.Fatalf("expected POLICY_DENIED on agent socket review, got %v", err)
	}

	// Interactive review via unified serve auto-discovers admin_socket:
	// approve #1, reject #2, default Enter (skip) #3.
	out, errOut, err := runRootWithIO(context.Background(), rt, "a\nr\n\n", "--config-dir", cfgDir, "proposal", "review")
	if err != nil {
		t.Fatalf("proposal review failed: %v stderr=%s", err, errOut)
	}
	var summary struct {
		Reviewed         int              `json:"reviewed"`
		Approved         int              `json:"approved"`
		Rejected         int              `json:"rejected"`
		Skipped          int              `json:"skipped"`
		Failed           int              `json:"failed"`
		PendingRemaining int              `json:"pending_remaining"`
		Results          []map[string]any `json:"results"`
	}
	if err := json.Unmarshal([]byte(out), &summary); err != nil {
		t.Fatalf("invalid review JSON output: %v raw=%s", err, out)
	}
	if summary.Reviewed != 3 || summary.Approved != 1 || summary.Rejected != 1 || summary.Skipped != 1 || summary.Failed != 0 || summary.PendingRemaining != 1 {
		t.Fatalf("unexpected review summary: %+v", summary)
	}
	if !strings.Contains(errOut, "Engineering") || !strings.Contains(errOut, "Digest:") {
		t.Fatalf("expected channel and digest in stderr preview, got: %s", errOut)
	}

	for _, detail := range []string{"Image media_id: review-image", "File notes: review-file", "Mention m: member-1", "Notify all channel members", `Feedback ID: "weekly 反馈\nnext"`} {
		if !strings.Contains(errOut, detail) {
			t.Fatalf("missing review detail %q", detail)
		}
	}

	// Explicit --socket <admin_socket> reviews the single remaining pending proposal.
	out2, _, err := runRootWithIO(context.Background(), rt, "a\n", "--socket", adminSock, "proposal", "review")
	if err != nil {
		t.Fatalf("explicit socket proposal review failed: %v", err)
	}
	if err := json.Unmarshal([]byte(out2), &summary); err != nil || summary.Approved != 1 || summary.PendingRemaining != 0 {
		t.Fatalf("unexpected second review summary: err=%v %+v", err, summary)
	}

	// Reviewing again when no pending proposals remain succeeds with 0 reviewed.
	out3, errOut3, err := runRootWithIO(context.Background(), rt, "", "--config-dir", cfgDir, "proposal", "review")
	if err != nil || !strings.Contains(errOut3, "No pending proposals.") || !strings.Contains(out3, `"reviewed": 0`) {
		t.Fatalf("expected empty review summary, err=%v out=%s stderr=%s", err, out3, errOut3)
	}

	api.mu.Lock()
	sends := len(api.sent)
	api.mu.Unlock()
	if sends != 2 {
		t.Fatalf("expected 2 total approved sends, got %d", sends)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve exit error: %v", err)
	}
}

func TestDirectWriteViaRunningServeAndGuards(t *testing.T) {
	base, err := os.MkdirTemp("", "wcc-dw-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	cfgDir := filepath.Join(base, "cfg")
	dataDir := filepath.Join(base, "d")

	// Start with default read_only profile.
	p := config.DefaultProfile("bot-dw")
	p.DataDir = dataDir
	p.Polling.IntervalSeconds = 30
	p.Channels = []config.ProfileChannel{{ID: "ch-dw", Name: "Engineering", Selected: true}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	api := &scriptPollAPI{allowSend: true}
	creds := newMemProfileCreds()
	_, _ = creds.Save("bot-dw", "secret-dw")
	rt := profileRuntime{
		credentials: func(string) profileCredentials { return creds },
		client:      func(string, string, transport.Config) (apiclient.Client, error) { return api, nil },
	}

	// Guard 1: read_only channel refuses direct write before network/credentials.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "blocked", "--yes"); e.Safe(err).Code != "READONLY_BLOCKED" {
		t.Fatalf("expected READONLY_BLOCKED on default read-only channel, got %v", err)
	}

	// Guard 2: writable channel in default proposal mode refuses direct write.
	writable := false
	p.Channels[0].ReadOnly = &writable
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "proposal-only", "--yes"); e.Safe(err).Code != "DIRECT_WRITE_DISABLED" {
		t.Fatalf("expected DIRECT_WRITE_DISABLED when write_mode=proposal, got %v", err)
	}

	// Enable write_mode=direct via `serve --channel Engineering --write-mode direct --save`.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, runErr := runRootWithRuntime(ctx, rt, "--config-dir", cfgDir, "serve", "--channel", "Engineering", "--write-mode", "direct", "--save")
		done <- runErr
	}()

	var agentSock string
	waitFor(t, 8*time.Second, func() bool {
		out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "status")
		if err != nil {
			return false
		}
		var rep struct {
			Running  bool            `json:"running"`
			Channels []ChannelStatus `json:"channels"`
		}
		if json.Unmarshal([]byte(out), &rep) != nil || !rep.Running || len(rep.Channels) != 1 || rep.Channels[0].State != "healthy" {
			return false
		}
		if rep.Channels[0].WriteMode != config.WriteModeDirect {
			return false
		}
		agentSock = rep.Channels[0].AgentSocket
		return agentSock != ""
	}, "serve startup with write_mode=direct")

	// Profile persisted write_mode=direct.
	savedProfile, exists, err := config.LoadProfile(cfgDir, false)
	if err != nil || !exists || savedProfile.Channels[0].EffectiveWriteMode() != config.WriteModeDirect {
		t.Fatalf("expected write_mode=direct saved in profile.yaml, got exists=%v err=%v ch=%+v", exists, err, savedProfile.Channels)
	}

	// Guard 3: agent.sock STILL rejects write.direct over Unix socket!
	if _, err := broker.Call(context.Background(), agentSock, broker.Request{
		Operation: "write.direct",
		Write:     &apiclient.WriteRequest{Kind: "post", Channel: "ch-dw", Content: "bypass", Key: "bypass-k1"},
		Yes:       true,
	}); e.Safe(err).Code != "POLICY_DENIED" {
		t.Fatalf("expected POLICY_DENIED for direct write on agent.sock, got %v", err)
	}

	// Guard 4: managed worker env rejects post create.
	t.Setenv("WECOM_CHANNEL_SOCKET", agentSock)
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "worker", "--yes"); e.Safe(err).Code != "PROFILE_CONNECTION_CONFLICT" {
		t.Fatalf("expected PROFILE_CONNECTION_CONFLICT with WECOM_CHANNEL_SOCKET set, got %v", err)
	}
	t.Setenv("WECOM_CHANNEL_SOCKET", "")

	// Dry-run previews plan without sending or mutating state.
	dryOut, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "Preview body", "--dry-run")
	if err != nil || !strings.Contains(dryOut, `"dry_run": true`) || !strings.Contains(dryOut, `"key_auto_generated": true`) {
		t.Fatalf("dry-run direct post failed: err=%v out=%s", err, dryOut)
	}

	// Missing --yes fails with CONFIRM_REQUIRED.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "No confirm"); e.Safe(err).Code != "CONFIRM_REQUIRED" {
		t.Fatalf("expected CONFIRM_REQUIRED without --yes, got %v", err)
	}

	// Direct post via --stdin with explicit key succeeds.
	postOut, _, err := runRootWithIO(context.Background(), rt, "# Doc 11.11\nSummary", "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--key", "doc-11-11", "--stdin", "--yes")
	if err != nil || !strings.Contains(postOut, `"status": "sent"`) || !strings.Contains(postOut, `"remote_id": "remote-doc-11-11"`) {
		t.Fatalf("direct post create failed: err=%v out=%s", err, postOut)
	}

	// Replaying the exact same key is blocked by the ledger (no duplicate send).
	if _, _, err := runRootWithIO(context.Background(), rt, "# Doc 11.11\nSummary", "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--key", "doc-11-11", "--stdin", "--yes"); e.Safe(err).Code != "PROPOSAL_TERMINAL" {
		t.Fatalf("expected PROPOSAL_TERMINAL on replayed key, got %v", err)
	}

	// Direct reply (auto-generated key, omitted --channel resolved from current context) succeeds.
	replyOut, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "reply", "create", "--post", "remote-doc-11-11", "--text", "Follow-up", "--yes")
	if err != nil || !strings.Contains(replyOut, `"status": "sent"`) {
		t.Fatalf("direct reply create failed: err=%v out=%s", err, replyOut)
	}

	// Direct native reaction set succeeds.
	reactOut, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "reaction", "set", "--post", "remote-doc-11-11", "--emoji-type", "1", "--action", "add", "--yes")
	if err != nil || !strings.Contains(reactOut, `"status": "sent"`) {
		t.Fatalf("direct reaction set failed: err=%v out=%s", err, reactOut)
	}

	api.mu.Lock()
	sends := len(api.sent)
	api.mu.Unlock()
	if sends != 3 {
		t.Fatalf("expected 3 total direct sends (post + reply + reaction), got %d", sends)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve exit error: %v", err)
	}
}

type directStandaloneAPI struct {
	scriptPollAPI
	channels []apiclient.Topic
}

func (a *directStandaloneAPI) Read(ctx context.Context, q apiclient.Query) (apiclient.Page, error) {
	if q.Operation == "channel.list" {
		items := make([]apiclient.Record, 0, len(a.channels))
		for _, ch := range a.channels {
			items = append(items, apiclient.Untrusted(ch, ch.ID, "", ""))
		}
		return apiclient.Page{Items: items}, nil
	}
	return a.scriptPollAPI.Read(ctx, q)
}

func TestDirectWriteStandaloneWithoutServe(t *testing.T) {
	base, err := os.MkdirTemp("", "wcc-dws-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	cfgDir := filepath.Join(base, "cfg")
	dataDir := filepath.Join(base, "d")

	writable := false
	p := config.DefaultProfile("bot-dws")
	p.DataDir = dataDir
	p.Channels = []config.ProfileChannel{{ID: "ch-dws", Name: "Docs", Selected: true, ReadOnly: &writable, WriteMode: config.WriteModeDirect}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	api := &directStandaloneAPI{
		scriptPollAPI: scriptPollAPI{allowSend: true},
		channels:      []apiclient.Topic{{ID: "ch-dws", Name: "Docs Renamed"}},
	}
	creds := newMemProfileCreds()
	_, _ = creds.Save("bot-dws", "secret-dws")
	rt := profileRuntime{
		credentials: func(string) profileCredentials { return creds },
		client:      func(string, string, transport.Config) (apiclient.Client, error) { return api, nil },
	}

	// WECOM_CHANNEL_CLI_READ_ONLY=true blocks direct publish until --allow-writes is supplied.
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "true")
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Docs", "--key", "standalone-ro", "--text", "Blocked by RO env", "--yes"); e.Safe(err).Code != "READONLY_BLOCKED" {
		t.Fatalf("expected READONLY_BLOCKED under WECOM_CHANNEL_CLI_READ_ONLY=true, got %v", err)
	}
	if out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "--allow-writes", "post", "create", "--channel", "Docs", "--key", "standalone-ro", "--text", "Allowed with flag", "--yes"); err != nil || !strings.Contains(out, `"status": "sent"`) {
		t.Fatalf("expected --allow-writes to override WECOM_CHANNEL_CLI_READ_ONLY, got err=%v out=%s", err, out)
	}
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "")

	// Direct publish works even when `serve` is not running, persisting to the same channel ledger.
	out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Docs", "--key", "standalone-1", "--text", "Standalone post", "--yes")
	if err != nil || !strings.Contains(out, `"status": "sent"`) || !strings.Contains(out, `"remote_id": "remote-standalone-1"`) {
		t.Fatalf("standalone direct post failed: err=%v out=%s", err, out)
	}

	// Replay with same key fails closed against persisted ledger.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Docs", "--key", "standalone-1", "--text", "Standalone post", "--yes"); e.Safe(err).Code != "PROPOSAL_TERMINAL" {
		t.Fatalf("expected PROPOSAL_TERMINAL on standalone replay, got %v", err)
	}

	// connect refresh preserves write_mode=direct across channel re-discovery.
	if _, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "connect", "--bot-id", "bot-dws"); err != nil {
		t.Fatalf("connect refresh failed: %v", err)
	}
	refreshed, exists, err := config.LoadProfile(cfgDir, false)
	if err != nil || !exists || refreshed.Channels[0].Name != "Docs Renamed" || refreshed.Channels[0].EffectiveWriteMode() != config.WriteModeDirect {
		t.Fatalf("expected write_mode=direct preserved across connect refresh, got %+v", refreshed.Channels)
	}
}

func TestStaleServeWriteModeReportsRestartHint(t *testing.T) {
	base, err := os.MkdirTemp("", "wcc-stale-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	cfgDir := filepath.Join(base, "cfg")
	dataDir := filepath.Join(base, "d")

	writable := false
	p := config.DefaultProfile("bot-stale")
	p.DataDir = dataDir
	p.Polling.IntervalSeconds = 30
	p.Channels = []config.ProfileChannel{{ID: "ch-stale", Name: "Engineering", Selected: true, ReadOnly: &writable, WriteMode: config.WriteModeProposal}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	api := &scriptPollAPI{allowSend: true}
	creds := newMemProfileCreds()
	_, _ = creds.Save("bot-stale", "secret-stale")
	rt := profileRuntime{
		credentials: func(string) profileCredentials { return creds },
		client:      func(string, string, transport.Config) (apiclient.Client, error) { return api, nil },
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, runErr := runRootWithRuntime(ctx, rt, "--config-dir", cfgDir, "serve")
		done <- runErr
	}()

	waitFor(t, 8*time.Second, func() bool {
		out, _, err := runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "status")
		if err != nil {
			return false
		}
		var rep struct {
			Running  bool            `json:"running"`
			Channels []ChannelStatus `json:"channels"`
		}
		return json.Unmarshal([]byte(out), &rep) == nil && rep.Running && len(rep.Channels) == 1 && rep.Channels[0].State == "healthy"
	}, "serve startup in proposal mode")

	// Edit profile.yaml to direct WITHOUT restarting serve.
	p.Channels[0].WriteMode = config.WriteModeDirect
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}

	_, _, err = runRootWithRuntime(context.Background(), rt, "--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--text", "Needs restart", "--yes")
	ce := e.Safe(err)
	if ce.Code != "DIRECT_WRITE_DISABLED" || !strings.Contains(ce.Hint, "Restart") {
		t.Fatalf("expected DIRECT_WRITE_DISABLED with restart hint, got %+v", ce)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve exit error: %v", err)
	}
}
