package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"path/filepath"
	"strings"

	"github.com/angelmsger/agent-cli-kit/output"
	"github.com/angelmsger/wecom-channel-cli/internal/broker"
	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/internal/securefs"
	"github.com/angelmsger/wecom-channel-cli/internal/state"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/spf13/cobra"
)

func generateDirectKey() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", e.New(e.CategoryInternal, "KEY_GENERATION_FAILED", "Could not generate a write idempotency key.")
	}
	return "direct-" + hex.EncodeToString(b[:]), nil
}

func resolveProfileChannel(p config.Profile, saved []config.ClientContext, currentCtx, selector string) (config.ProfileChannel, string, error) {
	if len(p.Channels) == 0 {
		return config.ProfileChannel{}, "", e.New(e.CategoryConfig, "NO_CHANNELS_DISCOVERED", "No channels are saved in profile.yaml. Run `wecom-channel-cli connect` first.")
	}
	ctxNames := resolveChannelContexts(p.Bot, p.Channels, saved)
	want := strings.TrimSpace(selector)
	if want != "" {
		var byName []int
		for i, ch := range p.Channels {
			if ch.ID == want || ctxNames[i] == want || (ch.Context != "" && ch.Context == want) {
				return ch, ctxNames[i], nil
			}
			if ch.Name == want {
				byName = append(byName, i)
			}
		}
		if len(byName) == 1 {
			idx := byName[0]
			return p.Channels[idx], ctxNames[idx], nil
		}
		if len(byName) > 1 {
			ids := make([]string, 0, len(byName))
			for _, idx := range byName {
				ids = append(ids, p.Channels[idx].ID)
			}
			return config.ProfileChannel{}, "", e.New(e.CategoryUsage, "CHANNEL_NAME_AMBIGUOUS", "Several channels share this name; pass --channel with its topic_id or context name.").
				WithDetails(map[string]any{"channel_ids": ids})
		}
		return config.ProfileChannel{}, "", e.New(e.CategoryNotFound, "CHANNEL_NAME_UNKNOWN", "The channel name, context, or ID was not found in profile.yaml. Refresh with `wecom-channel-cli connect`.")
	}

	if currentCtx != "" {
		for i, name := range ctxNames {
			if name == currentCtx {
				return p.Channels[i], name, nil
			}
		}
	}
	var selectedIdx []int
	var directIdx []int
	for i, ch := range p.Channels {
		if ch.Selected {
			selectedIdx = append(selectedIdx, i)
		}
		if ch.EffectiveWriteMode() == config.WriteModeDirect {
			directIdx = append(directIdx, i)
		}
	}
	if len(selectedIdx) == 1 {
		idx := selectedIdx[0]
		return p.Channels[idx], ctxNames[idx], nil
	}
	if len(directIdx) == 1 {
		idx := directIdx[0]
		return p.Channels[idx], ctxNames[idx], nil
	}
	names := make([]string, 0, len(p.Channels))
	for i, ch := range p.Channels {
		names = append(names, ctxNames[i]+" ("+ch.ID+")")
	}
	return config.ProfileChannel{}, "", e.New(e.CategoryUsage, "CHANNEL_REQUIRED", "Select a target channel with --channel NAME, context name, or topic_id.").
		WithDetails(map[string]any{"channels": names})
}

func (s *appState) directTextCommand(kind string, runtime profileRuntime) *cobra.Command {
	w := apiclient.WriteRequest{Kind: kind}
	var channelSel, text, dataDir string
	var stdin, yes, dry, strictFS bool
	short := "Operator-only: publish a " + kind + " directly when profile.yaml enables write_mode=direct"
	example := "  wecom-channel-cli post create --channel Engineering --key doc-2026-11-11 --stdin --yes < notes.md\n" +
		"  wecom-channel-cli post create --channel Engineering --text \"Status update\" --dry-run"
	if kind == "reply" {
		example = "  wecom-channel-cli reply create --channel Engineering --post POST_ID --key reply-1 --stdin --yes < reply.md\n" +
			"  wecom-channel-cli reply create --channel Engineering --post POST_ID --text \"Looks good\" --dry-run"
	}
	cmd := &cobra.Command{
		Use:   "create",
		Short: short,
		Args:  cobra.NoArgs,
		Long: "Publish a " + kind + " directly in a trusted local operator session without a separate\n" +
			"approval round-trip. Requires `read_only: false` and `write_mode: direct` on the\n" +
			"target channel in profile.yaml (for example: `wecom-channel-cli serve --channel NAME --write-mode direct --save`).\n" +
			"Rejected in managed worker environments (WECOM_CHANNEL_SOCKET / WECOM_CHANNEL_CONTEXT).\n" +
			"Still records every send in the channel's durable proposal ledger (sending -> sent/uncertain)\n" +
			"for idempotency and crash reconciliation.",
		Example: example,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if stdin == cmd.Flags().Changed("text") {
				return e.New(e.CategoryUsage, "CONTENT_REQUIRED", "Choose exactly one of --text or --stdin.")
			}
			if stdin {
				b, err := io.ReadAll(io.LimitReader(cmd.InOrStdin(), 20481))
				if err != nil || len(b) > 20480 {
					return e.New(e.CategoryUsage, "CONTENT_LIMIT", "Content exceeds 20480 bytes or cannot be read.")
				}
				text = string(b)
			}
			w.Content = text
			return s.runDirectWrite(cmd, runtime, w, channelSel, dataDir, yes, dry, strictFS)
		},
	}
	cmd.Flags().StringVar(&channelSel, "channel", "", "Target channel name, context, or topic_id from profile.yaml (optional when unambiguous)")
	if kind == "reply" {
		cmd.Flags().StringVar(&w.Post, "post", "", "Exact post ID")
		cmd.Flags().StringVar(&w.ParentReply, "parent-reply", "", "Optional exact parent reply ID")
		cmd.Flags().StringVar(&w.Event, "event", "", "Optional authenticated mention event ID")
	}
	cmd.Flags().StringVar(&w.Key, "key", "", "Optional caller-chosen idempotency key (recommended for retryable scripts; auto-generated if omitted)")
	cmd.Flags().StringVar(&text, "text", "", "Exact text to publish; use --stdin to avoid shell quoting and argv exposure")
	cmd.Flags().BoolVar(&stdin, "stdin", false, "Read exact content from stdin")
	cmd.Flags().BoolVar(&yes, "yes", false, "Confirm direct publication to WeCom")
	cmd.Flags().BoolVar(&dry, "dry-run", false, "Preview the exact request plan without writing state or sending")
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Optional private data directory override")
	cmd.Flags().BoolVar(&strictFS, "strict-fs", false, "Enforce full ancestor directory checks up to /")
	return cmd
}

func (s *appState) directReactionCommand(runtime profileRuntime) *cobra.Command {
	w := apiclient.WriteRequest{Kind: "reaction"}
	var channelSel, dataDir string
	var yes, dry, strictFS bool
	cmd := &cobra.Command{
		Use:   "set",
		Short: "Operator-only: directly add or remove a native reaction when profile.yaml enables write_mode=direct",
		Args:  cobra.NoArgs,
		Long: "Add or remove a native post_emoji reaction directly in a trusted local operator session.\n" +
			"Requires `read_only: false` and `write_mode: direct` on the target channel in profile.yaml.\n" +
			"Rejected in managed worker environments (WECOM_CHANNEL_SOCKET / WECOM_CHANNEL_CONTEXT).\n" +
			"Still records every write in the channel's durable proposal ledger.",
		Example: "  wecom-channel-cli reaction set --channel Engineering --post POST_ID --emoji-type 1 --action add --yes\n" +
			"  wecom-channel-cli reaction set --channel Engineering --post POST_ID --emoji-type 1 --action remove --dry-run",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return s.runDirectWrite(cmd, runtime, w, channelSel, dataDir, yes, dry, strictFS)
		},
	}
	f := cmd.Flags()
	f.StringVar(&channelSel, "channel", "", "Target channel name, context, or topic_id from profile.yaml (optional when unambiguous)")
	f.StringVar(&w.Post, "post", "", "Exact post ID to react to or containing the target reply")
	f.StringVar(&w.Reply, "reply", "", "Optional exact reply ID; omit to react to the post")
	f.IntVar(&w.EmojiType, "emoji-type", 0, "Native enum value from reaction types (not a Unicode emoji)")
	f.StringVar(&w.Action, "action", "", "Required: add or remove this bot's native reaction")
	f.StringVar(&w.Event, "event", "", "Optional matching authenticated mention event ID")
	f.StringVar(&w.Key, "key", "", "Optional caller-chosen idempotency key (auto-generated if omitted)")
	f.BoolVar(&yes, "yes", false, "Confirm direct native reaction write to WeCom")
	f.BoolVar(&dry, "dry-run", false, "Preview the exact native action without writing state or sending")
	f.StringVar(&dataDir, "data-dir", "", "Optional private data directory override")
	f.BoolVar(&strictFS, "strict-fs", false, "Enforce full ancestor directory checks up to /")
	return cmd
}

func (s *appState) runDirectWrite(cmd *cobra.Command, runtime profileRuntime, w apiclient.WriteRequest, channelSel, dataDir string, yes, dry, strictFS bool) error {
	skillDriftNotice(cmd)
	dir, err := s.profileOperatorDir(cmd)
	if err != nil {
		return err
	}
	p, exists, err := config.LoadProfile(dir, strictFS)
	if err != nil {
		return err
	}
	if !exists || p.Bot == "" {
		return profileMissingError()
	}
	savedClients, err := config.ReadClients(dir)
	if err != nil {
		return err
	}
	ch, ctxName, err := resolveProfileChannel(p, savedClients.Contexts, savedClients.Current, channelSel)
	if err != nil {
		return err
	}
	switch ch.EffectiveWriteMode() {
	case config.WriteModeReadOnly:
		return e.New(e.CategoryPermission, "READONLY_BLOCKED", "This channel is configured as read-only in profile.yaml.").
			WithHint("Enable direct writes with `wecom-channel-cli serve --channel " + ch.Name + " --write-mode direct --save` (or proposal writes with `--write-mode proposal`).")
	case config.WriteModeProposal:
		return e.New(e.CategoryPermission, "DIRECT_WRITE_DISABLED", "Direct writes are disabled for this channel (write_mode=proposal).").
			WithHint("Use `" + w.Kind + " propose` + `proposal review`, or explicitly enable direct writes with `wecom-channel-cli serve --channel " + ch.Name + " --write-mode direct --save`.")
	}

	w.Channel = ch.ID
	keyAuto := false
	if w.Key == "" {
		keyAuto = true
		if dry {
			w.Key = "direct-preview-auto"
		} else {
			w.Key, err = generateDirectKey()
			if err != nil {
				return err
			}
		}
	}
	plan, err := apiclient.BuildWrite(w)
	if err != nil {
		return err
	}
	if dry {
		return s.emit(cmd, map[string]any{
			"dry_run":            true,
			"direct_write":       true,
			"channel":            ch.Name,
			"channel_id":         ch.ID,
			"context":            ctxName,
			"write_mode":         config.WriteModeDirect,
			"key_auto_generated": keyAuto,
			"request":            w,
			"plan":               plan,
		})
	}
	if err := s.guard("write.direct"); err != nil {
		return err
	}
	if !yes {
		return e.New(e.CategoryPermission, "CONFIRM_REQUIRED", "Direct publishing requires explicit --yes confirmation (or preview with --dry-run).")
	}

	resolvedData, st, running, hasSnapshot, err := s.loadServeStatus(dir, dataDir, strictFS)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), s.timeout)
	defer cancel()

	// When unified `serve` is already running and owns this channel's ledger lock,
	// route the direct write over that channel's private admin_socket.
	if running && hasSnapshot {
		for _, live := range st.Channels {
			if live.ChannelID == ch.ID && live.AdminSocket != "" {
				resp, callErr := broker.Call(ctx, live.AdminSocket, broker.Request{
					Context:   live.Context,
					Bot:       p.Bot,
					Channel:   ch.ID,
					Operation: "write.direct",
					Write:     &w,
					Yes:       true,
				})
				if callErr != nil {
					if ce := e.Safe(callErr); ce.Code == "DIRECT_WRITE_DISABLED" {
						return e.New(e.CategoryPermission, "DIRECT_WRITE_DISABLED", "The running `serve` daemon has not loaded write_mode=direct for this channel yet.").
							WithHint("Restart `wecom-channel-cli serve` to apply write_mode=direct from profile.yaml, or use propose + proposal review.")
					}
					return callErr
				}
				return output.Emit(resp.Item, output.Options{Format: s.format, Writer: cmd.OutOrStdout(), NoticeWriter: cmd.ErrOrStderr()})
			}
		}
	}

	// Standalone one-shot operator execution when `serve` is not serving this channel:
	// uses the exact same private channel ledger, Broker.directWrite, and stored secret.
	resolvedData, err = securefs.EnsurePrivateDir(resolvedData, strictFS)
	if err != nil {
		return err
	}
	slug := config.ChannelStateSlug(p.Bot, ch.ID)
	chDir := filepath.Join(resolvedData, "channels", slug)
	agentSock, adminSock, err := config.ChannelSocketPaths(resolvedData, slug)
	if err != nil {
		return err
	}
	var store *state.Store
	if strictFS {
		store, err = state.Open(chDir, p.Bot, ch.ID)
	} else {
		store, err = state.OpenRelaxed(chDir, p.Bot, ch.ID)
	}
	if err != nil {
		return err
	}
	defer store.Close()

	secret, _, err := loadProfileSecret(cmd, p.Bot, runtime.credentials(dir), false)
	if err != nil {
		return err
	}
	api, err := runtime.client(p.Bot, secret, p.TransportConfig())
	if err != nil {
		return err
	}
	bcfg := buildChannelBrokerConfig(p, ch, ctxName, chDir, agentSock, adminSock)
	b := broker.New(bcfg, store, api, nil)
	resp, err := b.Handle(ctx, broker.Request{
		Context:   ctxName,
		Bot:       p.Bot,
		Channel:   ch.ID,
		Operation: "write.direct",
		Write:     &w,
		Yes:       true,
	}, true)
	if err != nil {
		return err
	}
	if resp.Item != nil {
		resp.Item.Source.Context = ctxName
	}
	return output.Emit(resp.Item, output.Options{Format: s.format, Writer: cmd.OutOrStdout(), NoticeWriter: cmd.ErrOrStderr()})
}
