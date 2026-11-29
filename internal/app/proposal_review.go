package app

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/angelmsger/agent-cli-kit/output"
	"github.com/angelmsger/agent-cli-kit/terminal"
	"github.com/angelmsger/wecom-channel-cli/internal/broker"
	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/internal/securefs"
	"github.com/angelmsger/wecom-channel-cli/internal/state"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/spf13/cobra"
)

func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func decodeProposal(raw any) (state.Proposal, bool) {
	switch v := raw.(type) {
	case state.Proposal:
		return v, true
	case *state.Proposal:
		if v == nil {
			return state.Proposal{}, false
		}
		return *v, true
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return state.Proposal{}, false
	}
	var p state.Proposal
	if err := json.Unmarshal(b, &p); err != nil {
		return state.Proposal{}, false
	}
	return p, true
}

func listAllProposals(ctx context.Context, socket string, base broker.Request) ([]state.Proposal, error) {
	var all []state.Proposal
	seen := map[string]bool{}
	cursor := ""
	for {
		req := base
		req.Operation = "approval.list"
		req.ID = ""
		req.Digest = ""
		req.Yes = false
		req.DryRun = false
		req.Outcome = ""
		req.RemoteID = ""
		req.Query = apiclient.Query{Limit: 10, Cursor: cursor}
		resp, err := broker.Call(ctx, socket, req)
		if err != nil {
			return nil, err
		}
		if resp.Page == nil {
			break
		}
		for _, rec := range resp.Page.Items {
			p, ok := decodeProposal(rec.Data)
			if !ok || p.ID == "" || seen[p.ID] {
				continue
			}
			seen[p.ID] = true
			all = append(all, p)
		}
		if !resp.Page.HasMore || resp.Page.Next == "" {
			break
		}
		cursor = resp.Page.Next
	}
	return all, nil
}

// callProposalAction executes approval.approve/reject/resolve while allowing
// operators to omit the redundant --digest (since proposal ID == digest) and
// optionally pass a unique 8+ hex character prefix on the operator socket.
func (s *appState) callProposalAction(cmd *cobra.Command, r broker.Request) error {
	r.ReviewedContent = r.Operation == "approval.approve"
	skillDriftNotice(cmd)
	if !r.DryRun && strings.HasPrefix(r.Operation, "approval.") && r.Operation != "approval.list" {
		if err := s.guard(r.Operation); err != nil {
			return err
		}
	}
	socket, err := s.resolve(cmd, &r)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), s.timeout)
	defer cancel()

	if r.ID != "" {
		switch {
		case len(r.ID) == 64 && isLowerHex(r.ID):
			if !cmd.Flags().Changed("digest") {
				r.Digest = r.ID
			}
		case len(r.ID) >= 8 && len(r.ID) < 64 && isLowerHex(r.ID):
			proposals, listErr := listAllProposals(ctx, socket, r)
			if listErr != nil {
				return listErr
			}
			var matches []state.Proposal
			for _, p := range proposals {
				if strings.HasPrefix(p.ID, r.ID) {
					matches = append(matches, p)
				}
			}
			switch len(matches) {
			case 0:
				return e.New(e.CategoryNotFound, "NOT_FOUND", "No retained proposal matches this ID prefix.")
			case 1:
				r.ID = matches[0].ID
				if !cmd.Flags().Changed("digest") {
					r.Digest = matches[0].Digest
				}
			default:
				prefixes := make([]string, 0, len(matches))
				for _, m := range matches {
					if len(m.ID) > 12 {
						prefixes = append(prefixes, m.ID[:12])
					} else {
						prefixes = append(prefixes, m.ID)
					}
				}
				return e.New(e.CategoryConflict, "AMBIGUOUS_PROPOSAL_ID", "Several retained proposals match this prefix; supply more characters or the full ID.").
					WithDetails(map[string]any{"matches": prefixes})
			}
		}
	}

	resp, err := broker.Call(ctx, socket, r)
	if err != nil {
		return err
	}
	opt := output.Options{Format: s.format, Writer: cmd.OutOrStdout(), NoticeWriter: cmd.ErrOrStderr()}
	if resp.Page != nil {
		return output.EmitList(resp.Page.Items, resp.Page.Next, resp.Page.HasMore, opt)
	}
	return output.Emit(resp.Item, opt)
}

// sanitizeTerminalText strips/escapes terminal escape sequences, control
// characters (except newline and tab), and Unicode bidi overrides so untrusted
// proposal text cannot spoof the operator's review terminal.
func sanitizeTerminalText(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r == '\n' || r == '\t':
			b.WriteRune(r)
		case r == '\r':
			continue
		case r == 0x1b || unicode.IsControl(r) ||
			r == '\u061c' || r == '\u200e' || r == '\u200f' ||
			(r >= '\u202a' && r <= '\u202e') || (r >= '\u2066' && r <= '\u2069'):
			fmt.Fprintf(&b, "\\u%04x", r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

type reviewTarget struct {
	label     string
	channelID string
	context   string
	bot       string
	socket    string
}

type pendingReviewItem struct {
	target   reviewTarget
	proposal state.Proposal
}

func (s *appState) loadServeStatus(dir, dataDir string, strictFS bool) (string, ServiceStatus, bool, bool, error) {
	resolvedData := dataDir
	if resolvedData == "" {
		p, exists, err := config.LoadProfile(dir, strictFS)
		if err != nil {
			return "", ServiceStatus{}, false, false, err
		}
		if exists {
			resolvedData = p.EffectiveDataDir(dir)
		} else {
			resolvedData = filepath.Join(dir, "data")
		}
	}
	var st ServiceStatus
	if _, err := os.Lstat(resolvedData); os.IsNotExist(err) {
		return resolvedData, st, false, false, nil
	}
	resolvedData, err := securefs.EnsurePrivateDir(resolvedData, strictFS)
	if err != nil {
		return "", st, false, false, err
	}
	running, err := securefs.ProbeLock(filepath.Join(resolvedData, "serve.lock"))
	if err != nil {
		return "", st, false, false, e.New(e.CategoryConfig, "SERVICE_LOCK_UNREADABLE", "Could not verify the daemon lock in the selected data directory.")
	}
	if !running {
		return resolvedData, st, false, false, nil
	}
	raw, err := securefs.ReadPrivateFile(filepath.Join(resolvedData, "status.json"), 8<<20, false, strictFS)
	if err != nil || json.Unmarshal(raw, &st) != nil || st.Version != 1 {
		return "", st, true, false, e.New(e.CategoryConflict, "SERVICE_STATUS_UNAVAILABLE", "The daemon holds the lock but its private status snapshot is unavailable. Check service status before retrying.")
	}
	return resolvedData, st, true, true, nil
}

func matchChannelStatus(channels []ChannelStatus, selector string) ([]ChannelStatus, error) {
	if strings.TrimSpace(selector) == "" {
		return channels, nil
	}
	want := strings.TrimSpace(selector)
	var byName []ChannelStatus
	for _, ch := range channels {
		if ch.ChannelID == want || ch.Context == want {
			return []ChannelStatus{ch}, nil
		}
		if ch.Name == want {
			byName = append(byName, ch)
		}
	}
	if len(byName) == 1 {
		return byName, nil
	}
	if len(byName) > 1 {
		ids := make([]string, 0, len(byName))
		for _, ch := range byName {
			ids = append(ids, ch.ChannelID)
		}
		return nil, e.New(e.CategoryUsage, "CHANNEL_NAME_AMBIGUOUS", "Several served channels have this name; pass --channel with its topic_id or context name.").
			WithDetails(map[string]any{"channel_ids": ids})
	}
	return nil, e.New(e.CategoryNotFound, "CHANNEL_NAME_UNKNOWN", "No active served channel matches --channel. Check `wecom-channel-cli status`.")
}

func (s *appState) proposalReviewCommand(runtime profileRuntime) *cobra.Command {
	var channelSel, dataDir string
	var strictFS bool

	cmd := &cobra.Command{
		Use:   "review",
		Short: "Operator-only interactive review of pending proposals (approve, reject, or skip one by one)",
		Args:  cobra.NoArgs,
		Long: "Interactively inspect and act on pending proposals in a trusted operator terminal.\n" +
			"In unified `serve` deployments, automatically locates each active channel's\n" +
			"private admin_socket from status.json (no manual --socket or repeated digest).\n" +
			"For strict multi-user `broker serve` deployments, pass --socket <operator_socket>.\n" +
			"Requires an interactive terminal, defaults to skip, and never offers approve-all.",
		Example: "  wecom-channel-cli proposal review\n" +
			"  wecom-channel-cli proposal review --channel Engineering\n" +
			"  wecom-channel-cli --socket /run/wecom-channel-admin/admin.sock proposal review",
		RunE: func(cmd *cobra.Command, _ []string) error {
			skillDriftNotice(cmd)
			if !runtime.interactive(cmd.InOrStdin()) {
				return e.New(e.CategoryUsage, "TTY_REQUIRED", "proposal review requires an interactive terminal.").
					WithHint("Run proposal review in an interactive terminal, or use proposal approve --id ID --yes on the operator socket.")
			}

			if os.Getenv("WECOM_CHANNEL_SOCKET") != "" || os.Getenv("WECOM_CHANNEL_CONTEXT") != "" {
				return e.New(e.CategoryUsage, "PROFILE_CONNECTION_CONFLICT", "Interactive review requires an operator session without WECOM_CHANNEL_SOCKET or WECOM_CHANNEL_CONTEXT.")
			}
			explicitSocket := s.socket

			var targets []reviewTarget
			if explicitSocket != "" {
				if cmd.Flags().Changed("channel") || cmd.Flags().Changed("data-dir") || cmd.Flags().Changed("strict-fs") || cmd.Flag("use-context").Changed {
					return e.New(e.CategoryUsage, "PROFILE_CONNECTION_CONFLICT", "Pass --socket alone to select the operator socket for interactive review.")
				}
				targets = []reviewTarget{{label: "operator-socket", socket: explicitSocket}}
			} else {
				dir, err := s.profileOperatorDir(cmd)
				if err != nil {
					return err
				}
				_, st, running, hasSnapshot, err := s.loadServeStatus(dir, dataDir, strictFS)
				if err != nil {
					return err
				}
				if !running || !hasSnapshot || len(st.Channels) == 0 {
					return e.New(e.CategoryConflict, "SERVICE_NOT_RUNNING", "No running `wecom-channel-cli serve` instance was found for this profile.").
						WithHint("Start `wecom-channel-cli serve` first, or pass `--socket <operator_socket>` for a `broker serve` deployment.")
				}
				matched, err := matchChannelStatus(st.Channels, channelSel)
				if err != nil {
					return err
				}
				for _, ch := range matched {
					if ch.AdminSocket == "" {
						continue
					}
					label := ch.Name
					if label == "" {
						label = ch.Context
					}
					targets = append(targets, reviewTarget{
						label:     label,
						channelID: ch.ChannelID,
						context:   ch.Context,
						bot:       st.Bot,
						socket:    ch.AdminSocket,
					})
				}
			}

			now := time.Now()
			var pending []pendingReviewItem
			for _, tgt := range targets {
				ctx, cancel := context.WithTimeout(cmd.Context(), s.timeout)
				base := broker.Request{Context: tgt.context, Bot: tgt.bot, Channel: tgt.channelID}
				proposals, err := listAllProposals(ctx, tgt.socket, base)
				cancel()
				if err != nil {
					return err
				}
				for _, p := range proposals {
					if p.Status == "pending" && p.Expires > now.Unix() {
						pending = append(pending, pendingReviewItem{target: tgt, proposal: p})
					}
				}
			}

			sort.Slice(pending, func(i, j int) bool {
				if pending[i].proposal.Created != pending[j].proposal.Created {
					return pending[i].proposal.Created < pending[j].proposal.Created
				}
				return pending[i].proposal.ID < pending[j].proposal.ID
			})

			results := make([]map[string]any, 0, len(pending))
			if len(pending) == 0 {
				fmt.Fprintln(cmd.ErrOrStderr(), "No pending proposals.")
				return s.emit(cmd, map[string]any{
					"reviewed":          0,
					"approved":          0,
					"rejected":          0,
					"skipped":           0,
					"failed":            0,
					"pending_remaining": 0,
					"results":           results,
				})
			}

			if err := s.guard("approval.approve"); err != nil {
				return err
			}

			prompter := terminal.Prompter{In: cmd.InOrStdin(), Out: cmd.ErrOrStderr()}
			approved, rejected, skipped, failed := 0, 0, 0, 0
			reviewed := 0
			errOut := cmd.ErrOrStderr()

			for i, item := range pending {
				p := item.proposal
				shortID := p.ID
				if len(shortID) > 12 {
					shortID = shortID[:12]
				}
				ttl := time.Until(time.Unix(p.Expires, 0)).Round(time.Second)
				if ttl < 0 {
					ttl = 0
				}
				fmt.Fprintf(errOut, "\n[%d/%d] %s (%s)  expires in %s\n", i+1, len(pending), shortID, sanitizeTerminalText(p.Request.Kind), ttl)
				if item.target.label != "" && item.target.label != "operator-socket" {
					fmt.Fprintf(errOut, "Channel: %s (%s)\n", sanitizeTerminalText(item.target.label), sanitizeTerminalText(p.Request.Channel))
				} else {
					fmt.Fprintf(errOut, "Channel: %s\n", sanitizeTerminalText(p.Request.Channel))
				}
				if p.Request.Post != "" {
					fmt.Fprintf(errOut, "Post:    %s\n", sanitizeTerminalText(p.Request.Post))
				}
				if p.Request.ParentReply != "" {
					fmt.Fprintf(errOut, "Parent:  %s\n", sanitizeTerminalText(p.Request.ParentReply))
				}
				if p.Request.Reply != "" {
					fmt.Fprintf(errOut, "Reply:   %s\n", sanitizeTerminalText(p.Request.Reply))
				}
				if p.Request.Event != "" {
					fmt.Fprintf(errOut, "Event:   %s\n", sanitizeTerminalText(p.Request.Event))
				}
				fmt.Fprintf(errOut, "Key:     %s\n", sanitizeTerminalText(p.Request.Key))
				fmt.Fprintf(errOut, "Digest:  %s\n", p.Digest)
				if p.Request.Kind == "reaction" {
					fmt.Fprintf(errOut, "Action:  %s emoji_type=%d\n", sanitizeTerminalText(p.Request.Action), p.Request.EmojiType)
				} else {
					for _, image := range p.Request.Images {
						fmt.Fprintf(errOut, "Image media_id: %s\n", sanitizeTerminalText(image.MediaID))
					}
					for _, f := range p.Request.Files {
						fmt.Fprintf(errOut, "File %s: %s\n", sanitizeTerminalText(f.Placeholder), sanitizeTerminalText(f.MediaID))
					}
					for _, m := range p.Request.Mentions {
						fmt.Fprintf(errOut, "Mention %s: %s\n", sanitizeTerminalText(m.Placeholder), sanitizeTerminalText(m.Member.UserID))
					}
					if p.Request.MentionAll {
						fmt.Fprintln(errOut, "Notify all channel members")
					}
					if p.Request.FeedbackID != "" {
						fmt.Fprintf(errOut, "Feedback ID: %s\n", sanitizeTerminalText(p.Request.FeedbackID))
					}
					fmt.Fprintf(errOut, "Content (%d bytes, untrusted):\n---\n%s\n---\n", len(p.Request.Content), sanitizeTerminalText(p.Request.Content))
				}

				action := "skip"
				quit := false
				for attempts := 0; attempts < 3; attempts++ {
					ans, readErr := prompter.Line("Action [a=approve, r=reject, s=skip, q=quit]", "s")
					if readErr != nil {
						quit = true
						break
					}
					switch strings.ToLower(strings.TrimSpace(ans)) {
					case "", "s", "skip":
						action = "skip"
						attempts = 3
					case "a", "approve":
						action = "approve"
						attempts = 3
					case "r", "reject":
						action = "reject"
						attempts = 3
					case "q", "quit":
						quit = true
						attempts = 3
					default:
						fmt.Fprintln(errOut, "Enter a (approve), r (reject), s (skip), or q (quit).")
					}
				}
				if quit {
					skipped += len(pending) - i
					break
				}
				reviewed++
				if action == "skip" {
					skipped++
					results = append(results, map[string]any{"id": p.ID, "channel_id": p.Request.Channel, "action": "skipped", "status": "pending"})
					continue
				}

				op := "approval.approve"
				if action == "reject" {
					op = "approval.reject"
				}
				ctx, cancel := context.WithTimeout(cmd.Context(), s.timeout)
				resp, callErr := broker.Call(ctx, item.target.socket, broker.Request{
					Context:         item.target.context,
					Bot:             item.target.bot,
					Channel:         item.target.channelID,
					Operation:       op,
					ReviewedContent: action == "approve",
					ID:              p.ID,
					Digest:          p.Digest,
					Yes:             true,
				})
				cancel()
				if callErr != nil {
					ce := e.Safe(callErr)
					failed++
					fmt.Fprintf(errOut, "Failed (%s): %s\n", ce.Code, ce.Message)
					results = append(results, map[string]any{"id": p.ID, "channel_id": p.Request.Channel, "action": action, "status": "failed", "error_code": ce.Code})
					continue
				}
				entry := map[string]any{"id": p.ID, "channel_id": p.Request.Channel, "action": action}
				if resp.Item != nil {
					if updated, ok := decodeProposal(resp.Item.Data); ok {
						entry["status"] = updated.Status
						if updated.RemoteID != "" {
							entry["remote_id"] = updated.RemoteID
						}
					}
				}
				if action == "approve" {
					approved++
					if rid, _ := entry["remote_id"].(string); rid != "" {
						fmt.Fprintf(errOut, "Approved -> sent (remote_id=%s)\n", sanitizeTerminalText(rid))
					} else {
						fmt.Fprintln(errOut, "Approved -> sent")
					}
				} else {
					rejected++
					fmt.Fprintln(errOut, "Rejected")
				}
				results = append(results, entry)
			}

			return s.emit(cmd, map[string]any{
				"reviewed":          reviewed,
				"approved":          approved,
				"rejected":          rejected,
				"skipped":           skipped,
				"failed":            failed,
				"pending_remaining": skipped,
				"results":           results,
			})
		},
	}
	cmd.Flags().StringVar(&channelSel, "channel", "", "Optional channel name, context, or topic_id to review (profile/serve mode only)")
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Optional private data directory override (profile/serve mode only)")
	cmd.Flags().BoolVar(&strictFS, "strict-fs", false, "Enforce full ancestor directory checks up to /")
	return cmd
}
