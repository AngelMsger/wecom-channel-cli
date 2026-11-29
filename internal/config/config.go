// Package config loads operator policy, never agent-supplied configuration.
package config

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/angelmsger/wecom-channel-cli/internal/securefs"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/angelmsger/wecom-channel-cli/pkg/safejson"
	"github.com/angelmsger/wecom-channel-cli/pkg/transport"
	"golang.org/x/sys/unix"
)

type Channel struct {
	ObserveAll     bool     `json:"observe_all"`
	ID             string   `json:"id"`
	Senders        []string `json:"senders"`
	ReadAll        bool     `json:"read_all"`
	AllowPosts     bool     `json:"allow_posts"`
	AllowReplies   bool     `json:"allow_replies"`
	AllowReactions bool     `json:"allow_reactions,omitempty"`
	ReactionScope  string   `json:"reaction_scope,omitempty"`
}

type Config struct {
	Name                   string    `json:"name"`
	Version                int       `json:"version"`
	Bot                    string    `json:"bot_id"`
	StateDir               string    `json:"state_dir"`
	AgentSocket            string    `json:"agent_socket"`
	AdminSocket            string    `json:"admin_socket"`
	CallbackListen         string    `json:"callback_listen"`
	ReadOnly               bool      `json:"read_only"`
	Channels               []Channel `json:"channels"`
	Events                 []string  `json:"events"`
	MaxEvents              int       `json:"max_events"`
	MaxProposals           int       `json:"max_proposals"`
	RetentionHours         int       `json:"retention_hours"`
	ProposalTTLSeconds     int       `json:"proposal_ttl_seconds"`
	RequestsPerMinute      int       `json:"requests_per_minute"`
	WatchBackend           string    `json:"watch_backend"`
	PollIntervalSeconds    int       `json:"poll_interval_seconds"`
	PollMaxRequests        int       `json:"poll_max_requests"`
	PollMaxRecords         int       `json:"poll_max_records"`
	PollConcurrency        int       `json:"poll_concurrency,omitempty"`
	UpstreamProxy          string    `json:"upstream_proxy,omitempty"`
	UpstreamTimeoutSeconds int       `json:"upstream_timeout_seconds,omitempty"`
	// DirectWrites is an in-memory operator capability populated only from
	// profile.yaml (write_mode: direct) in unified local commands. It is never
	// loaded from broker.json so strict multi-user deployments remain proposal-only.
	DirectWrites bool `json:"-"`
}

func Default() Config {
	return Config{Name: "default", Version: 1, ReadOnly: true, Events: []string{"topic_at_bot"}, MaxEvents: 5000, MaxProposals: 1000, RetentionHours: 48, ProposalTTLSeconds: 3600, RequestsPerMinute: 60, WatchBackend: "auto", PollIntervalSeconds: 30, PollMaxRequests: 100, PollMaxRecords: 5000}
}

func Load(path string) (Config, error) {
	c := Default()
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return c, e.New(e.CategoryConfig, "CONFIG_PATH", "Use a canonical absolute operator policy path.")
	}
	if err := securefs.Directory(filepath.Dir(path), false, true); err != nil {
		return c, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 {
		return c, e.New(e.CategoryConfig, "CONFIG_UNSAFE", "Policy must be an existing regular file, not writable by group or others.")
	}
	var stat unix.Stat_t
	if unix.Lstat(path, &stat) != nil || stat.Uid != 0 && int(stat.Uid) != os.Geteuid() {
		return c, e.New(e.CategoryConfig, "CONFIG_OWNER", "The policy must be owned by root or the broker identity.")
	}
	f, err := os.Open(path)
	if err != nil {
		return c, e.New(e.CategoryConfig, "CONFIG_READ", "Cannot read operator policy.")
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(b) > 65536 || safejson.Decode(b, &c, true) != nil {
		return c, e.New(e.CategoryConfig, "CONFIG_INVALID", "Policy is invalid, ambiguous, too large, or contains unknown fields.")
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	bad := func() error {
		return e.New(e.CategoryConfig, "CONFIG_INVALID", "Invalid broker policy; see the example and security guide.")
	}
	if c.Version != 1 || !apiclient.Identifier(c.Bot, 256) || c.MaxEvents < 1 || c.MaxEvents > 100000 || c.MaxProposals < 1 || c.MaxProposals > 10000 || c.RetentionHours < 24 || c.RetentionHours > 168 || c.ProposalTTLSeconds < 60 || c.ProposalTTLSeconds > 3600 || c.RequestsPerMinute < 1 || c.RequestsPerMinute > 600 {
		return bad()
	}
	if (c.WatchBackend != "auto" && c.WatchBackend != "poll" && c.WatchBackend != "callback") || c.PollIntervalSeconds < 5 || c.PollIntervalSeconds > 3600 || c.PollMaxRequests < 1 || c.PollMaxRequests > 5000 || c.PollMaxRecords < 1 || c.PollMaxRecords > 100000 || c.PollConcurrency < 0 || c.PollConcurrency > 8 {
		return e.New(e.CategoryConfig, "POLL_CONFIG", "Use watch_backend auto/poll/callback, poll_interval_seconds 5–3600, poll_max_requests 1–5000, poll_max_records 1–100000, and poll_concurrency 0–8.")
	}
	if c.UpstreamTimeoutSeconds != 0 && (c.UpstreamTimeoutSeconds < 5 || c.UpstreamTimeoutSeconds > 180) {
		return e.New(e.CategoryConfig, "POLL_CONFIG", "upstream_timeout_seconds must be between 5 and 180.")
	}
	if _, err := transport.ValidateProxyURL(c.UpstreamProxy); err != nil {
		return err
	}
	for _, p := range []string{c.StateDir, c.AgentSocket, c.AdminSocket} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p || strings.ContainsAny(p, "\r\n") {
			return bad()
		}
	}
	if len(c.AgentSocket) > 100 || len(c.AdminSocket) > 100 || c.AgentSocket == c.AdminSocket || filepath.Dir(c.AgentSocket) == filepath.Dir(c.AdminSocket) {
		return bad()
	}
	if c.CallbackListen != "" {
		host, port, err := net.SplitHostPort(c.CallbackListen)
		if err != nil || port == "" {
			return bad()
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return e.New(e.CategoryConfig, "CALLBACK_BIND", "Bind callbacks to a loopback IP behind a TLS reverse proxy.")
		}
	}
	if !ValidContextName(c.Name) || len(c.Channels) > 1 {
		return bad()
	}
	seen := map[string]bool{}
	for _, ch := range c.Channels {
		if !apiclient.Identifier(ch.ID, 128) || ch.ID == "*" || seen[ch.ID] || len(ch.Senders) > 1000 {
			return bad()
		}
		seen[ch.ID] = true
		if ch.ObserveAll && !ch.ReadAll {
			return e.New(e.CategoryConfig, "OBSERVATION_SCOPE", "observe_all requires read_all in the same channel context.")
		}
		if (ch.ReactionScope != "" && ch.ReactionScope != "mentioned" && ch.ReactionScope != "channel") || (ch.ReactionScope == "channel" && !ch.ReadAll) {
			return e.New(e.CategoryConfig, "REACTION_SCOPE", "reaction_scope must be mentioned (default) or channel; channel scope also requires read_all.")
		}
		for _, s := range ch.Senders {
			if !apiclient.Identifier(s, 256) || s == "*" {
				return bad()
			}
		}
	}
	for _, ev := range c.Events {
		switch ev {
		case "topic_at_bot", "topic_event", "topic_reply_event", "topic_bot_join_leave", "topic_member_change", "topic_info_change", "feedback_event":
		default:
			return bad()
		}
	}
	return nil
}

func (c Config) EffectiveWatchBackend() string {
	if c.WatchBackend == "poll" || (c.WatchBackend == "auto" && c.CallbackListen == "") {
		return "poll"
	}
	return "callback"
}

// EffectivePollConcurrency returns the bounded reply-fetch worker count (default 4).
func (c Config) EffectivePollConcurrency() int {
	if c.PollConcurrency >= 1 && c.PollConcurrency <= 8 {
		return c.PollConcurrency
	}
	return 4
}

// ScopeDigest hashes only the observation security/coverage scope (bot, context,
// backend, enabled event kinds, channel IDs and read/observe/sender rules).
// Operational tuning such as poll intervals, request budgets, timeouts or proxy
// URLs intentionally do not change this digest so tuning never breaks checkpoints.
func (c Config) ScopeDigest() string {
	events := slices.Clone(c.Events)
	slices.Sort(events)
	type channelScope struct {
		ID         string   `json:"id"`
		ReadAll    bool     `json:"read_all"`
		ObserveAll bool     `json:"observe_all"`
		Senders    []string `json:"senders"`
	}
	channels := make([]channelScope, 0, len(c.Channels))
	for _, ch := range c.Channels {
		senders := slices.Clone(ch.Senders)
		slices.Sort(senders)
		channels = append(channels, channelScope{ID: ch.ID, ReadAll: ch.ReadAll, ObserveAll: ch.ObserveAll, Senders: senders})
	}
	return apiclient.Digest(struct {
		Name     string         `json:"name"`
		Bot      string         `json:"bot_id"`
		Backend  string         `json:"backend"`
		Events   []string       `json:"events"`
		Channels []channelScope `json:"channels"`
	}{c.Name, c.Bot, c.EffectiveWatchBackend(), events, channels})
}

func (c Config) Channel(id string) (Channel, bool) {
	for _, v := range c.Channels {
		if v.ID == id {
			return v, true
		}
	}
	return Channel{}, false
}

// AllowsEvent admits observation data separately from human mention triggers.
func (c Config) AllowsEvent(channel, sender, kind, senderKind string) bool {
	ch, ok := c.Channel(channel)
	if !ok {
		return false
	}
	enabled := false
	for _, v := range c.Events {
		if v == kind {
			enabled = true
		}
	}
	if !enabled {
		return false
	}
	if ch.ObserveAll && (kind == "topic_event" || kind == "topic_reply_event") {
		return senderKind == "user" || senderKind == "bot"
	}
	if senderKind != "user" {
		return false
	}
	for _, s := range ch.Senders {
		if s == sender {
			return true
		}
	}
	return false
}
