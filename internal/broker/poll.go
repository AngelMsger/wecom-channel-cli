package broker

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/internal/state"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	"github.com/angelmsger/wecom-channel-cli/pkg/callback"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
)

type pollAttempt struct {
	at  time.Time
	err error
}

func contextError(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		ce := e.New(e.CategoryNetwork, "SCAN_TIMEOUT", "The scan timed out before completing; retry safely.").WithCause(err)
		ce.Retryable = true
		return ce
	}
	return err
}

// PollNow performs one complete, bounded in-process whole-channel poll cycle
// directly (used by unified `listen` and `serve`). It paces across RPM windows
// in memory instead of staging intermediate cursors to disk, and commits the
// complete diff atomically once finished.
func (b *Broker) PollNow(ctx context.Context) (int, int64, error) {
	select {
	case b.pollGate <- struct{}{}:
		defer func() { <-b.pollGate }()
	case <-ctx.Done():
		return 0, 0, contextError(ctx)
	}
	r := ScanRequest{WholeChannel: true, Limit: 100}
	policy, scope := pollScope(b.Config, r)
	legacyPolicy := apiclient.Digest(b.Config)
	now := b.Now()
	_, beforeHigh, _ := b.Store.Inbox()
	observations, err := b.pollSnapshot(ctx, r, now, true)
	if err == nil {
		err = contextError(ctx)
	}
	if err != nil {
		return 0, 0, err
	}
	completed := b.Now()
	if err = b.Store.CommitPoll(policy, legacyPolicy, scope, true, nil, observations, completed, time.Duration(b.Config.RetentionHours)*time.Hour, b.Config.MaxEvents, b.Config.PollMaxRecords); err != nil {
		return 0, 0, err
	}
	_, afterHigh, _ := b.Store.Inbox()
	return int(afterHigh - beforeHigh), completed.UnixMilli(), nil
}

// poll is demand-driven: only an active non-preview watch may perform remote reads.
// All readers of a scope share its persisted baseline and minimum poll interval.
func (b *Broker) poll(ctx context.Context, r ScanRequest) (*PollProgress, error) {
	select {
	case b.pollGate <- struct{}{}:
		defer func() { <-b.pollGate }()
	case <-ctx.Done():
		return nil, contextError(ctx)
	}
	policy, scope := pollScope(b.Config, r)
	legacyPolicy := apiclient.Digest(b.Config)
	now := b.Now()
	interval := time.Duration(b.Config.PollIntervalSeconds) * time.Second
	last, count := b.Store.PollStatus(policy, legacyPolicy, scope)
	if last != 0 && now.Sub(time.Unix(last, 0)) >= 0 && now.Sub(time.Unix(last, 0)) < interval {
		return nil, nil
	}
	if last == 0 && count >= 32 {
		return nil, e.New(e.CategoryRateLimit, "POLL_SCOPE_LIMIT", "This context already tracks 32 polling scopes; reuse a scope or ask the operator to provision another context.")
	}
	if attempt, ok := b.pollAttempts[scope]; ok && now.Sub(attempt.at) >= 0 && now.Sub(attempt.at) < interval {
		if r.ResumePoll && attempt.err != nil {
			return &PollProgress{NextAt: attempt.at.Add(interval).UnixMilli()}, nil
		}
		return nil, attempt.err
	}
	if _, ok := b.pollAttempts[scope]; !ok && len(b.pollAttempts) >= 32 {
		return nil, e.New(e.CategoryRateLimit, "POLL_SCOPE_LIMIT", "Too many polling scopes were requested from this broker; reuse an existing scope.")
	}
	if r.ResumePoll && r.WholeChannel {
		progress, err := b.pollSlice(ctx, policy, legacyPolicy, scope)
		if progress == nil {
			b.pollAttempts[scope] = pollAttempt{b.Now(), err}
		}
		return progress, err
	}
	observations, err := b.pollSnapshot(ctx, r, now, false)
	if err == nil {
		err = contextError(ctx)
	}
	if err == nil {
		err = b.Store.CommitPoll(policy, legacyPolicy, scope, r.WholeChannel, r.Posts, observations, b.Now(), time.Duration(b.Config.RetentionHours)*time.Hour, b.Config.MaxEvents, b.Config.PollMaxRecords)
	}
	b.pollAttempts[scope] = pollAttempt{b.Now(), err}
	return nil, err
}

func (b *Broker) pollSnapshot(ctx context.Context, r ScanRequest, now time.Time, waitForRate bool) ([]state.PollObservation, error) {
	channel := b.Config.Channels[0].ID
	var mu sync.Mutex
	requests := 0
	observations := map[string]state.PollObservation{}
	releaseReservation := func() {
		mu.Lock()
		requests--
		mu.Unlock()
	}
	readPage := func(readCtx context.Context, q apiclient.Query) (apiclient.Page, error) {
		for {
			if err := contextError(readCtx); err != nil {
				return apiclient.Page{}, err
			}
			// Reserve against poll_max_requests before starting parallel reads
			// so concurrent reply workers can never exceed the snapshot cap.
			mu.Lock()
			over := requests >= b.Config.PollMaxRequests
			if !over {
				requests++
			}
			mu.Unlock()
			if over {
				return apiclient.Page{}, e.New(e.CategoryRateLimit, "POLL_BUDGET", "The polling snapshot exceeds poll_max_requests. Select fewer --post IDs or ask the operator to review the budget; no partial snapshot was committed.")
			}
			eligible, err := b.reservePollRead(nil)
			if err != nil {
				releaseReservation()
				return apiclient.Page{}, err
			}
			if !eligible.IsZero() {
				releaseReservation()
				if waitForRate {
					delay := max(100*time.Millisecond, eligible.Sub(b.Now()))
					timer := time.NewTimer(delay)
					select {
					case <-readCtx.Done():
						timer.Stop()
						return apiclient.Page{}, contextError(readCtx)
					case <-timer.C:
						continue
					}
				}
				return apiclient.Page{}, e.New(e.CategoryRateLimit, "POLL_RATE_LIMIT", "Polling reached the context's requests_per_minute budget. Increase the interval, narrow the scope, or ask the operator to review the rate limit.").WithDetails(apiclient.FailureMetadata{RetryAfterSeconds: 60})
			}
			page, err := b.API.Read(readCtx, q)
			if err != nil {
				if _, ok := err.(*e.CLIError); !ok && errors.Is(err, context.DeadlineExceeded) {
					return apiclient.Page{}, contextError(readCtx)
				}
				return apiclient.Page{}, err
			}
			return page, nil
		}
	}
	list := func(readCtx context.Context, operation, post string) ([]apiclient.Message, error) {
		// Creation-time pagination is not a change feed. Revisit the complete
		// bounded snapshot so edits and replies on old posts remain observable.
		q := apiclient.Query{Operation: operation, Channel: channel, Post: post, Limit: 50, From: 1, To: now.Unix() + 1}
		seen := map[string]bool{"": true}
		var messages []apiclient.Message
		for {
			page, err := readPage(readCtx, q)
			if err != nil {
				return nil, err
			}
			if len(page.Items) > q.Limit || (page.HasMore && (!apiclient.Identifier(page.Next, 256) || seen[page.Next])) {
				return nil, pollResponse()
			}
			mu.Lock()
			for _, record := range page.Items {
				m, err := b.decodePoll(observations, now, record, post, operation == "reply.list")
				if err != nil {
					mu.Unlock()
					return nil, err
				}
				messages = append(messages, m)
			}
			mu.Unlock()
			if !page.HasMore {
				return messages, nil
			}
			seen[page.Next] = true
			q.Cursor = page.Next
		}
	}
	var posts []apiclient.Message
	if r.WholeChannel {
		var err error
		posts, err = list(ctx, "post.list", "")
		if err != nil {
			return nil, err
		}
	} else {
		for _, id := range r.Posts {
			page, err := readPage(ctx, apiclient.Query{Operation: "post.get", Channel: channel, Post: id})
			if err != nil {
				return nil, err
			}
			if page.HasMore || len(page.Items) != 1 {
				return nil, e.New(e.CategoryNotFound, "POLL_POST_UNAVAILABLE", "A selected post is absent or inaccessible. This is not proof of deletion; no snapshot was advanced.")
			}
			mu.Lock()
			m, err := b.decodePoll(observations, now, page.Items[0], id, false)
			mu.Unlock()
			if err != nil {
				return nil, err
			}
			posts = append(posts, m)
		}
	}
	var postIDs []string
	seenPosts := map[string]bool{}
	for _, post := range posts {
		if post.Recalled || seenPosts[post.PostID] {
			continue
		}
		seenPosts[post.PostID] = true
		postIDs = append(postIDs, post.PostID)
	}
	concurrency := b.Config.EffectivePollConcurrency()
	if len(postIDs) <= 1 || concurrency <= 1 {
		for _, id := range postIDs {
			if _, err := list(ctx, "reply.list", id); err != nil {
				return nil, err
			}
		}
	} else {
		workCtx, cancelWork := context.WithCancel(ctx)
		defer cancelWork()
		jobs := make(chan string, len(postIDs))
		for _, id := range postIDs {
			jobs <- id
		}
		close(jobs)
		var firstErr error
		var errOnce sync.Once
		var wg sync.WaitGroup
		workers := min(concurrency, len(postIDs))
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for id := range jobs {
					if workCtx.Err() != nil {
						return
					}
					if _, err := list(workCtx, "reply.list", id); err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancelWork()
						})
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	}
	keys := make([]string, 0, len(observations))
	for key := range observations {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]state.PollObservation, 0, len(keys))
	for _, key := range keys {
		out = append(out, observations[key])
	}
	return out, nil
}

func (b *Broker) decodePoll(observations map[string]state.PollObservation, now time.Time, record apiclient.Record, post string, reply bool) (apiclient.Message, error) {
	channel := b.Config.Channels[0].ID
	var m apiclient.Message
	data, err := json.Marshal(record.Data)
	if err != nil || json.Unmarshal(data, &m) != nil || record.Trust != "untrusted" || record.Source.Channel != channel || m.Created <= 0 {
		return m, pollResponse()
	}
	kind := "topic_event"
	if reply {
		kind = "topic_reply_event"
		if !apiclient.Identifier(m.ReplyID, 128) || (m.PostID != "" && m.PostID != post) || record.Source.Post != post {
			return m, pollResponse()
		}
		m.PostID = post
	} else if !apiclient.Identifier(m.PostID, 128) || (post != "" && m.PostID != post) || record.Source.Post != m.PostID {
		return m, pollResponse()
	}
	key := apiclient.Digest([]string{channel, m.PostID, m.ReplyID, kind})
	v := callback.Event{Transport: "poll", ObservationOnly: true, Bot: b.Config.Bot, Channel: channel,
		Post: m.PostID, Reply: m.ReplyID, Kind: kind, SenderKind: "unknown",
		Created: now.Unix(), Received: now.Unix(), ResourceCreated: m.Created, ResourceModified: m.Modified}
	creator, creatorKind, err := pollCreator(m)
	if err != nil {
		return m, err
	}
	v.ResourceCreator, v.ResourceCreatorKind = creator, creatorKind
	if m.Recalled {
		v.Change, v.ChangeBasis = 3, "recall_flag"
	}
	fingerprint := m
	fingerprint.Mentions = nil  // Keep the existing snapshot digest when reads gain mention metadata.
	fingerprint.Reactions = nil // Reaction membership is not a post/reply change feed.
	observation := state.PollObservation{Key: key, Digest: apiclient.Digest(fingerprint), Event: v}
	if old, exists := observations[key]; exists && old.Digest != observation.Digest {
		return m, e.New(e.CategoryConflict, "POLL_UNSTABLE", "A resource changed while pagination repeated it. Retry a complete snapshot; no partial snapshot was committed.")
	}
	observations[key] = observation
	if len(observations) > b.Config.PollMaxRecords {
		return m, e.New(e.CategoryRateLimit, "POLL_CAPACITY", "The polling snapshot exceeds poll_max_records; narrow the scope or ask the operator to review capacity.")
	}
	return m, nil
}

// Normalize both documented creator shapes without treating authors as change actors.
func pollCreator(m apiclient.Message) (string, string, error) {
	var id, kind string
	invalid := func() (string, string, error) {
		return "", "", e.New(e.CategoryParse, "POLL_CREATOR_UNKNOWN", "Polling cannot safely exclude this bot: a resource creator is missing, invalid or conflicting. No partial snapshot was committed.").WithHint("Ask the operator to verify creator metadata in the upstream post/reply API; use authenticated callbacks if the API cannot supply it.")
	}
	for _, creator := range []*apiclient.User{m.Creator, m.CreatorInfo} {
		if creator == nil {
			continue
		}
		var candidate, candidateKind string
		switch creator.Type {
		case 0:
			if creator.BotID != "" || creator.LegacyBotID != "" {
				return invalid()
			}
			candidate, candidateKind = creator.UserID, "user"
		case 1:
			if creator.UserID != "" || (creator.BotID != "" && creator.LegacyBotID != "" && creator.BotID != creator.LegacyBotID) {
				return invalid()
			}
			candidate, candidateKind = creator.BotID, "bot"
			if candidate == "" {
				candidate = creator.LegacyBotID
			}
		default:
			return invalid()
		}
		if !apiclient.Identifier(candidate, 256) || (id != "" && (id != candidate || kind != candidateKind)) {
			return invalid()
		}
		id, kind = candidate, candidateKind
	}
	if id == "" {
		return invalid()
	}
	return id, kind, nil
}

func pollResponse() error {
	return e.New(e.CategoryParse, "POLL_RESPONSE", "Polling returned inconsistent resource identity, creation time or pagination. No partial snapshot was committed.")
}

func pollScope(cfg config.Config, r ScanRequest) (string, string) {
	return cfg.ScopeDigest(), apiclient.Digest(struct {
		Whole bool
		Posts []string
	}{r.WholeChannel, r.Posts})
}
