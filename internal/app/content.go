package app

import (
	"io"
	"strings"

	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/spf13/cobra"
)

type messageFlags struct {
	text                    string
	stdin                   bool
	images, files, mentions []string
}

func bindMessageFlags(cmd *cobra.Command, w *apiclient.WriteRequest) *messageFlags {
	var m messageFlags
	f := cmd.Flags()
	f.StringVar(&m.text, "text", "", "Exact Markdown content; use --stdin to avoid shell quoting and argv exposure")
	f.BoolVar(&m.stdin, "stdin", false, "Read exact Markdown from stdin")
	f.StringArrayVar(&m.images, "image", nil, "Image media_id from media upload --type image (repeat up to eight times, in display order)")
	f.StringArrayVar(&m.files, "inline-file", nil, "Bind ${inline_file:NAME} to NAME=MEDIA_ID from media upload --type file (repeat up to eight times)")
	f.StringArrayVar(&m.mentions, "mention", nil, "Bind ${inline_mention:NAME} to NAME=USERID from member list (repeat up to eight times)")
	f.BoolVar(&w.MentionAll, "mention-all", false, "Allow the explicit ${inline_mention_all} placeholder to notify everyone")
	f.StringVar(&w.FeedbackID, "feedback-id", "", "Associate a caller-chosen ID with feedback on this message")
	return &m
}

func (m *messageFlags) apply(cmd *cobra.Command, w *apiclient.WriteRequest) error {
	if m.stdin == cmd.Flags().Changed("text") {
		return e.New(e.CategoryUsage, "CONTENT_REQUIRED", "Choose exactly one of --text or --stdin.")
	}
	w.Images, w.Files, w.Mentions = nil, nil, nil
	w.Content = m.text
	if m.stdin {
		b, err := io.ReadAll(io.LimitReader(cmd.InOrStdin(), 20481))
		if err != nil || len(b) > 20480 {
			return e.New(e.CategoryUsage, "CONTENT_LIMIT", "Content exceeds 20480 bytes or cannot be read.")
		}
		w.Content = string(b)
	}
	for _, id := range m.images {
		w.Images = append(w.Images, apiclient.MediaRef{MediaID: id})
	}
	for _, binding := range m.files {
		name, id, ok := strings.Cut(binding, "=")
		if !ok {
			return e.New(e.CategoryUsage, "BAD_PLACEHOLDER", "Use --inline-file NAME=MEDIA_ID and include its placeholder in the content.")
		}
		w.Files = append(w.Files, apiclient.InlineFile{Placeholder: name, MediaID: id})
	}
	for _, binding := range m.mentions {
		name, id, ok := strings.Cut(binding, "=")
		if !ok {
			return e.New(e.CategoryUsage, "BAD_PLACEHOLDER", "Use --mention NAME=USERID and include its placeholder in the content.")
		}
		w.Mentions = append(w.Mentions, apiclient.InlineMention{Placeholder: name, Member: apiclient.User{UserID: id}})
	}
	return nil
}
