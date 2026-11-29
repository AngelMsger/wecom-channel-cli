package apiclient

import (
	"regexp"
	"strings"
	"unicode/utf8"

	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
)

type MediaRef struct {
	MediaID string `json:"media_id"`
}

type InlineFile struct {
	Placeholder string `json:"placeholder"`
	MediaID     string `json:"media_id"`
}

type InlineMention struct {
	Placeholder string `json:"placeholder"`
	Member      User   `json:"member"`
}

// ValidFeedbackID accepts the optional caller-defined correlation string used
// by channel sends and feedback callbacks. Its limit is measured in UTF-8 bytes.
func ValidFeedbackID(id string) bool { return len(id) <= 256 && utf8.ValidString(id) }

var placeholderName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

func (r WriteRequest) HasContentOptions() bool {
	return len(r.Images)+len(r.Files)+len(r.Mentions) != 0 || r.MentionAll || r.FeedbackID != ""
}

// addContentFields validates both sides of every inline reference. Mentioning
// everyone needs an explicit intent even when a Markdown document contains its token.
func (r WriteRequest) addContentFields(body map[string]any) error {
	if len(r.Images) > 8 || len(r.Files) > 8 || len(r.Mentions) > 8 {
		return e.New(e.CategoryUsage, "CONTENT_LIMIT", "WeCom accepts up to eight images, eight inline files and eight member mentions per message.")
	}
	for _, image := range r.Images {
		if !Identifier(image.MediaID, 128) {
			return e.New(e.CategoryUsage, "BAD_MEDIA_ID", "Use an image media_id from media upload, up to 128 bytes.")
		}
	}
	// Keys include the kind so a file and a mention can use the same name.
	expected := make(map[string]bool)
	add := func(kind, name string) error {
		key := kind + ":" + name
		if _, duplicate := expected[key]; duplicate || !placeholderName.MatchString(name) {
			return e.New(e.CategoryUsage, "BAD_PLACEHOLDER", "Use a unique placeholder per list with 1–32 ASCII letters, digits, underscores or hyphens.")
		}
		expected[key] = false
		return nil
	}
	for _, f := range r.Files {
		if !Identifier(f.MediaID, 128) {
			return e.New(e.CategoryUsage, "BAD_MEDIA_ID", "Use a file media_id from media upload, up to 128 bytes.")
		}
		if err := add("file", f.Placeholder); err != nil {
			return err
		}
	}
	for _, m := range r.Mentions {
		if m.Member.Type != 0 || m.Member.BotID != "" || m.Member.LegacyBotID != "" || !Identifier(m.Member.UserID, 64) {
			return e.New(e.CategoryUsage, "BAD_MENTION", "Use a human userid from member list, up to 64 bytes.")
		}
		if err := add("mention", m.Placeholder); err != nil {
			return err
		}
	}
	if r.MentionAll {
		expected["mention_all"] = false
	}
	remaining := r.Content
	for {
		_, tail, found := strings.Cut(remaining, "${inline_")
		if !found {
			break
		}
		key, rest, closed := strings.Cut(tail, "}")
		if _, known := expected[key]; !closed || !known {
			return e.New(e.CategoryUsage, "UNSUPPORTED_CONTENT", "Every inline placeholder must have a matching --inline-file, --mention or --mention-all.")
		}
		expected[key] = true
		remaining = rest
	}
	for _, used := range expected {
		if !used {
			return e.New(e.CategoryUsage, "UNUSED_PLACEHOLDER", "Include each declared file or mention placeholder in the message text.")
		}
	}
	if len(r.Images) > 0 {
		body["image_list"] = r.Images
	}
	if len(r.Files) > 0 {
		body["inline_file_list"] = r.Files
	}
	if len(r.Mentions) > 0 {
		body["inline_mention_list"] = r.Mentions
	}
	if r.FeedbackID != "" {
		if !ValidFeedbackID(r.FeedbackID) {
			return e.New(e.CategoryUsage, "BAD_FEEDBACK_ID", "Use a feedback ID of up to 256 UTF-8 bytes.")
		}
		body["feedback"] = map[string]string{"id": r.FeedbackID}
	}
	return nil
}
