package app

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	kit "github.com/angelmsger/agent-cli-kit/transport"
	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/angelmsger/wecom-channel-cli/pkg/transport"
)

type mediaDoer func(*http.Request) (*http.Response, error)

func (d mediaDoer) Do(r *http.Request) (*http.Response, error) { return d(r) }

func TestUploadThenDirectImagePost(t *testing.T) {
	cfgDir := shortPrivateDir(t, "wcm-")
	p := config.DefaultProfile("bot-media")
	writable := false
	p.DataDir = shortPrivateDir(t, "wcm-data-")
	p.Channels = []config.ProfileChannel{{ID: "channel", Name: "Engineering", Selected: true, ReadOnly: &writable, WriteMode: config.WriteModeDirect}}
	if err := config.SaveProfile(cfgDir, p, false); err != nil {
		t.Fatal(err)
	}
	creds := newMemProfileCreds()
	_, _ = creds.Save(p.Bot, "synthetic-secret")
	var calls []string
	doer := mediaDoer(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		calls = append(calls, path)
		body := `{"errcode":0}`
		switch path {
		case "/cgi-bin/aibot/get_token":
			body = `{"errcode":0,"access_token":"synthetic-token"}`
		case "/cgi-bin/aibot/upload_media_init":
			body = `{"errcode":0,"upload_id":"session"}`
		case "/cgi-bin/aibot/upload_media_chunk":
		case "/cgi-bin/aibot/upload_media_finish":
			body = `{"errcode":0,"type":"image","media_id":"photo","created_at":1000}`
		case "/cgi-bin/aibot/topic/send_post":
			var msg struct {
				Topic   string               `json:"topic_id"`
				Content string               `json:"content"`
				Images  []apiclient.MediaRef `json:"image_list"`
			}
			if json.NewDecoder(r.Body).Decode(&msg) != nil || msg.Topic != "channel" || msg.Content != "Chart" || len(msg.Images) != 1 || msg.Images[0].MediaID != "photo" {
				t.Fatal(msg)
			}
			body = `{"errcode":0,"post_id":"posted"}`
		default:
			t.Fatal(path)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	rt := profileRuntime{credentials: func(string) profileCredentials { return creds }, client: func(bot, secret string, _ transport.Config) (apiclient.Client, error) {
		return apiclient.NewWithOptions(bot, secret, apiclient.Options{HTTP: kit.New(kit.Options{Doer: doer})})
	}}
	args := []string{"--config-dir", cfgDir, "media", "upload", "--type", "image", "--file", "-", "--name", "chart.gif"}
	pixel, err := base64.StdEncoding.DecodeString("R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==")
	if err != nil {
		t.Fatal(err)
	}
	gif := string(pixel)
	ctx := context.Background()
	run := func(flag string) (string, error) {
		out, _, err := runRootWithIO(ctx, rt, gif, append(args, flag)...)
		return out, err
	}
	if out, err := run("--dry-run"); err != nil || !strings.Contains(out, "total_chunks") || strings.Contains(out, gif) {
		t.Fatal(out, err)
	}
	if _, err := run("--yes=false"); e.Safe(err).Code != "CONFIRM_REQUIRED" {
		t.Fatal(err)
	}
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "true")
	if _, err := run("--yes"); e.Safe(err).Code != "READONLY_BLOCKED" {
		t.Fatal(err)
	}
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "false")
	t.Setenv("WECOM_CHANNEL_CONTEXT", "worker")
	if _, err := run("--yes"); e.Safe(err).Code != "PROFILE_CONNECTION_CONFLICT" {
		t.Fatal(err)
	}
	t.Setenv("WECOM_CHANNEL_CONTEXT", "")
	if len(calls) != 0 {
		t.Fatal("preview or blocked operation contacted WeCom")
	}
	out, err := run("--yes")
	var receipt struct {
		Trust string
		Data  apiclient.MediaResult
	}
	if err != nil || json.Unmarshal([]byte(out), &receipt) != nil || receipt.Trust != "untrusted" || receipt.Data.MediaID == "" {
		t.Fatal(out, err)
	}
	args = []string{"--config-dir", cfgDir, "post", "create", "--channel", "Engineering", "--image", receipt.Data.MediaID, "--text", "Chart", "--key", "chart-1"}
	out, _, err = runRootWithIO(ctx, rt, "", append(args, "--dry-run")...)
	if err != nil || !strings.Contains(out, "image_list") || len(calls) != 4 {
		t.Fatal(out, calls, err)
	}
	out, _, err = runRootWithIO(ctx, rt, "", append(args, "--yes")...)
	if err != nil || !strings.Contains(out, `"remote_id": "posted"`) || len(calls) != 6 {
		t.Fatal(out, calls, err)
	}
}
