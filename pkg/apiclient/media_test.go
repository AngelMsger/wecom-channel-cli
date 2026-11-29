package apiclient

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/angelmsger/agent-cli-kit/transport"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
)

func TestMediaUploadWire(t *testing.T) {
	data := bytes.Repeat([]byte("abc"), mediaChunkBytes/3+5)
	m, err := PrepareMedia("file", "notes.bin", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	var steps []string
	var assembled []byte
	api, _ := New("bot", "test-secret")
	api.http = transport.New(transport.Options{Doer: doerFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "qyapi.weixin.qq.com" || r.Method != "POST" || r.URL.Scheme != "https" {
			t.Fatal(r.URL)
		}
		path := strings.TrimPrefix(r.URL.Path, "/cgi-bin/aibot/")
		steps = append(steps, path)
		if path == "get_token" {
			return response(`{"errcode":0,"access_token":"test-token"}`), nil
		}
		if r.URL.Query().Get("access_token") != "test-token" || r.GetBody != nil {
			t.Fatal("bad token or replayable upload")
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		switch path {
		case "upload_media_init":
			var info UploadInfo
			if dec.Decode(&info) != nil || info.Filename != "notes.bin" || info.Type != "file" || info.Size != len(data) || info.Chunks != 2 || info.MD5 != fmt.Sprintf("%x", md5.Sum(data)) {
				t.Fatal(info)
			}
			return response(`{"errcode":0,"upload_id":"test-session"}`), nil
		case "upload_media_chunk":
			var chunk struct {
				ID    string `json:"upload_id"`
				Index int    `json:"chunk_index"`
				Data  []byte `json:"base64_data"`
			}
			if dec.Decode(&chunk) != nil || chunk.ID != "test-session" || chunk.Index != len(assembled)/mediaChunkBytes || len(chunk.Data) != min(mediaChunkBytes, len(data)-len(assembled)) {
				t.Fatal("bad chunk")
			}
			assembled = append(assembled, chunk.Data...)
			return response(`{"errcode":0}`), nil
		case "upload_media_finish":
			var finish struct {
				ID string `json:"upload_id"`
			}
			if dec.Decode(&finish) != nil || finish.ID != "test-session" || !bytes.Equal(data, assembled) {
				t.Fatal("wrong assembled upload")
			}
			return response(`{"errcode":0,"type":"file","media_id":"test-asset","created_at":123456}`), nil
		default:
			t.Fatal(path)
			return nil, nil
		}
	})})
	result, err := api.UploadMedia(context.Background(), m)
	want := []string{"get_token", "upload_media_init", "upload_media_chunk", "upload_media_chunk", "upload_media_finish"}
	if err != nil || result.MediaID != "test-asset" || !reflect.DeepEqual(steps, want) {
		t.Fatal(result, steps, err)
	}
}

func TestMediaUploadStopsAtFailure(t *testing.T) {
	m, _ := PrepareMedia("file", "test", strings.NewReader("test"))
	for _, stage := range []string{"init", "chunk", "finish"} {
		t.Run(stage, func(t *testing.T) {
			api, _ := New("bot", "sensitive-secret")
			failed := false
			api.http = transport.New(transport.Options{MaxRetries: 3, Doer: doerFunc(func(r *http.Request) (*http.Response, error) {
				if failed {
					t.Fatal("retried upload or continued after failure")
				}
				switch {
				case strings.HasSuffix(r.URL.Path, "get_token"):
					return response(`{"errcode":0,"access_token":"test-token"}`), nil
				case strings.HasSuffix(r.URL.Path, stage):
					failed = true
					return nil, errors.New("sensitive-secret")
				case strings.HasSuffix(r.URL.Path, "init"):
					return response(`{"errcode":0,"upload_id":"session"}`), nil
				default:
					return response(`{"errcode":0}`), nil
				}
			})})
			res, err := api.UploadMedia(context.Background(), m)
			if !failed || err == nil || res.MediaID != "" || e.Safe(err).Retryable || !strings.Contains(err.Error(), stage) || strings.Contains(err.Error(), "sensitive-secret") {
				t.Fatal(res, err)
			}
		})
	}
}

func TestPrepareMediaBoundaries(t *testing.T) {
	for _, tc := range []struct{ kind, name, data string }{
		{"file", "x", ""}, {"image", "x.png", "wrong"}, {"voice", "x.amr", "wrong"}, {"video", "x.mp4", "wrong"},
		{"url", "x", "x"}, {"file", "../x", "x"}, {"file", "x\ny", "x"}, {"file", strings.Repeat("界", 86), "x"},
		{"image", "big.png", strings.Repeat("x", 10<<20+1)},
	} {
		if _, err := PrepareMedia(tc.kind, tc.name, strings.NewReader(tc.data)); err == nil {
			t.Errorf("accepted %s %q (%d bytes)", tc.kind, tc.name, len(tc.data))
		}
	}
	for _, sig := range []string{"\x89PNG\r\n\x1a\n", "GIF89a", "\xff\xd8\xff"} {
		if _, err := PrepareMedia("image", "sample", strings.NewReader(sig)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRichContentWireAndValidation(t *testing.T) {
	base := WriteRequest{
		Kind: "reply", Channel: "chan", Post: "post", ParentReply: "parent", Key: "key",
		Content:    "${inline_file:doc} ${inline_mention:m} ${inline_mention_all}",
		Images:     []MediaRef{{"image1"}, {"image2"}},
		Files:      []InlineFile{{"doc", "file"}},
		Mentions:   []InlineMention{{"m", User{UserID: "member"}}},
		MentionAll: true, FeedbackID: "周报 42",
	}
	plan, err := BuildWrite(base)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"topic_id":"chan","post_id":"post","parent_reply_id":"parent","content":"${inline_file:doc} ${inline_mention:m} ${inline_mention_all}","image_list":[{"media_id":"image1"},{"media_id":"image2"}],"inline_file_list":[{"placeholder":"doc","media_id":"file"}],"inline_mention_list":[{"placeholder":"m","member":{"type":0,"userid":"member"}}],"feedback":{"id":"周报 42"}}`
	var expected, actual any
	j, _ := json.Marshal(plan.Body)
	if json.Unmarshal([]byte(want), &expected) != nil || json.Unmarshal(j, &actual) != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatal(string(j))
	}
	for _, edit := range []func(*WriteRequest){
		func(r *WriteRequest) { r.Images = make([]MediaRef, 9) },
		func(r *WriteRequest) { r.Files = make([]InlineFile, 9) },
		func(r *WriteRequest) { r.Mentions = make([]InlineMention, 9) },
		func(r *WriteRequest) { r.Images = []MediaRef{{strings.Repeat("x", 129)}} },
		func(r *WriteRequest) { r.Files = append(r.Files, r.Files[0]) },
		func(r *WriteRequest) { r.Files = []InlineFile{{"bad:name", "file"}} },
		func(r *WriteRequest) { r.Mentions = []InlineMention{{"m", User{Type: 1, BotID: "bot"}}} },
		func(r *WriteRequest) { r.Content = "${inline_file:missing}" },
		func(r *WriteRequest) { r.Content = "no placeholders" },
		func(r *WriteRequest) { r.Content += "${inline_unknown" },
		func(r *WriteRequest) { r.MentionAll = false },
		func(r *WriteRequest) { r.FeedbackID = strings.Repeat("界", 86) },
		func(r *WriteRequest) { r.FeedbackID = "\xff" },
		func(r *WriteRequest) {
			r.Kind = "reaction"
			r.Content = ""
			r.ParentReply = ""
			r.Action = "add"
			r.EmojiType = 1
		},
	} {
		r := base
		edit(&r)
		if _, err := BuildWrite(r); err == nil {
			t.Fatal("accepted invalid content", r)
		}
	}
}

func TestUploadValidatesWeComReceipt(t *testing.T) {
	upload, err := PrepareMedia("file", "report", strings.NewReader("report"))
	if err != nil {
		t.Fatal(err)
	}
	for name, finish := range map[string]string{
		"missing ID":            `{"errcode":0,"type":"file","created_at":1}`,
		"wrong type":            `{"errcode":0,"type":"image","media_id":"asset","created_at":1}`,
		"missing timestamp":     `{"errcode":0,"type":"file","media_id":"asset"}`,
		"credential reflection": `{"errcode":0,"type":"file","media_id":"prefix-test-token","created_at":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			api, _ := New("bot", "test-secret")
			api.http = transport.New(transport.Options{Doer: doerFunc(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/cgi-bin/aibot/get_token":
					return response(`{"errcode":0,"access_token":"test-token"}`), nil
				case "/cgi-bin/aibot/upload_media_init":
					return response(`{"errcode":0,"upload_id":"session"}`), nil
				case "/cgi-bin/aibot/upload_media_chunk":
					return response(`{"errcode":0}`), nil
				default:
					return response(finish), nil
				}
			})})
			result, err := api.UploadMedia(context.Background(), upload)
			if err == nil || e.Safe(err).Code != "BAD_UPLOAD_RESULT" || result.MediaID != "" || strings.Contains(err.Error(), "test-token") {
				t.Fatal(result, err)
			}
		})
	}
}
