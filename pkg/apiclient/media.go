package apiclient

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/angelmsger/wecom-channel-cli/pkg/safejson"
)

// The upload_media_chunk field table specifies 512 KiB before base64 encoding.
const mediaChunkBytes = 512 << 10

type UploadInfo struct {
	Type     string `json:"type"`
	Filename string `json:"filename"`
	Size     int    `json:"total_size"`
	Chunks   int    `json:"total_chunks"`
	MD5      string `json:"md5"`
}

// MediaUpload snapshots the bounded input once so the checksum, preview and
// all chunks describe the same bytes. Its contents are never JSON output.
type MediaUpload struct {
	info UploadInfo
	data []byte
}

func (m *MediaUpload) Info() UploadInfo { return m.info }

type MediaResult struct {
	Type      string `json:"type"`
	MediaID   string `json:"media_id"`
	CreatedAt int64  `json:"created_at"`
}

func PrepareMedia(kind, filename string, src io.Reader) (*MediaUpload, error) {
	limits := map[string]int64{"image": 10 << 20, "file": 20 << 20, "video": 10 << 20, "voice": 2 << 20}
	limit, ok := limits[kind]
	if !ok {
		return nil, e.New(e.CategoryUsage, "BAD_MEDIA_TYPE", "Choose image, file, voice or video.")
	}
	if filename == "" || filename == "." || filename == ".." || len(filename) > 256 || !utf8.ValidString(filename) || strings.ContainsAny(filename, "/\\") || strings.IndexFunc(filename, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) }) >= 0 {
		return nil, e.New(e.CategoryUsage, "BAD_MEDIA_NAME", "Provide a filename of 1–256 UTF-8 bytes without directory components or control characters.")
	}
	data, err := io.ReadAll(io.LimitReader(src, limit+1))
	if err != nil {
		return nil, e.New(e.CategoryUsage, "MEDIA_READ_FAILED", "Could not read the selected media.")
	}
	if len(data) == 0 || int64(len(data)) > limit {
		return nil, e.Newf(e.CategoryUsage, "MEDIA_SIZE", "%s media must contain 1–%d bytes.", kind, limit)
	}
	mime := http.DetectContentType(data)
	switch kind {
	case "image":
		if mime != "image/jpeg" && mime != "image/png" && mime != "image/gif" {
			return nil, e.New(e.CategoryUsage, "BAD_MEDIA_FORMAT", "Choose a PNG, JPEG or GIF image.")
		}
	case "voice":
		if !bytes.HasPrefix(data, []byte("#!AMR\n")) && !bytes.HasPrefix(data, []byte("#!AMR-WB\n")) {
			return nil, e.New(e.CategoryUsage, "BAD_MEDIA_FORMAT", "Choose an AMR voice file.")
		}
	case "video":
		if mime != "video/mp4" {
			return nil, e.New(e.CategoryUsage, "BAD_MEDIA_FORMAT", "Choose an MP4 video.")
		}
	}
	checksum := md5.Sum(data) // WeCom verifies this protocol checksum when assembling the chunks.
	info := UploadInfo{
		Type: kind, Filename: filename, Size: len(data),
		Chunks: (len(data) + mediaChunkBytes - 1) / mediaChunkBytes,
		MD5:    hex.EncodeToString(checksum[:]),
	}
	return &MediaUpload{info: info, data: data}, nil
}

func uploadFailure(stage string, err error) error {
	failure := e.Safe(err)
	failure.Message = "Temporary media upload (" + stage + "): " + failure.Message
	failure.Retryable = false
	return failure
}

func (c *HTTPClient) UploadMedia(ctx context.Context, m *MediaUpload) (MediaResult, error) {
	if m == nil || len(m.data) == 0 {
		return MediaResult{}, e.New(e.CategoryUsage, "MEDIA_REQUIRED", "Prepare the selected file before uploading.")
	}
	const prefix = "/cgi-bin/aibot/upload_media_"
	raw, err := c.writeRequest(ctx, prefix+"init", m.info)
	if err != nil {
		return MediaResult{}, uploadFailure("init", err)
	}
	var init struct {
		ID string `json:"upload_id"`
	}
	if safejson.Decode(raw, &init, false) != nil || !Identifier(init.ID, 512) {
		return MediaResult{}, e.New(e.CategoryParse, "BAD_UPLOAD_RESULT", "WeCom returned no valid upload session ID.")
	}
	for index := 0; index < m.info.Chunks; index++ {
		start := index * mediaChunkBytes
		// encoding/json encodes []byte as the documented base64_data string.
		chunk := map[string]any{"upload_id": init.ID, "chunk_index": index, "base64_data": m.data[start:min(start+mediaChunkBytes, len(m.data))]}
		if _, err := c.writeRequest(ctx, prefix+"chunk", chunk); err != nil {
			return MediaResult{}, uploadFailure(fmt.Sprintf("chunk %d of %d", index+1, m.info.Chunks), err)
		}
	}
	raw, err = c.writeRequest(ctx, prefix+"finish", map[string]string{"upload_id": init.ID})
	if err != nil {
		return MediaResult{}, uploadFailure("finish", err)
	}
	var result MediaResult
	if safejson.Decode(raw, &result, false) != nil || !Identifier(result.MediaID, 128) || c.scrub(result.MediaID) != result.MediaID || result.Type != m.info.Type || result.CreatedAt <= 0 {
		return MediaResult{}, e.New(e.CategoryParse, "BAD_UPLOAD_RESULT", "WeCom did not return a usable media receipt. No channel message was sent.")
	}
	return result, nil
}
