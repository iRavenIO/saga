package ingest

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/saga/internal/domain"
)

// uploadLife is how long an address for an upload is good.
const uploadLife = 10 * time.Minute

var hashForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

type newFile struct {
	SHA   string `json:"sha256"`
	Type  string `json:"type"`
	Bytes int64  `json:"bytes"`
}

type upload struct {
	URL       string            `json:"url"`
	Method    string            `json:"method"`
	Headers   map[string]string `json:"headers"`
	ExpiresAt string            `json:"expires_at"`
}

// postMedia gives an address to upload one file to. No byte passes here: the checksum, the size and the type are
// part of the signature, so the store refuses every other upload and keeps nothing of it.
func (h *Handlers) postMedia(w http.ResponseWriter, r *http.Request) error {
	var f newFile
	if err := httpx.Decode(r, &f, 0); err != nil {
		return err
	}
	most := h.MaxMedia()
	switch {
	case most <= 0:
		return noSettings()
	case !hashForm.MatchString(f.SHA):
		return httpx.Invalid("sha256")
	case !slices.Contains(domain.MediaTypes, f.Type):
		return errs.New("media_type_refused")
	case f.Bytes < 1:
		return httpx.Invalid("bytes")
	case f.Bytes > most:
		return errs.New("media_too_large", map[string]any{"max_bytes": most})
	case !h.keepsContent():
		return errs.New("content_not_kept")
	}
	ctx := r.Context()
	answer := struct {
		Reference string  `json:"reference"`
		Upload    *upload `json:"upload"`
	}{Reference: "odin-media://" + f.SHA + "/" + f.Type}
	// That a file is there already is told to a key of the installation only: for a user it would say what another
	// has sent. The same bytes written again change nothing.
	if credential.From(ctx).User == "" {
		_, found, err := h.Uploads.Size(ctx, f.SHA)
		if err != nil {
			return storeFailed(ctx, "object", err)
		}
		if found {
			return httpx.JSON(w, http.StatusOK, answer)
		}
	}
	if err := h.Room.take(ctx, "media", credential.From(ctx), f.Bytes); err != nil {
		return err
	}
	raw, err := hex.DecodeString(f.SHA)
	if err != nil {
		return err
	}
	sum := base64.StdEncoding.EncodeToString(raw)
	expires := h.Clock.Now().Add(uploadLife).UTC().Format(time.RFC3339)
	url, err := h.Uploads.PresignPut(ctx, "media/"+f.SHA, http.Header{"Content-Type": {f.Type},
		"Content-Length": {strconv.FormatInt(f.Bytes, 10)}, "X-Amz-Checksum-Sha256": {sum}}, uploadLife)
	if err != nil {
		return storeFailed(ctx, "object", err)
	}
	answer.Upload = &upload{URL: url, Method: http.MethodPut, ExpiresAt: expires,
		Headers: map[string]string{"content-type": f.Type, "x-amz-checksum-sha256": sum}}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, answer)
}
