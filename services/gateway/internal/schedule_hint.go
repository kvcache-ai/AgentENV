package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	schedulerv1 "agentenv/services/api/proto"
)

var errScheduleHintBodyTooLarge = errors.New("request body exceeds scheduling hint size limit")

// buildScheduleHint inspects the incoming request and restores any body it
// reads. Scheduling hints are advisory; request validation remains downstream.
func buildScheduleHint(r *http.Request, maxBodyBytes int64, rejectOversized bool) (*schedulerv1.ScheduleRequestHint, error) {
	if r.Method != http.MethodPost {
		return nil, nil
	}
	switch strings.TrimRight(r.URL.Path, "/") {
	case "/sandboxes-cold":
		body, err := captureRequestBody(r, maxBodyBytes, rejectOversized)
		if err != nil {
			return nil, err
		}
		return &schedulerv1.ScheduleRequestHint{
			Kind: &schedulerv1.ScheduleRequestHint_NewColdSandbox{
				NewColdSandbox: parseNewColdSandboxHint(body),
			},
		}, nil
	case "/sandboxes", "/v2/sandboxes":
		body, err := captureRequestBody(r, maxBodyBytes, rejectOversized)
		if err != nil {
			return nil, err
		}
		return &schedulerv1.ScheduleRequestHint{
			Kind: &schedulerv1.ScheduleRequestHint_NewSandbox{
				NewSandbox: parseNewSandboxHint(body),
			},
		}, nil
	default:
		return nil, nil
	}
}

// captureRequestBody buffers up to maxBodyBytes of the request body so a
// scheduling hint can be extracted, then restores r.Body so the full body
// remains available for the upstream request. If the body exceeds the budget,
// the buffered prefix is stitched back in front of the unread remainder (no
// full buffering). Oversized bodies return an error when rejectOversized is
// set; otherwise a nil body is returned so hint extraction is skipped.
func captureRequestBody(r *http.Request, maxBodyBytes int64, rejectOversized bool) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	orig := r.Body
	buf, err := io.ReadAll(io.LimitReader(orig, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(buf)) > maxBodyBytes {
		// Too large to inspect: restore the full stream without buffering the
		// remainder and skip hint extraction.
		r.Body = &prefixedBody{Reader: io.MultiReader(bytes.NewReader(buf), orig), closer: orig}
		if rejectOversized {
			return nil, errScheduleHintBodyTooLarge
		}
		return nil, nil
	}
	_ = orig.Close()
	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.ContentLength = int64(len(buf))
	return buf, nil
}

// prefixedBody re-presents an already-partially-read body as a single
// ReadCloser: the buffered prefix followed by the unread remainder, while
// closing the underlying body.
type prefixedBody struct {
	io.Reader
	closer io.Closer
}

func (b *prefixedBody) Close() error { return b.closer.Close() }

// newColdSandboxBody mirrors the subset of NewColdSandbox
// (src/api/openapi.yml) that is relevant for scheduling.
type newColdSandboxBody struct {
	Image          string            `json:"image"`
	CPUCount       uint32            `json:"cpuCount"`
	MemoryMB       uint64            `json:"memoryMB"`
	Metadata       map[string]string `json:"metadata"`
	AttachedDrives []struct {
		Source struct {
			Image string `json:"image"`
		} `json:"source"`
	} `json:"attachedDrives"`
}

// parseNewColdSandboxHint extracts the structured cold-sandbox hint from the
// request body. Malformed or partial bodies yield a best-effort hint rather
// than an error, since scheduling hints are advisory.
func parseNewColdSandboxHint(body []byte) *schedulerv1.NewColdSandboxHint {
	hint := &schedulerv1.NewColdSandboxHint{}
	if len(body) == 0 {
		return hint
	}
	var parsed newColdSandboxBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		return hint
	}
	hint.CpuCount = parsed.CPUCount
	hint.MemoryMb = parsed.MemoryMB
	hint.Metadata = parsed.Metadata
	if parsed.Image != "" {
		hint.Images = append(hint.Images, parsed.Image)
	}
	for _, drive := range parsed.AttachedDrives {
		if drive.Source.Image != "" {
			hint.Images = append(hint.Images, drive.Source.Image)
		}
	}
	return hint
}

// newSandboxBody mirrors the subset of NewSandbox (src/api/openapi.yml) that is
// relevant for scheduling.
type newSandboxBody struct {
	Metadata map[string]string `json:"metadata"`
}

// parseNewSandboxHint extracts the structured sandbox hint from the request
// body. Malformed or partial bodies yield a best-effort hint rather than an
// error, since scheduling hints are advisory.
func parseNewSandboxHint(body []byte) *schedulerv1.NewSandboxHint {
	hint := &schedulerv1.NewSandboxHint{}
	if len(body) == 0 {
		return hint
	}
	var parsed newSandboxBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		return hint
	}
	hint.Metadata = parsed.Metadata
	return hint
}
