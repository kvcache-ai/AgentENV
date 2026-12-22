package gateway

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"agentenv/services/shared/config"
)

func newHintRequest(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	var r *http.Request
	var err error
	if body == "" {
		r, err = http.NewRequest(method, target, nil)
	} else {
		r, err = http.NewRequest(method, target, strings.NewReader(body))
	}
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	return r
}

func TestBuildScheduleHintNewSandbox(t *testing.T) {
	for _, path := range []string{"/sandboxes", "/v2/sandboxes"} {
		t.Run(path, func(t *testing.T) {
			r := newHintRequest(t, http.MethodPost, path, `{"templateID":"tmpl"}`)

			hint, err := buildScheduleHint(r, config.DefaultGatewayScheduleHintMaxBodyBytes, false)
			if err != nil {
				t.Fatalf("buildScheduleHint returned error: %v", err)
			}
			if hint.GetNewSandbox() == nil {
				t.Fatalf("expected new_sandbox hint, got %v", hint)
			}
			if hint.GetNewColdSandbox() != nil {
				t.Fatalf("did not expect cold sandbox hint")
			}

			// Body must remain available for the upstream request.
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read restored body failed: %v", err)
			}
			if string(body) != `{"templateID":"tmpl"}` {
				t.Fatalf("restored body = %q", string(body))
			}
		})
	}
}

func TestBuildScheduleHintNewColdSandbox(t *testing.T) {
	const reqBody = `{"image":"ubuntu:24.04","cpuCount":4,"memoryMB":2048,"attachedDrives":[{"source":{"image":"data:v1"}},{"source":{"image":"cache:v2"}}]}`
	r := newHintRequest(t, http.MethodPost, "/sandboxes-cold", reqBody)

	hint, err := buildScheduleHint(r, config.DefaultGatewayScheduleHintMaxBodyBytes, false)
	if err != nil {
		t.Fatalf("buildScheduleHint returned error: %v", err)
	}
	cold := hint.GetNewColdSandbox()
	if cold == nil {
		t.Fatalf("expected cold sandbox hint, got %v", hint)
	}
	if cold.GetCpuCount() != 4 {
		t.Fatalf("cpu_count = %d, want 4", cold.GetCpuCount())
	}
	if cold.GetMemoryMb() != 2048 {
		t.Fatalf("memory_mb = %d, want 2048", cold.GetMemoryMb())
	}
	wantImages := []string{"ubuntu:24.04", "data:v1", "cache:v2"}
	if got := cold.GetImages(); !equalStrings(got, wantImages) {
		t.Fatalf("images = %v, want %v", got, wantImages)
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read restored body failed: %v", err)
	}
	if string(body) != reqBody {
		t.Fatalf("restored body = %q", string(body))
	}
	if r.ContentLength != int64(len(reqBody)) {
		t.Fatalf("content length = %d, want %d", r.ContentLength, len(reqBody))
	}
}

func TestBuildScheduleHintTrailingSlash(t *testing.T) {

	hint, err := buildScheduleHint(newHintRequest(t, http.MethodPost, "/sandboxes/", `{"templateID":"tmpl"}`), config.DefaultGatewayScheduleHintMaxBodyBytes, false)
	if err != nil {
		t.Fatalf("buildScheduleHint returned error: %v", err)
	}
	if hint.GetNewSandbox() == nil {
		t.Fatalf("expected new_sandbox hint for trailing slash, got %v", hint)
	}

	hint, err = buildScheduleHint(newHintRequest(t, http.MethodPost, "/sandboxes-cold/", `{"image":"img"}`), config.DefaultGatewayScheduleHintMaxBodyBytes, false)
	if err != nil {
		t.Fatalf("buildScheduleHint returned error: %v", err)
	}
	if hint.GetNewColdSandbox() == nil {
		t.Fatalf("expected cold sandbox hint for trailing slash, got %v", hint)
	}
}

func TestBuildScheduleHintNoHint(t *testing.T) {

	cases := []struct {
		name   string
		method string
		target string
	}{
		{"get sandboxes", http.MethodGet, "/sandboxes"},
		{"get cold", http.MethodGet, "/sandboxes-cold"},
		{"unrelated path", http.MethodPost, "/snapshots"},
		{"sandbox detail", http.MethodPost, "/sandboxes/sbx-1/pause"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hint, err := buildScheduleHint(newHintRequest(t, tc.method, tc.target, ""), config.DefaultGatewayScheduleHintMaxBodyBytes, false)
			if err != nil {
				t.Fatalf("buildScheduleHint returned error: %v", err)
			}
			if hint != nil {
				t.Fatalf("expected nil hint, got %v", hint)
			}
		})
	}
}

func TestParseNewColdSandboxHint(t *testing.T) {
	t.Run("empty body", func(t *testing.T) {
		hint := parseNewColdSandboxHint(nil)
		if hint == nil {
			t.Fatalf("expected non-nil hint")
		}
		if hint.GetCpuCount() != 0 || hint.GetMemoryMb() != 0 || len(hint.GetImages()) != 0 {
			t.Fatalf("expected zero-value hint, got %v", hint)
		}
	})

	t.Run("malformed json", func(t *testing.T) {
		hint := parseNewColdSandboxHint([]byte("{not json"))
		if hint == nil || len(hint.GetImages()) != 0 {
			t.Fatalf("expected best-effort empty hint, got %v", hint)
		}
	})

	t.Run("rootfs only", func(t *testing.T) {
		hint := parseNewColdSandboxHint([]byte(`{"image":"ubuntu:24.04"}`))
		if got := hint.GetImages(); !equalStrings(got, []string{"ubuntu:24.04"}) {
			t.Fatalf("images = %v", got)
		}
	})

	t.Run("skips empty drive images", func(t *testing.T) {
		hint := parseNewColdSandboxHint([]byte(`{"image":"img","attachedDrives":[{"source":{"image":""}},{"source":{"image":"data:v1"}}]}`))
		if got := hint.GetImages(); !equalStrings(got, []string{"img", "data:v1"}) {
			t.Fatalf("images = %v", got)
		}
	})
}

func TestCaptureRequestBodyNil(t *testing.T) {
	r := newHintRequest(t, http.MethodPost, "/sandboxes-cold", "")
	body, err := captureRequestBody(r, config.DefaultGatewayScheduleHintMaxBodyBytes, false)
	if err != nil {
		t.Fatalf("captureRequestBody returned error: %v", err)
	}
	if body != nil {
		t.Fatalf("expected nil body, got %q", string(body))
	}
}

func TestBuildScheduleHintOversizedBodyStreams(t *testing.T) {
	// A body larger than the inspection budget must not be fully buffered:
	// hint extraction is skipped, but the full body must still reach upstream.
	reqBody := `{"image":"ubuntu:24.04","templateID":"base","metadata":{"pad":"` + strings.Repeat("a", config.DefaultGatewayScheduleHintMaxBodyBytes) + `"}}`
	if int64(len(reqBody)) <= config.DefaultGatewayScheduleHintMaxBodyBytes {
		t.Fatalf("test body must exceed the budget")
	}
	for _, target := range []string{"/sandboxes-cold", "/sandboxes"} {
		t.Run(target, func(t *testing.T) {
			r := newHintRequest(t, http.MethodPost, target, reqBody)
			hint, err := buildScheduleHint(r, config.DefaultGatewayScheduleHintMaxBodyBytes, false)
			if err != nil {
				t.Fatalf("buildScheduleHint returned error: %v", err)
			}
			// Oversized body is not inspected, so no fields are extracted.
			if target == "/sandboxes-cold" {
				cold := hint.GetNewColdSandbox()
				if cold == nil || len(cold.GetImages()) != 0 || cold.GetCpuCount() != 0 || cold.GetMemoryMb() != 0 {
					t.Fatalf("expected empty cold sandbox hint for oversized body, got %v", hint)
				}
			} else {
				sandbox := hint.GetNewSandbox()
				if sandbox == nil || len(sandbox.GetMetadata()) != 0 {
					t.Fatalf("expected empty new sandbox hint for oversized body, got %v", hint)
				}
			}

			// The full original body must still be readable for the upstream request.
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read restored body failed: %v", err)
			}
			if string(body) != reqBody {
				t.Fatalf("restored body length = %d, want %d", len(body), len(reqBody))
			}
		})
	}
}

func TestBuildScheduleHintConfiguredBodyLimit(t *testing.T) {
	for _, path := range []string{"/sandboxes", "/v2/sandboxes", "/sandboxes-cold"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				size     int
				limit    int64
				wantPool string
				reject   bool
				wantErr  bool
			}{
				{"below limit", 65535, 65536, "gpu", false, false},
				{"at limit", 65536, 65536, "gpu", false, false},
				{"above limit", 65537, 65536, "", false, false},
				{"increased limit", 65537, 131072, "gpu", false, false},
				{"reduced limit", 1025, 1024, "", false, false},
				{"reject below limit", 65535, 65536, "gpu", true, false},
				{"reject at limit", 65536, 65536, "gpu", true, false},
				{"reject above limit", 65537, 65536, "", true, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					const base = `{"metadata":{"pool":"gpu"}}`
					reqBody := base + strings.Repeat(" ", tc.size-len(base))
					r := newHintRequest(t, http.MethodPost, path, reqBody)
					hint, err := buildScheduleHint(r, tc.limit, tc.reject)
					if tc.wantErr {
						if hint != nil || !errors.Is(err, errScheduleHintBodyTooLarge) {
							t.Fatalf("hint = %v, error = %v; want oversized body error", hint, err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					metadata := hint.GetNewSandbox().GetMetadata()
					if path == "/sandboxes-cold" {
						metadata = hint.GetNewColdSandbox().GetMetadata()
					}
					if metadata["pool"] != tc.wantPool {
						t.Fatalf("pool = %q; want %q", metadata["pool"], tc.wantPool)
					}
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != reqBody || r.ContentLength != int64(len(reqBody)) {
						t.Fatalf("request body was not preserved: length %d, content length %d, err %v", len(body), r.ContentLength, err)
					}
				})
			}
		})
	}
}
