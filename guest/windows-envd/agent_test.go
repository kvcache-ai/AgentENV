package main

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"strings"
	"testing"

	processpb "agentenv/guest/windows-envd/internal/proto/process"
	"agentenv/guest/windows-envd/internal/proto/process/processconnect"
	"connectrpc.com/connect"
)

func TestBootstrapConfirmsRestoredVolume(t *testing.T) {
	// A restored guest already has the requested mount.
	a := &agent{
		management: netip.MustParsePrefix("10.12.0.0/16"),
		config: sandboxConfig{Volumes: []volumeMount{
			{Serial: "aenv-volume-0", Path: `C:\AgentENV\volumes\data`},
		}},
	}
	req := httptest.NewRequest(http.MethodPost, "/init", strings.NewReader(
		`{"sandboxId":"test","accessToken":"`+strings.Repeat("a", 32)+`","volumes":[{"serial":"aenv-volume-0","path":"C:\\AgentENV\\volumes\\data"}]}`))
	req.RemoteAddr = "10.12.0.2:40000"
	response := httptest.NewRecorder()
	a.bootstrap(response, req)
	if response.Code != http.StatusNoContent || response.Header().Get("X-AgentENV-Volume-Count") != "1" {
		t.Fatalf("missing mount confirmation: %d %v", response.Code, response.Header())
	}
}

func TestBootstrapAndSDKProtocol(t *testing.T) {
	token := strings.Repeat("a", 32)
	a := &agent{
		workspace: t.TempDir(), account: "test-service",
		management: netip.MustParsePrefix("10.12.0.0/16"), processes: make(map[uint32]*process),
	}
	for _, scenario := range []struct {
		addr string
		want int
	}{
		{"192.168.255.253:40000", http.StatusForbidden},
		{"10.12.0.2:40000", http.StatusNoContent},
	} {
		req := httptest.NewRequest(http.MethodPost, "/init",
			strings.NewReader(`{"sandboxId":"test","accessToken":"`+token+`","envVars":{"TEST_ENV":"bootstrapped"}}`))
		req.RemoteAddr = scenario.addr
		response := httptest.NewRecorder()
		a.bootstrap(response, req)
		if response.Code != scenario.want {
			t.Fatalf("bootstrap from %s returned %d, want %d", scenario.addr, response.Code, scenario.want)
		}
	}
	server := httptest.NewServer(a.api())
	defer server.Close()
	unauthorized := httptest.NewRecorder()
	a.api().ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/health", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated health returned %d", unauthorized.Code)
	}

	script := `printf '%s' "$TEST_ENV"; printf 'diagnostic' >&2; exit 7`
	if runtime.GOOS == "windows" {
		script = `[Console]::Write($env:TEST_ENV); [Console]::Error.Write('diagnostic'); exit 7`
	}
	start := connect.NewRequest(&processpb.StartRequest{
		Process: &processpb.ProcessConfig{Cmd: "/bin/sh", Args: []string{"-c", script}},
	})
	start.Header().Set("X-Access-Token", token)
	process := processconnect.NewProcessClient(server.Client(), server.URL)
	stream, err := process.Start(context.Background(), start)
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr strings.Builder
	var exitCode int32
	started, ended := false, false
	for stream.Receive() {
		event := stream.Msg().GetEvent()
		if event.GetStart() != nil {
			started = true
		}
		if data := event.GetData(); data != nil {
			stdout.Write(data.GetStdout())
			stderr.Write(data.GetStderr())
		}
		if end := event.GetEnd(); end != nil {
			ended = true
			exitCode = end.GetExitCode()
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if !started || !ended || exitCode != 7 || stdout.String() != "bootstrapped" || stderr.String() != "diagnostic" {
		t.Fatalf("unexpected process events: start=%t end=%t exit=%d stdout=%q stderr=%q",
			started, ended, exitCode, stdout.String(), stderr.String())
	}

	var upload bytes.Buffer
	multipart := multipart.NewWriter(&upload)
	part, err := multipart.CreateFormFile("file", "sample.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, "uploaded"); err != nil {
		t.Fatal(err)
	}
	if err := multipart.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/files?path=sample.txt", &upload)
	request.Header.Set("Content-Type", multipart.FormDataContentType())
	request.Header.Set("X-Access-Token", token)
	result := httptest.NewRecorder()
	a.api().ServeHTTP(result, request)
	if result.Code != http.StatusOK {
		t.Fatalf("upload returned %d: %s", result.Code, result.Body)
	}
	request = httptest.NewRequest(http.MethodGet, "/files?path=sample.txt", nil)
	request.Header.Set("X-Access-Token", token)
	result = httptest.NewRecorder()
	a.api().ServeHTTP(result, request)
	if result.Code != http.StatusOK || result.Body.String() != "uploaded" {
		t.Fatalf("download returned %d: %s", result.Code, result.Body)
	}
}
