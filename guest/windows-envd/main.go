package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"agentenv/guest/windows-envd/internal/proto/filesystem/filesystemconnect"
	"agentenv/guest/windows-envd/internal/proto/process/processconnect"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

type sandboxConfig struct {
	SandboxID   string            `json:"sandboxId"`
	AccessToken string            `json:"accessToken"`
	EnvVars     map[string]string `json:"envVars"`
	Volumes     []volumeMount     `json:"volumes"`
}

type agent struct {
	workspace  string
	account    string
	management netip.Prefix
	mu         sync.RWMutex
	initMu     sync.Mutex
	config     sandboxConfig
	processes  map[uint32]*process
}

func main() {
	listen := flag.String("listen", ":49983", "envd API listen address")
	bootstrap := flag.String("bootstrap", ":37643", "private bootstrap listen address")
	management := flag.String("management-cidr", "", "CIDR of the AgentENV host management interfaces")
	workspace := flag.String("workspace", filepath.Join(os.Getenv("SystemDrive")+string(os.PathSeparator), "workspace"), "default sandbox working directory")
	flag.Parse()
	if err := run(*listen, *bootstrap, *management, *workspace); err != nil {
		log.Fatal(err)
	}
}

func run(listen, bootstrap, management, workspace string) error {
	prefix, err := netip.ParsePrefix(management)
	if err != nil || !prefix.Addr().Is4() || prefix.Bits() == 0 {
		return fmt.Errorf("management-cidr must be a specific IPv4 network")
	}
	account, err := user.Current()
	if err != nil {
		return fmt.Errorf("resolve service account: %w", err)
	}
	workspace, err = filepath.Abs(workspace)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		return fmt.Errorf("create default workspace: %w", err)
	}
	a := &agent{workspace: workspace, account: account.Username, management: prefix, processes: make(map[uint32]*process)}
	apiListener, err := net.Listen("tcp4", listen)
	if err != nil {
		return err
	}
	defer apiListener.Close()
	bootstrapListener, err := net.Listen("tcp4", bootstrap)
	if err != nil {
		return err
	}
	defer bootstrapListener.Close()
	api := &http.Server{Handler: h2c.NewHandler(a.api(), &http2.Server{}), ReadHeaderTimeout: 5 * time.Second}
	private := &http.Server{Handler: http.HandlerFunc(a.bootstrap), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second}
	errs := make(chan error, 2)
	go func() { errs <- api.Serve(apiListener) }()
	go func() { errs <- private.Serve(bootstrapListener) }()
	return <-errs
}

func (a *agent) bootstrap(w http.ResponseWriter, r *http.Request) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	addr, parseErr := netip.ParseAddr(host)
	if err != nil || parseErr != nil || !a.management.Contains(addr.Unmap()) {
		writeError(w, http.StatusForbidden, "requires the sandbox management network")
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/health":
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && r.URL.Path == "/init":
		var cfg sandboxConfig
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		if err := decoder.Decode(&cfg); err != nil || cfg.SandboxID == "" || len(cfg.AccessToken) < 32 {
			writeError(w, http.StatusBadRequest, "invalid sandbox initialization")
			return
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "invalid initialization body")
			return
		}
		for name, value := range cfg.EnvVars {
			if name == "" || strings.ContainsAny(name, "=\x00") || strings.ContainsRune(value, 0) {
				writeError(w, http.StatusBadRequest, "invalid environment variable")
				return
			}
		}
		a.initMu.Lock()
		defer a.initMu.Unlock()
		existing := a.configuration()
		if !slices.Equal(existing.Volumes, cfg.Volumes) {
			if err := mountVolumes(r.Context(), cfg.Volumes); err != nil {
				log.Printf("mount NTFS volumes: %v", err)
				writeError(w, http.StatusConflict, err.Error())
				return
			}
		}
		if cfg.SandboxID == existing.SandboxID && cfg.EnvVars == nil {
			cfg.EnvVars = existing.EnvVars
		}
		a.mu.Lock()
		a.config = cfg
		a.mu.Unlock()
		// Older agents silently ignored the volumes field and also returned 204.
		w.Header().Set("X-AgentENV-Volume-Count", fmt.Sprint(len(cfg.Volumes)))
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

func (a *agent) api() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(processconnect.NewProcessHandler(&processService{agent: a}))
	mux.Handle(filesystemconnect.NewFilesystemHandler(&fileService{agent: a}))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /envs", func(w http.ResponseWriter, _ *http.Request) {
		cfg := a.configuration()
		if cfg.EnvVars == nil {
			cfg.EnvVars = map[string]string{}
		}
		writeJSON(w, cfg.EnvVars)
	})
	mux.HandleFunc("GET /files", a.download)
	mux.HandleFunc("POST /files", a.upload)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := a.configuration()
		tokens := r.Header.Values("X-Access-Token")
		if cfg.AccessToken == "" || len(tokens) != 1 || subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(cfg.AccessToken)) != 1 {
			writeError(w, http.StatusUnauthorized, "invalid sandbox access token")
			return
		}
		requested := r.URL.Query().Get("username")
		if r.Header.Get("Authorization") != "" {
			username, _, ok := r.BasicAuth()
			if !ok || (requested != "" && !strings.EqualFold(requested, username)) {
				writeError(w, http.StatusUnauthorized, "invalid guest account")
				return
			}
			requested = username
		}
		// SDKs using the legacy envd protocol send "user" for the default
		// account. It selects the installed Windows service account.
		if requested != "" && requested != "user" && !strings.EqualFold(requested, a.account) {
			writeError(w, http.StatusForbidden, "requested guest account is unavailable")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (a *agent) configuration() sandboxConfig {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.config
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": status, "message": message})
}
